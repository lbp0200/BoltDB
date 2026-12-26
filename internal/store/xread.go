package store

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// XRead reads entries from one or more streams.
// ST-17：存在的 stream（含 0 条目）也返回 [key, []] 形态；
// ST-07："$" 在首次求值时固化为具体起点（阻塞唤醒后不再漂移）。
func (s *BotreonStore) XRead(
	ctx context.Context,
	count int64,
	block int64,
	args ...string,
) ([]map[string][]StreamEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(args) < 2 || len(args)%2 != 0 {
		return nil, errors.New("ERR wrong number of arguments for 'XREAD' command")
	}

	result := make([]map[string][]StreamEntry, 0)

	// "$" 固化：在阻塞/重试路径中保持首次求值时的语义（最新条目之后）
	args, err := s.xReadResolveDollar(args)
	if err != nil {
		return nil, err
	}

	err = s.db.View(func(txn *badger.Txn) error {
		for i := 0; i < len(args); i += 2 {
			key := args[i]
			if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
				return err
			}
			startID := args[i+1]

			if _, err := txn.Get(streamKey(key)); err != nil {
				if errors.Is(err, badger.ErrKeyNotFound) {
					continue // 不存在的 key 不出现在结果中
				}
				return err
			}

			entries, err := xReadEntriesFrom(txn, key, startID, count)
			if err != nil {
				return err
			}
			// Redis 语义：仅包含有匹配条目的流（无匹配的流被省略）
			if len(entries) > 0 {
				result = append(result, map[string][]StreamEntry{key: entries})
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if block >= 0 && len(result) == 0 {
		return s.xReadBlocking(
			ctx,
			count,
			block,
			args,
		)
	}
	return result, nil
}

// xReadResolveDollar 把 args 中的 "$" 替换为当前 last id 之后的绝对起点，
// 使阻塞唤醒后的重读不再跟随新 last 漂移（保留首评语义）。
func (s *BotreonStore) xReadResolveDollar(args []string) ([]string, error) {
	hasDollar := slices.Contains(args, "$")
	if !hasDollar {
		return args, nil
	}
	out := make([]string, len(args))
	copy(out, args)
	for i := 0; i+1 < len(out); i += 2 {
		if out[i+1] != "$" {
			continue
		}
		var resolved string
		err := s.db.View(func(txn *badger.Txn) error {
			item, err := txn.Get(streamKey(out[i]))
			if errors.Is(err, badger.ErrKeyNotFound) {
				resolved = "0-0"
				return nil
			}
			if err != nil {
				return err
			}
			return item.Value(func(val []byte) error {
				meta, derr := decodeStreamMeta(val)
				if derr != nil {
					return derr
				}
				resolved = formatStreamID(meta.LastID, meta.LastSeq)
				return nil
			})
		})
		if err != nil {
			return nil, err
		}
		out[i+1] = resolved
	}
	return out, nil
}

// xReadEntriesFrom 返回 startID（exclusive）之后的条目；stream meta 不存在时返回 nil。
func xReadEntriesFrom(txn *badger.Txn, key, startID string, count int64) ([]StreamEntry, error) {
	entries := make([]StreamEntry, 0)
	prefix := streamDataPrefix(key)
	it := txn.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()

	startTS, startSeq, err := parseStreamID(startID)
	if err != nil {
		return nil, err
	}

	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		ts, seq, ok := streamIDFromDataKey(item.Key(), prefix)
		if !ok {
			continue
		}
		id := formatStreamID(ts, seq)
		if ts < startTS || (ts == startTS && seq <= startSeq) {
			continue
		}

		fields, order, values, err := readStreamEntryFields(item)
		if err != nil {
			return nil, err
		}

		entries = append(entries, StreamEntry{
			ID:          id,
			Fields:      fields,
			FieldOrder:  order,
			FieldValues: values,
			Timestamp:   ts,
			Sequence:    seq,
		})

		if count > 0 && int64(len(entries)) >= count {
			break
		}
	}
	return entries, nil
}

// xReadBlocking implements blocking XREAD
func (s *BotreonStore) xReadBlocking(
	ctx context.Context,
	count int64,
	block int64,
	args []string,
) ([]map[string][]StreamEntry, error) {
	resultCh := make(chan StreamReadResult, 1)
	keys := streamKeys(args)

	s.streamBlockingMu.Lock()
	for _, key := range keys {
		s.streamBlockingChans[key] = append(s.streamBlockingChans[key], resultCh)
	}
	s.streamBlockingMu.Unlock()

	result, err := s.xReadImmediate(count, args...)
	if err != nil {
		s.unregisterStreamBlocking(resultCh, keys)
		return nil, err
	}
	if len(result) > 0 {
		s.unregisterStreamBlocking(resultCh, keys)
		return result, nil
	}

	if block == 0 {
		for {
			notifyBlockingWait(ctx, true)
			select {
			case <-ctx.Done():
				notifyBlockingWait(ctx, false)
				s.unregisterStreamBlocking(resultCh, keys)
				return nil, nil
			case <-s.closeCh:
				notifyBlockingWait(ctx, false)
				s.unregisterStreamBlocking(resultCh, keys)
				return nil, nil
			case streamResult := <-resultCh:
				notifyBlockingWait(ctx, false)
				if len(streamResult.Entries) > 0 {
					return []map[string][]StreamEntry{{streamResult.Key: streamResult.Entries}}, nil
				}
				s.streamBlockingMu.Lock()
				for _, key := range keys {
					s.streamBlockingChans[key] = append(s.streamBlockingChans[key], resultCh)
				}
				s.streamBlockingMu.Unlock()
				result, err := s.xReadImmediate(count, args...)
				if err == nil && len(result) > 0 {
					s.unregisterStreamBlocking(resultCh, keys)
					return result, nil
				}
			}
		}
	}

	timer := time.NewTimer(time.Duration(block) * time.Millisecond)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	notifyBlockingWait(ctx, true)
	select {
	case <-ctx.Done():
		notifyBlockingWait(ctx, false)
		s.unregisterStreamBlocking(resultCh, keys)
		return nil, nil
	case <-s.closeCh:
		notifyBlockingWait(ctx, false)
		s.unregisterStreamBlocking(resultCh, keys)
		return nil, nil
	case streamResult := <-resultCh:
		notifyBlockingWait(ctx, false)
		if len(streamResult.Entries) > 0 {
			s.unregisterStreamBlocking(resultCh, keys)
			return []map[string][]StreamEntry{{streamResult.Key: streamResult.Entries}}, nil
		}
	case <-timer.C:
		notifyBlockingWait(ctx, false)
	}
	s.unregisterStreamBlocking(resultCh, keys)
	return nil, nil
}

// xReadImmediate performs an immediate (non-blocking) XREAD
func (s *BotreonStore) xReadImmediate(count int64, args ...string) ([]map[string][]StreamEntry, error) {
	result := make([]map[string][]StreamEntry, 0)

	err := s.db.View(func(txn *badger.Txn) error {
		for i := 0; i < len(args); i += 2 {
			key := args[i]
			if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
				return err
			}

			item, err := txn.Get(streamKey(key))
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			_ = item

			entries, err := xReadEntriesFrom(txn, key, args[i+1], count)
			if err != nil {
				return err
			}
			if len(entries) > 0 {
				result = append(result, map[string][]StreamEntry{key: entries})
			}
		}
		return nil
	})
	return result, err
}

// notifyStreamRead notifies waiting stream readers
func (s *BotreonStore) notifyStreamRead(key string, entries []StreamEntry) {
	s.streamBlockingMu.Lock()
	defer s.streamBlockingMu.Unlock()

	chans := s.streamBlockingChans[key]
	for _, ch := range chans {
		select {
		case ch <- StreamReadResult{Key: key, Entries: entries}:
		default:
		}
	}
}

// unregisterStreamBlocking removes a specific channel from all stream keys' wait lists
func (s *BotreonStore) unregisterStreamBlocking(ch chan StreamReadResult, keys []string) {
	s.streamBlockingMu.Lock()
	defer s.streamBlockingMu.Unlock()

	for _, key := range keys {
		chans := s.streamBlockingChans[key]
		for j, c := range chans {
			if c == ch {
				s.streamBlockingChans[key] = append(chans[:j], chans[j+1:]...)
				break
			}
		}
		if len(s.streamBlockingChans[key]) == 0 {
			delete(s.streamBlockingChans, key)
		}
	}
}
