package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// ErrNOGroup mirrors redis's NOGROUP error: XREADGROUP on a stream key that
// has no consumer group (including a missing key) must fail, never silently
// return an empty read.
type ErrNOGroup struct {
	Key   string
	Group string
}

func (e *ErrNOGroup) Error() string {
	return fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s'", e.Key, e.Group)
}

// XReadGroupOptions holds parameters for XReadGroup.
type XReadGroupOptions struct {
	Group    string
	Consumer string
	Count    int64
	Block    int64
	Keys     []string
	// IDs：每个 stream 的起点（"'>" → 从 last-delivered；具体 ID → 读该 consumer 的 PEL）
	IDs []string
}

// XReadGroup reads from a consumer group.
// ST-26：支持具体 ID 的 PEL 读（XREADGROUP ... STREAMS k <id>）——返回该
// consumer 名下 PEL 中 ID > 给定值的条目，不新建 PEL、不更新 last-delivered；
// ">" 才是从 last-delivered 推进的新消息路径。
func (s *BotreonStore) XReadGroup(ctx context.Context, opts XReadGroupOptions) ([]map[string][]StreamEntry, error) {
	group := opts.Group
	consumer := opts.Consumer
	count := opts.Count
	block := opts.Block
	keys := opts.Keys
	ids := opts.IDs
	if ids == nil {
		ids = make([]string, len(keys))
		for i := range ids {
			ids[i] = ">"
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	result := make([]map[string][]StreamEntry, 0)

	// 锁只覆盖非阻塞读段：阻塞等待（下方 xReadGroupBlocking）必须在锁外——
	// 若持 key 锁等待，XADD（需同 key 锁）无法推进 → 等待永不唤醒（死锁）。
	unlock := s.keyLockMgr.LockMulti(keys)
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		now := nowMS()

		for ki, key := range keys {
			if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
				return err
			}
			groupKey := streamGroupDataKey(key, group)
			item, err := txn.Get(groupKey)
			if errors.Is(err, badger.ErrKeyNotFound) {
				return &ErrNOGroup{Key: key, Group: group}
			}
			if err != nil {
				return err
			}

			var groupData *StreamGroup
			if err := item.Value(func(val []byte) error {
				return json.Unmarshal(val, &groupData)
			}); err != nil {
				return err
			}

			if groupData.Consumers == nil {
				groupData.Consumers = make(map[string]*StreamConsumer)
			}
			if groupData.Pending == nil {
				groupData.Pending = make(map[string]*StreamPendingEntry)
			}

			// 自动注册 consumer（无论本次是否有消息，Redis 语义）
			if c, exists := groupData.Consumers[consumer]; exists {
				c.LastSeen = now
			} else {
				groupData.Consumers[consumer] = &StreamConsumer{
					Name:     consumer,
					LastSeen: now,
				}
			}

			entries := make([]StreamEntry, 0)

			if ids[ki] == ">" {
				// 新消息路径：last-delivered 之后
				lastTS, lastSeq, err := parseStreamID(groupData.LastDeliveredID)
				if err != nil {
					return err
				}

				prefix := streamDataPrefix(key)
				it := txn.NewIterator(badger.DefaultIteratorOptions)
				lastID := ""
				for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
					eItem := it.Item()
					ts, seq, ok := streamIDFromDataKey(eItem.Key(), prefix)
					if !ok {
						continue
					}
					if ts < lastTS || (ts == lastTS && seq <= lastSeq) {
						continue
					}

					fields, order, values, ferr := readStreamEntryFields(eItem)
					if ferr != nil {
						it.Close()
						return ferr
					}

					id := formatStreamID(ts, seq)
					entries = append(entries, StreamEntry{
						ID:          id,
						Fields:      fields,
						FieldOrder:  order,
						FieldValues: values,
						Timestamp:   ts,
						Sequence:    seq,
					})

					if _, pending := groupData.Pending[id]; !pending {
						groupData.Pending[id] = &StreamPendingEntry{
							ID:            id,
							Consumer:      consumer,
							DeliveryCount: 1,
							LastDelivery:  now,
						}
					}
					lastID = id

					if count > 0 && int64(len(entries)) >= count {
						break
					}
				}
				it.Close()

				if lastID != "" {
					groupData.LastDeliveredID = lastID
					groupData.EntriesRead += int64(len(entries))
				}
				if len(entries) > 0 {
					groupData.Consumers[consumer].LastRead = now
				}
			} else {
				// PEL 读路径：返回该 consumer 名下、ID > 给定值的 PEL 条目
				startTS, startSeq, err := parseStreamID(ids[ki])
				if err != nil {
					return err
				}
				pelIDs := make([]string, 0, len(groupData.Pending))
				for id, p := range groupData.Pending {
					if p.Consumer != consumer {
						continue
					}
					ts, seq, perr := parseStreamID(id)
					if perr != nil {
						continue
					}
					if ts < startTS || (ts == startTS && seq <= startSeq) {
						continue
					}
					pelIDs = append(pelIDs, id)
				}
				sortStreamIDs(pelIDs)
				for _, id := range pelIDs {
					ts, seq, _ := parseStreamID(id)
					eItem, gerr := txn.Get(streamDataKey(key, ts, seq))
					if gerr != nil {
						continue // 条目已被 XDEL：跳过（PEL 残留由 XAUTOCLAIM 清理）
					}
					fields, order, values, ferr := readStreamEntryFields(eItem)
					if ferr != nil {
						return ferr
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
				if len(entries) > 0 {
					groupData.Consumers[consumer].LastRead = now
				}
			}

			data, err := json.Marshal(groupData)
			if err != nil {
				return err
			}
			if err := txn.Set(groupKey, data); err != nil {
				return err
			}

			// Redis 行为：">" 仅含新消息的流出现；具体 ID（PEL 读）的流必出现
			if len(entries) > 0 || ids[ki] != ">" {
				result = append(result, map[string][]StreamEntry{key: entries})
			}
		}
		return nil
	}, 30, func() []byte {
		return xreadGroupPropagateArgs(
			group,
			consumer,
			count,
			keys,
			ids,
			len(result) > 0,
		)
	})
	unlock()

	if err != nil {
		return nil, err
	}
	if block >= 0 && len(result) == 0 && len(keys) > 0 {
		r, e := s.xReadGroupBlocking(ctx, xReadGroupBlockingOptions{
			Group:    group,
			Consumer: consumer,
			Count:    count,
			Block:    block,
			Keys:     keys,
			IDs:      ids,
		})
		return r, e
	}
	return result, nil
}

// sortStreamIDs 按 (ts, seq) 数值升序排序。
func sortStreamIDs(ids []string) {
	sort.Slice(ids, func(i, j int) bool {
		tsi, seqi, _ := parseStreamID(ids[i])
		tsj, seqj, _ := parseStreamID(ids[j])
		return compareStreamIDParts(tsi, seqi, tsj, seqj) < 0
	})
}

// xReadGroupBlockingOptions holds parameters for xReadGroupBlocking.
type xReadGroupBlockingOptions struct {
	Group    string
	Consumer string
	Count    int64
	Block    int64
	Keys     []string
	IDs      []string
}

// xReadGroupBlocking implements blocking XREADGROUP
func (s *BotreonStore) xReadGroupBlocking(
	ctx context.Context,
	opts xReadGroupBlockingOptions,
) ([]map[string][]StreamEntry, error) {
	group := opts.Group
	consumer := opts.Consumer
	count := opts.Count
	block := opts.Block
	keys := opts.Keys
	ids := opts.IDs
	if ids == nil {
		ids = make([]string, len(keys))
		for i := range ids {
			ids[i] = ">"
		}
	}
	resultCh := make(chan StreamReadResult, 1)

	s.streamBlockingMu.Lock()
	for _, key := range keys {
		s.streamBlockingChans[key] = append(s.streamBlockingChans[key], resultCh)
	}
	s.streamBlockingMu.Unlock()

	callOpts := func() XReadGroupOptions {
		return XReadGroupOptions{
			Group:    group,
			Consumer: consumer,
			Count:    count,
			Block:    -1,
			Keys:     keys,
			IDs:      ids,
		}
	}

	result, err := s.XReadGroup(ctx, callOpts())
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
			case <-resultCh:
				notifyBlockingWait(ctx, false)
				result, err = s.XReadGroup(ctx, callOpts())
				if err != nil {
					s.unregisterStreamBlocking(resultCh, keys)
					return nil, err
				}
				if len(result) > 0 {
					s.unregisterStreamBlocking(resultCh, keys)
					return result, nil
				}
				s.streamBlockingMu.Lock()
				for _, key := range keys {
					s.streamBlockingChans[key] = append(s.streamBlockingChans[key], resultCh)
				}
				s.streamBlockingMu.Unlock()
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
	case <-resultCh:
		notifyBlockingWait(ctx, false)
		result, err = s.XReadGroup(ctx, callOpts())
		if err != nil {
			s.unregisterStreamBlocking(resultCh, keys)
			return nil, err
		}
		if len(result) > 0 {
			s.unregisterStreamBlocking(resultCh, keys)
			return result, nil
		}
		s.unregisterStreamBlocking(resultCh, keys)
		return nil, nil
	case <-timer.C:
		notifyBlockingWait(ctx, false)
	}
	s.unregisterStreamBlocking(resultCh, keys)
	return nil, nil
}

// xreadGroupPropagateArgs builds the D4 full-replay XREADGROUP command.
func xreadGroupPropagateArgs(
	group, consumer string,
	count int64,
	keys, ids []string,
	hasResult bool,
) []byte {
	if !hasResult {
		return nil
	}
	args := make([][]byte, 0, 5+2*len(keys))
	args = append(args, []byte("XREADGROUP"))
	if count > 0 {
		args = append(args, []byte("COUNT"), []byte(strconv.FormatInt(count, 10)))
	}
	args = append(
		args,
		[]byte("GROUP"),
		[]byte(group),
		[]byte(consumer),
		[]byte("STREAMS"),
	)
	for _, k := range keys {
		args = append(args, []byte(k))
	}
	for i := range keys {
		id := ">"
		if i < len(ids) {
			id = ids[i]
		}
		args = append(args, []byte(id))
	}
	return encodePropagateCommand(args...)
}
