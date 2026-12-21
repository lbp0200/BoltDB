package store

import (
	"errors"
	"maps"
	"strconv"

	"github.com/dgraph-io/badger/v4"
	"github.com/lbp0200/BoltDB/internal/logger"
)

// CreateEmptyStream creates an empty stream with just the TYPE_ key and metadata
func (s *BotreonStore) CreateEmptyStream(key string) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
		typeKey := TypeOfKeyGet(key)
		if err := txn.Set(typeKey, []byte(KeyTypeStream)); err != nil {
			logger.Logger.Error().Err(err).Str("key", key).Msg("CreateEmptyStream: Failed to set type")
			return err
		}
		meta := &streamMetaData{
			Length:       0,
			FirstID:      0,
			FirstSeq:     0,
			LastID:       0,
			LastSeq:      0,
			MaxDeletedID: 0,
		}
		return txn.Set(streamKey(key), encodeStreamMeta(meta))
	}, 30, noopLogValue()) // 空流创建无数据帧可记——NOOP 占住本 ts（保 feed 连续性）
}

// XAdd adds a new entry to a stream.
// 返回 (id, created, err)：NOMKSTREAM 且 stream 不存在时 created=false、id 为空
// （Redis 语义：返回 nil 而非错误）。
func (s *BotreonStore) XAdd(
	key string,
	opts StreamXAddOptions,
	id string,
	fields map[string]string,
) (string, bool, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var resultID string
	var created bool

	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		created = false
		if err := xaddEnsureStreamType(txn, key, opts.NoMkStream); err != nil {
			return err
		}
		metaKey := streamKey(key)
		var meta *streamMetaData
		item, err := txn.Get(metaKey)
		if err == nil && !errors.Is(err, badger.ErrKeyNotFound) {
			err = item.Value(func(val []byte) error {
				meta, err = decodeStreamMeta(val)
				return err
			})
			if err != nil {
				return err
			}
		} else {
			meta = &streamMetaData{}
		}

		explicit := id != "" && id != "*"
		ts, seq, parseErr := parseStreamIDOpt(id, true)
		if id == "" || id == "*" {
			ts = nowMS()
			seq = streamSeqAuto
			parseErr = nil
		}
		if parseErr != nil {
			return parseErr
		}

		switch {
		case seq == streamSeqAuto && ts == meta.LastID:
			// "<last-ts>-*"：接续 last seq + 1
			seq = meta.LastSeq + 1
		case seq == streamSeqAuto && ts > meta.LastID:
			seq = 0
		case seq == streamSeqAuto:
			// ts < last：Redis 对 "<ts>-*" 用 last-seq+1 继续单调（生成器）
			seq = meta.LastSeq + 1
			ts = meta.LastID
		case id == "" || id == "*":
			// 自动 ID：时钟回退时沿用 last ts 保证单调（Redis 生成器语义）
			if ts < meta.LastID || (ts == meta.LastID && meta.LastSeq == maxInt64Value()) {
				ts = meta.LastID
				seq = meta.LastSeq + 1
			} else if ts == meta.LastID {
				seq = meta.LastSeq + 1
			} else {
				seq = 0
			}
		}

		// 显式 ID 严格校验（ST-01）：必须大于 last 且大于 0-0
		if explicit {
			if compareStreamIDParts(ts, seq, 0, 0) <= 0 {
				return errors.New("ERR The ID specified in XADD must be greater than 0-0")
			}
			if compareStreamIDParts(ts, seq, meta.LastID, meta.LastSeq) <= 0 {
				return errors.New("ERR The ID specified in XADD is equal or smaller than the target stream top item")
			}
		}
		id = formatStreamID(ts, seq)
		meta.LastID = ts
		meta.LastSeq = seq

		order := opts.FieldOrder
		values := opts.FieldValues
		if order == nil {
			// 旧调用方（map）：按字典序（兼容行为）
			order = sortedKeysOf(fields)
			values = make([]string, 0, len(order))
			for _, f := range order {
				values = append(values, fields[f])
			}
		}
		entryData := encodeStreamFields(order, values)
		dataKey := streamDataKey(key, ts, seq)
		if err := txn.Set(dataKey, entryData); err != nil {
			return err
		}

		created = true
		meta.Length++
		meta.EntriesAdded++
		if meta.Length == 1 {
			meta.FirstID = meta.LastID
			meta.FirstSeq = meta.LastSeq
		}

		// MINID（Redis 语义）：修剪 ID 小于 MINID 的旧条目（非新条目约束）
		if opts.MinID != "" {
			minTS, minSeq, err := parseStreamID(opts.MinID)
			if err != nil {
				return err
			}
			xaddTrimByMinID(txn, key, meta, minTS, minSeq)
		}

		// MAXLEN（显式指定时生效；0 = 全部修剪，Redis 语义）
		if opts.MaxLenSet && meta.Length > opts.MaxLen {
			xaddTrimByMaxLen(txn, key, meta, opts.MaxLen)
		}

		if err := txn.Set(metaKey, encodeStreamMeta(meta)); err != nil {
			return err
		}
		resultID = id
		return nil
	}, 30, func() []byte {
		if !created {
			return nil
		}
		return xaddPropagateArgs(key, opts, resultID, fields)
	})

	if err == nil && resultID != "" {
		s.notifyStreamRead(key, []StreamEntry{
			{
				ID: resultID,
				Fields: func() map[string]string {
					m := make(map[string]string, len(fields))
					maps.Copy(m, fields)
					return m
				}(),
			},
		})
	}
	return resultID, created, err
}

// xaddTrimByMaxLen 按 MAXLEN 修剪：从 FirstID 起删除超出的最旧条目，
// 并用迭代器把 FirstID 推进到实际剩余的首条目（修复多时间戳下的 FirstID 漂移）。
func xaddTrimByMaxLen(txn *badger.Txn, key string, meta *streamMetaData, maxLen int64) {
	excess := meta.Length - maxLen
	if excess <= 0 {
		return
	}
	prefix := streamDataPrefix(key)
	it := txn.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()

	deleted := int64(0)
	for it.Seek(prefix); it.ValidForPrefix(prefix) && deleted < excess; it.Next() {
		k := it.Item().KeyCopy(nil)
		if _, _, ok := streamIDFromDataKey(k, prefix); !ok {
			continue
		}
		if err := txn.Delete(k); err != nil {
			return
		}
		deleted++
	}
	meta.Length -= deleted
	if meta.Length == 0 {
		meta.FirstID = meta.LastID
		meta.FirstSeq = meta.LastSeq
		return
	}
	// 剩余首条目 = 未被删除的第一个实际键（badger 事务中 Get 已删键返回 ErrKeyNotFound）
	for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
		k := it.Item().Key()
		ts, seq, ok := streamIDFromDataKey(k, prefix)
		if !ok {
			continue
		}
		if _, err := txn.Get(k); errors.Is(err, badger.ErrKeyNotFound) {
			continue
		}
		meta.FirstID = ts
		meta.FirstSeq = seq
		return
	}
	// 全部被删（理论不可达）
	meta.FirstID = meta.LastID
	meta.FirstSeq = meta.LastSeq
}

// xaddTrimByMinID 按 MINID 修剪：删除 ID < minID 的条目（trim 不计 MaxDeleted，
// Redis 语义——仅 XDEL 更新 max-deleted-entry-id）。
func xaddTrimByMinID(txn *badger.Txn, key string, meta *streamMetaData, minTS, minSeq int64) {
	prefix := streamDataPrefix(key)
	it := txn.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()

	deleted := int64(0)
	firstRemaining := true
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		k := it.Item().KeyCopy(nil)
		ts, seq, ok := streamIDFromDataKey(k, prefix)
		if !ok {
			continue
		}
		if compareStreamIDParts(ts, seq, minTS, minSeq) >= 0 {
			if deleted > 0 && firstRemaining {
				meta.FirstID = ts
				meta.FirstSeq = seq
			}
			meta.Length -= deleted
			return
		}
		if err := txn.Delete(k); err != nil {
			return
		}
		deleted++
		firstRemaining = false
	}
	// 循环耗尽：全部条目 < minID
	if deleted > 0 {
		meta.Length -= deleted
		if meta.Length == 0 {
			meta.FirstID = meta.LastID
			meta.FirstSeq = meta.LastSeq
		}
	}
}

// XLen returns the number of entries in a stream
func (s *BotreonStore) XLen(key string) (int64, error) {
	var length int64
	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		metaKey := streamKey(key)
		item, err := txn.Get(metaKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			meta, err := decodeStreamMeta(val)
			if err != nil {
				return err
			}
			length = meta.Length
			return nil
		})
	})
	return length, err
}

// xaddPropagateArgs builds the D4 full-replay XADD command.
func xaddPropagateArgs(key string, opts StreamXAddOptions, id string, fields map[string]string) []byte {
	args := make([][]byte, 0, 4+2*len(fields))
	args = append(args, []byte("XADD"), []byte(key))
	if opts.NoMkStream {
		args = append(args, []byte("NOMKSTREAM"))
	}
	if opts.MaxLenSet {
		args = append(args, []byte("MAXLEN"))
		if opts.MaxLenApprox > 0 {
			args = append(args, []byte("~"))
		}
		args = append(args, []byte(strconv.FormatInt(opts.MaxLen, 10)))
	}
	if opts.MinID != "" {
		args = append(args, []byte("MINID"), []byte(opts.MinID))
	}
	args = append(args, []byte(id))
	if opts.FieldOrder != nil {
		for i, f := range opts.FieldOrder {
			v := ""
			if i < len(opts.FieldValues) {
				v = opts.FieldValues[i]
			}
			args = append(args, []byte(f), []byte(v))
		}
	} else {
		for _, f := range sortedKeysOf(fields) {
			args = append(args, []byte(f), []byte(fields[f]))
		}
	}
	return encodePropagateCommand(args...)
}

func xaddEnsureStreamType(txn *badger.Txn, key string, noMkStream bool) error {
	typeKey := TypeOfKeyGet(key)
	typeItem, typeErr := txn.Get(typeKey)
	if typeErr == nil {
		typeVal, copyErr := typeItem.ValueCopy(nil)
		if copyErr != nil {
			return copyErr
		}
		if len(typeVal) != 0 && string(typeVal) != KeyTypeStream {
			return ErrWrongType
		}
	} else if !errors.Is(typeErr, badger.ErrKeyNotFound) {
		return typeErr
	}
	// NOMKSTREAM：stream 不存在时不创建（Redis 语义：命令返回 nil）
	if errors.Is(typeErr, badger.ErrKeyNotFound) && noMkStream {
		return ErrStreamNotFound
	}
	if err := txn.Set(typeKey, []byte(KeyTypeStream)); err != nil {
		logger.Logger.Error().Err(err).Str("key", key).Msg("XAdd: Failed to set type")
		return err
	}
	return nil
}
