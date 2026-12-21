package store

import (
	"errors"
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

// XTrim trims a stream.
// ST-52：修复 MINID 单独使用时的 off-by-one（sentinel 逻辑误跳过首个匹配）；
// ST-53：MAXLEN 0 = 全部修剪；ST-58：FirstID 用实际剩余首条目恢复；
// ST-55：limit > 0 时限制最多删除条数（与 ~ 配合的 Redis LIMIT 语义近似）。
func (s *BotreonStore) XTrim(key string, maxLen int64, minID string, limit int64) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var trimmed int64

	err := s.retryUpdate(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		metaKey := streamKey(key)
		var meta *streamMetaData

		item, err := txn.Get(metaKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := item.Value(func(val []byte) error {
			meta, err = decodeStreamMeta(val)
			return err
		}); err != nil {
			return err
		}

		prefix := streamDataPrefix(key)
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		deleted := int64(0)

		// MAXLEN（>=0 才生效；-1 = 未指定）
		if maxLen >= 0 {
			excess := meta.Length - maxLen
			for it.Seek(prefix); it.ValidForPrefix(prefix) && excess > 0; it.Next() {
				if limit > 0 && deleted >= limit {
					break
				}
				k := it.Item().KeyCopy(nil)
				if _, _, ok := streamIDFromDataKey(k, prefix); !ok {
					continue
				}
				if err := txn.Delete(k); err != nil {
					return err
				}
				deleted++
				excess--
			}
		}

		// MINID（非空才生效）：删除 ID < minID 的条目
		if minID != "" {
			minTS, minSeq, err := parseStreamID(minID)
			if err != nil {
				return err
			}
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				if limit > 0 && deleted >= limit {
					break
				}
				k := it.Item().KeyCopy(nil)
				ts, seq, ok := streamIDFromDataKey(k, prefix)
				if !ok {
					continue
				}
				if compareStreamIDParts(ts, seq, minTS, minSeq) >= 0 {
					break
				}
				if err := txn.Delete(k); err != nil {
					return err
				}
				deleted++
			}
		}

		if deleted > 0 {
			// 重建 FirstID：剩余最小条目（迭代器快照含已删键，跳过 <= 最大删除边界不行——
			// MAXLEN 与 MINID 交织；直接找第一个实际存在的键（Get 校验））
			it.Rewind()
			found := false
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				k := it.Item().Key()
				ts, seq, ok := streamIDFromDataKey(k, prefix)
				if !ok {
					continue
				}
				if _, err := txn.Get(k); errors.Is(err, badger.ErrKeyNotFound) {
					continue // 本事务已删除
				}
				meta.FirstID = ts
				meta.FirstSeq = seq
				found = true
				break
			}
			if !found {
				meta.FirstID = meta.LastID
				meta.FirstSeq = meta.LastSeq
			}
			meta.Length -= deleted
			if meta.Length == 0 {
				meta.FirstID = 0
				meta.FirstSeq = 0
			}
		}

		trimmed = deleted
		if err := txn.Set(metaKey, encodeStreamMeta(meta)); err != nil {
			return err
		}
		return nil
	}, 30, func() []byte {
		// D4 全重放：XTRIM key [MAXLEN <n>] [MINID <id>] [LIMIT <n>]
		args := make([][]byte, 0, 7)
		args = append(args, []byte("XTRIM"), []byte(key))
		if maxLen >= 0 {
			args = append(args, []byte("MAXLEN"), []byte(strconv.FormatInt(maxLen, 10)))
		}
		if minID != "" {
			args = append(args, []byte("MINID"), []byte(minID))
		}
		if limit > 0 {
			args = append(args, []byte("LIMIT"), []byte(strconv.FormatInt(limit, 10)))
		}
		return encodePropagateCommand(args...)
	}())

	return trimmed, err
}

// XSetID sets the last-delivered ID of a stream (internal replication command)
func (s *BotreonStore) XSetID(key, lastID string, entriesAdded int64, maxDeletedID string) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
		metaKey := streamKey(key)

		item, err := txn.Get(metaKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			meta := &streamMetaData{
				Length:       0,
				FirstID:      0,
				FirstSeq:     0,
				LastID:       0,
				LastSeq:      0,
				MaxDeletedID: 0,
				MaxDelSeq:    0,
			}
			ts, seq, _ := parseStreamID(lastID)
			meta.LastID = ts
			meta.LastSeq = seq
			if entriesAdded >= 0 {
				meta.Length = entriesAdded
				meta.EntriesAdded = entriesAdded
			}
			if maxDeletedID != "" {
				mts, mseq, _ := parseStreamID(maxDeletedID)
				meta.MaxDeletedID = mts
				meta.MaxDelSeq = mseq
			}
			typeKey := TypeOfKeyGet(key)
			if err := txn.Set(typeKey, []byte(KeyTypeStream)); err != nil {
				return err
			}
			data := encodeStreamMeta(meta)
			if err := txn.Set(metaKey, data); err != nil {
				return err
			}
			return nil
		}
		if err != nil {
			return err
		}

		var meta *streamMetaData
		if err := item.Value(func(val []byte) error {
			meta, err = decodeStreamMeta(val)
			return err
		}); err != nil {
			return err
		}

		ts, seq, _ := parseStreamID(lastID)
		meta.LastID = ts
		meta.LastSeq = seq
		if entriesAdded >= 0 {
			meta.Length = entriesAdded
			meta.EntriesAdded = entriesAdded
		}
		if maxDeletedID != "" {
			mts, mseq, _ := parseStreamID(maxDeletedID)
			meta.MaxDeletedID = mts
			meta.MaxDelSeq = mseq
		}

		data := encodeStreamMeta(meta)
		return txn.Set(metaKey, data)
	}, 30, func() []byte {
		// D4 全重放：XSETID key lastID [ENTRIESADDED <n>] [MAXDELETEDID <id>]
		args := make([][]byte, 0, 6)
		args = append(
			args,
			[]byte("XSETID"),
			[]byte(key),
			[]byte(lastID),
		)
		if entriesAdded > 0 {
			args = append(args, []byte("ENTRIESADDED"), []byte(strconv.FormatInt(entriesAdded, 10)))
		}
		if maxDeletedID != "" {
			args = append(args, []byte("MAXDELETEDID"), []byte(maxDeletedID))
		}
		return encodePropagateCommand(args...)
	}())
}
