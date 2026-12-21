package store

import (
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// XDel deletes entries from a stream.
// ST-10：无效 ID → ErrInvalidStreamID。
func (s *BotreonStore) XDel(key string, ids ...string) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var deleted int64

	err := s.retryUpdate(func(txn *badger.Txn) error {
		deleted = 0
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

		for _, id := range ids {
			ts, seq, parseErr := parseStreamID(id)
			if parseErr != nil {
				return parseErr
			}
			dataKey := streamDataKey(key, ts, seq)

			_, err := txn.Get(dataKey)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}

			if err := txn.Delete(dataKey); err != nil {
				return err
			}
			deleted++

			if compareStreamIDParts(ts, seq, meta.MaxDeletedID, meta.MaxDelSeq) > 0 {
				meta.MaxDeletedID = ts
				meta.MaxDelSeq = seq
			}
		}

		if deleted > 0 {
			// 重建 FirstID：剩余最小 ID（迭代器首个未被删除的条目）
			prefix := streamDataPrefix(key)
			it := txn.NewIterator(badger.DefaultIteratorOptions)
			itSeek := func() (int64, int64, bool) {
				for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
					if fts, fseq, ok := streamIDFromDataKey(it.Item().Key(), prefix); ok {
						return fts, fseq, true
					}
				}
				return 0, 0, false
			}
			if fts, fseq, ok := itSeek(); ok {
				meta.FirstID = fts
				meta.FirstSeq = fseq
			} else {
				meta.FirstID = meta.LastID
				meta.FirstSeq = meta.LastSeq
			}
			it.Close()

			meta.Length -= deleted
			if meta.Length == 0 {
				meta.FirstID = 0
				meta.FirstSeq = 0
			}
		}

		if err := txn.Set(metaKey, encodeStreamMeta(meta)); err != nil {
			return err
		}
		return nil
	}, 30, encodePropagateStringArgs([]byte("XDEL"), append([]string{key}, ids...)))

	return deleted, err
}
