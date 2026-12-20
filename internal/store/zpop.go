package store

import (
	"errors"
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

// ZPopMax 实现 Redis ZPOPMAX 命令
func (s *BotreonStore) ZPopMax(zSetName string, count int) ([]ZSetMember, error) {
	if count <= 0 {
		return nil, nil
	}
	s.keyLockMgr.Lock(zSetName)
	defer s.keyLockMgr.Unlock(zSetName)
	results := []ZSetMember{}
	err := s.retryUpdate(func(txn *badger.Txn) error {
		var err error
		results, err = s.zPopBatchInTxn(txn, zSetName, count, true)
		return err
	}, 20, encodePropagateCommand([]byte("ZPOPMAX"), []byte(zSetName), []byte(strconv.Itoa(count))))
	s.markZSetDirty(zSetName)
	return results, err
}

// ZPopMin 实现 Redis ZPOPMIN 命令
func (s *BotreonStore) ZPopMin(zSetName string, count int) ([]ZSetMember, error) {
	if count <= 0 {
		return nil, nil
	}
	s.keyLockMgr.Lock(zSetName)
	defer s.keyLockMgr.Unlock(zSetName)
	results := []ZSetMember{}
	err := s.retryUpdate(func(txn *badger.Txn) error {
		var err error
		results, err = s.zPopBatchInTxn(txn, zSetName, count, false)
		return err
	}, 20, encodePropagateCommand([]byte("ZPOPMIN"), []byte(zSetName), []byte(strconv.Itoa(count))))
	s.markZSetDirty(zSetName)
	return results, err
}

// zPopBatchInTxn removes up to count members (highest-first when rev is true,
// lowest-first otherwise) inside an open update transaction. Unlike looping
// zRemMemberInTxn, it reads/updates the zset meta exactly once per batch so
// large ZPOPMAX/ZPOPMIN calls stay O(1) in meta writes.
func (s *BotreonStore) zPopBatchInTxn(
	txn *badger.Txn,
	zSetName string,
	count int,
	rev bool,
) ([]ZSetMember, error) {
	alive, err := s.zsetAliveInTxn(txn, zSetName)
	if err != nil {
		return nil, err
	}
	if !alive {
		if err := purgeExpiredZSet(txn, zSetName); err != nil {
			return nil, err
		}
		typeKey := TypeOfKeyGet(zSetName)
		_, typeErr := txn.Get(typeKey)
		switch {
		case typeErr == nil:
			if err := txn.Delete(typeKey); err != nil {
				return nil, err
			}
		case errors.Is(typeErr, badger.ErrKeyNotFound):
		default:
			return nil, typeErr
		}
		return nil, nil
	}

	var candidates []ZSetMember
	if rev {
		candidates, err = zRevRangeMembersByRankInTxn(txn, zSetName, 0, int64(count-1))
	} else {
		candidates, err = zRangeMembersByRankInTxn(txn, zSetName, 0, int64(count-1))
	}
	if err != nil || len(candidates) == 0 {
		return nil, err
	}

	metaKey := sortedSetKeyMeta(zSetName)
	var meta ZSetsMetaValue
	metaItem, err := txn.Get(metaKey)
	if err == nil {
		err = metaItem.Value(func(val []byte) error {
			meta, err = decodeMeta(val)
			return err
		})
		if err != nil {
			return nil, err
		}
	} else if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	} else {
		return nil, err
	}

	popped := make([]ZSetMember, 0, len(candidates))
	for _, cand := range candidates {
		dataKey := sortedSetKeyMember(zSetName, cand.Member)
		item, err := txn.Get(dataKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var raw []byte
		if err := item.Value(func(val []byte) error {
			raw = append(raw[:0], val...)
			return nil
		}); err != nil {
			return nil, err
		}
		score, memberVersion := decodeDataValue(raw)
		if err := txn.Delete(dataKey); err != nil {
			return nil, err
		}
		indexKey := sortedSetKeyIndex(zSetName, score, cand.Member, memberVersion)
		if err := txn.Delete(indexKey); err != nil {
			return nil, err
		}
		popped = append(popped, ZSetMember{Member: cand.Member, Score: score})
	}
	if len(popped) == 0 {
		return nil, nil
	}

	meta.Card -= int64(len(popped))
	if meta.Card <= 0 {
		if err := txn.Delete(metaKey); err != nil {
			return nil, err
		}
		if err := txn.Delete(TypeOfKeyGet(zSetName)); err != nil {
			return nil, err
		}
		return popped, nil
	}
	if err := setEntryPreserveTTL(txn, metaKey, encodeMeta(meta)); err != nil {
		return nil, err
	}
	return popped, nil
}

// ZMPop 实现 Redis ZMPOP 命令
func (s *BotreonStore) ZMPop(keys []string, modifier string, count int) (string, []ZSetMember, error) {
	for _, key := range keys {
		typeKey := TypeOfKeyGet(key)
		if err := s.db.View(func(txn *badger.Txn) error {
			typeItem, err := txn.Get(typeKey)
			if err == nil {
				typeVal, err := typeItem.ValueCopy(nil)
				if err != nil {
					return err
				}
				keyType := string(typeVal)
				if keyType != "" && keyType != KeyTypeSortedSet {
					return ErrWrongType
				}
			} else if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
			return nil
		}); err != nil {
			return "", nil, err
		}

		var members []ZSetMember
		var err error
		if modifier == "MAX" {
			members, err = s.ZPopMax(key, count)
		} else {
			members, err = s.ZPopMin(key, count)
		}
		if err != nil {
			return "", nil, err
		}
		if len(members) > 0 {
			return key, members, nil
		}
	}
	return "", nil, nil
}
