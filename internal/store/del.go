package store

import (
	"errors"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

// Del 删除键，返回删除的数量
func (s *BotreonStore) Del(key string) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.delLocked(key)
}

// delLocked 实现持锁删除；调用方必须持有 key 对应的写锁。
// MIGRATE 需要跨越 DUMP→RESTORE→DEL 保持同一把锁，不能重入 Del。
func (s *BotreonStore) delLocked(key string) (int64, error) {
	if err := s.checkErrorInjector("Del"); err != nil {
		return 0, err
	}
	typeKey := TypeOfKeyGet(key)
	var deleted int64
	var delKeyType string

	err := s.retryUpdate(func(txn *badger.Txn) error {
		item, err := txn.Get(typeKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil // 键不存在
		}
		if err != nil {
			return err
		}
		valCopy, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		keyType := string(valCopy)
		delKeyType = keyType
		// Expired key (TTL-carrying value key gone): Redis treats as absent;
		// still purge any stale container keys below, but report deleted=0.
		alive, _, liveErr := s.keyIsAliveInTxn(txn, key)
		if liveErr != nil {
			return liveErr
		}
		if !alive {
			if keyType == KeyTypeSortedSet {
				if err := deleteByPrefix(txn, []byte(prefixKeySortedSetBytes+key+":")); err != nil {
					return err
				}
			}
			// 过期 hash 的字段键不会随计数键过期（HA-01/HA-12）：物理清扫，
			// 防止幽灵字段在后续写入时复活。长度定界前缀不会误伤嵌套兄弟键。
			if keyType == KeyTypeHash {
				if err := deleteByPrefix(txn, hashDataPrefixBytes(key)); err != nil {
					return err
				}
			}
			// 过期 list 的节点/指针键同样滞留（LS-07b）：长度定界前缀清扫。
			if keyType == KeyTypeList {
				if err := deleteByPrefix(txn, listDataPrefixBytes(key)); err != nil {
					return err
				}
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
			return nil
		}

		switch keyType {
		case KeyTypeString:
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
			if err := txn.Delete([]byte(s.stringKey(key))); err != nil {
				return err
			}
		case KeyTypeList:
			// 长度定界前缀（LS-06）：只删本表数据，不误伤嵌套兄弟键。
			if err := deleteByPrefix(txn, listDataPrefixBytes(key)); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		case KeyTypeHash:
			// 长度定界前缀（HASH|<len>|<key>|）——字段可含任意字节且嵌套键不误删
			if err := deleteByPrefix(txn, hashDataPrefixBytes(key)); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		case KeyTypeSet:
			// 长度定界前缀（SET|<len>|<key>|）——嵌套键不误删
			if err := deleteByPrefix(txn, setDataPrefixBytes(key)); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		case KeyTypeSortedSet:
			if err := deleteByPrefix(txn, []byte(fmt.Sprintf("%s%s:", prefixKeySortedSetBytes, key))); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		case KeyTypeJSON:
			if err := txn.Delete([]byte(s.jsonKey(key))); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		case KeyTypeTimeSeries:
			if err := deleteByPrefix(txn, []byte(fmt.Sprintf("%s%s:", prefixTS, key))); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		case KeyTypeStream:
			if err := deleteByPrefix(txn, []byte("stream:"+key+":")); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		case KeyTypeVectorSet:
			// VSET|<len>|<key>| 前缀覆盖 meta + 元素 + 属性。
			prefix := []byte(fmt.Sprintf("VSET|%d|%s|", len(key), key))
			if err := deleteByPrefix(txn, prefix); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		case KeyTypeHyperLogLog:
			if err := txn.Delete([]byte("hll:" + key)); err != nil {
				return err
			}
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		default:
			if err := txn.Delete(typeKey); err != nil {
				return err
			}
		}
		deleted = 1
		return nil
	}, 30, encodePropagateCommand([]byte("DEL"), []byte(key)))
	if err == nil && deleted > 0 && delKeyType == KeyTypeSortedSet {
		s.markZSetDirty(key)
	}

	return deleted, err
}

// DelString 删除字符串键
func (s *BotreonStore) DelString(key string) error {
	logFuncTag := "BotreonStoreDelString"
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	bKey := []byte(key)
	badgerTypeKey := TypeOfKeyGet(key)
	badgerValueKey := s.stringKey(string(bKey))

	return s.retryUpdate(func(txn *badger.Txn) error {
		errDel := txn.Delete(badgerTypeKey)
		if errDel != nil {
			return fmt.Errorf("%s,Del Badger Type Key:%v", logFuncTag, errDel)
		}
		errDel = txn.Delete([]byte(badgerValueKey))
		if errDel != nil {
			return fmt.Errorf("%s,Del Badger Value Key:%v", logFuncTag, errDel)
		}
		return nil
	}, 30)
}

// purgeContainerDataInTxn 清扫任意类型容器键的存储数据（不删 TYPE_）。
// SET 覆盖异类型键时复用（LS-14：Redis SET 无条件覆盖任何类型）。
func purgeContainerDataInTxn(txn *badger.Txn, s *BotreonStore, key, keyType string) error {
	switch keyType {
	case KeyTypeString:
		return txn.Delete([]byte(s.stringKey(key)))
	case KeyTypeList:
		return deleteByPrefix(txn, listDataPrefixBytes(key))
	case KeyTypeHash:
		return deleteByPrefix(txn, hashDataPrefixBytes(key))
	case KeyTypeSet:
		return deleteByPrefix(txn, setDataPrefixBytes(key))
	case KeyTypeSortedSet:
		return deleteByPrefix(txn, []byte(fmt.Sprintf("%s%s:", prefixKeySortedSetBytes, key)))
	case KeyTypeStream:
		return deleteByPrefix(txn, []byte("stream:"+key+":"))
	case KeyTypeTimeSeries:
		return deleteByPrefix(txn, []byte(fmt.Sprintf("%s%s:", prefixTS, key)))
	case KeyTypeVectorSet:
		return deleteByPrefix(txn, []byte(fmt.Sprintf("VSET|%d|%s|", len(key), key)))
	case KeyTypeJSON:
		return txn.Delete([]byte(s.jsonKey(key)))
	case KeyTypeHyperLogLog:
		return txn.Delete([]byte("hll:" + key))
	default:
		return nil
	}
}

// deleteByPrefix 删除指定前缀的所有键
func deleteByPrefix(txn *badger.Txn, prefix []byte) error {
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	iter := txn.NewIterator(opts)
	defer iter.Close()

	for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
		if err := txn.Delete(iter.Item().KeyCopy(nil)); err != nil {
			return err
		}
	}
	return nil
}

// checkKeyType 检查键的类型是否符合预期
func checkKeyType(txn *badger.Txn, key string, expectedType string) error {
	item, err := txn.Get(TypeOfKeyGet(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	val, err := item.ValueCopy(nil)
	if err != nil {
		return err
	}
	keyType := string(val)
	if keyType != expectedType {
		return ErrWrongType
	}
	return nil
}
