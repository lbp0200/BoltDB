package store

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/helper"

	"github.com/dgraph-io/badger/v4"
)

// ErrWrongType is returned when operation is attempted on key holding wrong type
var ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

// ErrNoSuchKey / ErrIndexOutOfRange 是 LSET 等命令的区分性错误（LS-15），
// 文案不带 ERR 前缀——server 层统一映射。
var (
	ErrNoSuchKey       = errors.New("no such key")
	ErrIndexOutOfRange = errors.New("index out of range")
)

// ErrMemberNotFound is returned when member is not found in sorted set
var ErrMemberNotFound = errors.New("member not found")

// hashNamespace 是 hash 的物理键空间根前缀："HASH|"。
// 键格式（HA-05 修复，长度定界，字段可含任意字节）：
//
//	HASH|<len(key)>|<key>|f|<field>   字段键
//	HASH|<len(key)>|<key>|c           计数键（键级 TTL 载体 + 存活锚点）
//
// 长度定界保证不同 key 的物理键空间永不重叠（嵌套键 user / user:1 完全隔离），
// 字段名与键名都可包含冒号等任意字节；字段键与计数键用不同段（f|/c）区分，
// 字段名为 "__count__" 也不再与计数键冲突（HA-25）。
// 2026-12-20 起生效，不做旧格式（HASH:<key>:<field>）历史数据迁移。
const hashNamespace = "HASH|"

// hashRoot 返回 hash 键空间的根前缀（以 "|" 结尾）。
func hashRoot(key string) string {
	return hashNamespace + strconv.Itoa(len(key)) + "|" + key + "|"
}

// hashDataPrefixBytes 返回该 key 全部 hash 数据（字段+计数）的物理前缀，
// 用于 DEL/RENAME/cleanup 的前缀删除——长度定界后不再误伤嵌套兄弟键。
func hashDataPrefixBytes(key string) []byte {
	return []byte(hashRoot(key))
}

// hashFieldPrefix 返回字段键前缀。
func hashFieldPrefix(key string) []byte {
	return []byte(hashRoot(key) + "f|")
}

// encodeHashValue 将 Hash 字段值编码为存储字节（与 HSet/HSetNX/HMSet 的既有 switch
// 同逻辑——D4 全重放日志值构造的共享编码——HMSET 扁平 pairs 站点的值编码）。
func encodeHashValue(value any) ([]byte, error) {
	switch v := value.(type) {
	case string:
		return []byte(v), nil
	case []byte:
		return v, nil
	case int, int8, int16, int32, int64:
		return []byte(fmt.Sprintf("%d", v)), nil
	case uint, uint8, uint16, uint32, uint64:
		return []byte(fmt.Sprintf("%d", v)), nil
	case float32, float64:
		return []byte(fmt.Sprintf("%g", v)), nil
	case bool:
		if v {
			return []byte("1"), nil
		}
		return []byte("0"), nil
	default:
		return helper.InterfaceToBytes(value)
	}
}

// HashPair 是 HSetMulti 的字段-值对。
type HashPair struct {
	Field string
	Value string
}

// hashKey 生成字段物理键：HASH|<len(key)>|<key>|f|<field>。
func (s *BotreonStore) hashKey(key, field string) []byte {
	return []byte(hashRoot(key) + "f|" + field)
}

// hashCountKey 生成计数键（键级 TTL 载体 + 存活锚点）：HASH|<len(key)>|<key>|c。
func (s *BotreonStore) hashCountKey(key string) []byte {
	return []byte(hashRoot(key) + "c")
}

// HashFieldPrefixOf 返回字段键前缀（导出供 replication/RDB 等外部包构造物理键）。
func HashFieldPrefixOf(key string) []byte { return hashFieldPrefix(key) }

// HashCountKeyOf 返回计数键（导出供 replication/RDB 等外部包构造物理键）。
func HashCountKeyOf(key string) []byte {
	return []byte(hashRoot(key) + "c")
}

// purgeHashKeyInTxn 无条件删除该 key 的全部 hash 数据与 TYPE_。
// 用于写路径清扫死键（HA-01）与空键惰性清除（字段全部过期）。
func purgeHashKeyInTxn(txn *badger.Txn, key string) error {
	if err := deleteByPrefix(txn, hashDataPrefixBytes(key)); err != nil {
		return err
	}
	return txn.Delete(TypeOfKeyGet(key))
}

// hashWriteCheckInTxn 是 hash 写路径的统一前置检查：
//  1. 键为其他存活类型 → ErrWrongType（HA-02/HA-22）；
//  2. TYPE_ 缺失（新键）或计数键已过期/缺失（死键）→ 补写/重建 TYPE_=hash；
//     死键同时清扫残留字段（HA-01 幽灵复活），写操作从干净状态开始。
func (s *BotreonStore) hashWriteCheckInTxn(txn *badger.Txn, key string) error {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return err
	}
	if !alive {
		// 死键（过期/残留）：清扫任意陈旧类型数据与本类型残留字段，再重建 TYPE_。
		if keyType != "" {
			if err := purgeContainerDataInTxn(txn, s, key, keyType); err != nil {
				return err
			}
			if err := txn.Delete(TypeOfKeyGet(key)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
		}
		if err := purgeHashKeyInTxn(txn, key); err != nil {
			return err
		}
		return txn.Set(TypeOfKeyGet(key), []byte(KeyTypeHash))
	}
	if keyType != KeyTypeHash {
		return ErrWrongType
	}
	return nil
}

// hashReadCountInTxn 读取当前计数（计数键不存在返回 0）。
func (s *BotreonStore) hashReadCountInTxn(txn *badger.Txn, key string) (uint64, error) {
	countItem, err := txn.Get(s.hashCountKey(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	val, err := countItem.ValueCopy(nil)
	if err != nil {
		return 0, fmt.Errorf("hash count read failed: %w", err)
	}
	return helper.BytesToUint64(val), nil
}

// HSetMulti 单事务原子设置多个字段（HA-07/HA-23：Redis 单命令原子性），
// 返回新增字段数（Redis HSET 的返回语义）。
// 同一命令内重复字段：后值覆盖前值，只计一次新增（与 Redis 一致——
// 事务内 Get 能看到本事务的 pending 写入）。
func (s *BotreonStore) HSetMulti(key string, pairs []HashPair) (int, error) {
	if err := s.checkErrorInjector("HSet"); err != nil {
		return 0, err
	}
	if len(pairs) == 0 {
		return 0, nil
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	propagateArgs := make([][]byte, 0, 2+2*len(pairs))
	propagateArgs = append(propagateArgs, []byte("HSET"), []byte(key))
	for _, p := range pairs {
		propagateArgs = append(propagateArgs, []byte(p.Field), []byte(p.Value))
	}

	added := 0
	err := s.retryUpdate(func(txn *badger.Txn) error {
		added = 0 // reset each attempt; stale value must not survive conflict retry
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}
		currentCount, err := s.hashReadCountInTxn(txn, key)
		if err != nil {
			return err
		}
		for _, p := range pairs {
			hkey := s.hashKey(key, p.Field)
			exists := true
			if _, err := txn.Get(hkey); err != nil {
				if !errors.Is(err, badger.ErrKeyNotFound) {
					return err
				}
				exists = false
			}
			if err := s.setValueWithCompression(txn, hkey, []byte(p.Value)); err != nil {
				return err
			}
			if !exists {
				added++
				currentCount++
			}
		}
		return setEntryPreserveTTL(txn, s.hashCountKey(key), helper.Uint64ToBytes(currentCount))
	}, 30, encodePropagateCommand(propagateArgs...))
	return added, err
}

// HSet 实现 Redis HSET（单字段形态）。
func (s *BotreonStore) HSet(key, field string, value any) error {
	bValue, err := encodeHashValue(value)
	if err != nil {
		return fmt.Errorf("BotreonStoreHSet,%v", err)
	}
	_, err = s.HSetMulti(key, []HashPair{{Field: field, Value: string(bValue)}})
	return err
}

func (s *BotreonStore) HGet(key, field string) ([]byte, error) {
	if err := s.checkErrorInjector("HGet"); err != nil {
		return nil, err
	}
	// Check key type before retrieving field (expired keys are absent).
	var live bool
	err := s.db.View(func(txn *badger.Txn) error {
		var liveErr error
		live, liveErr = s.checkLiveKeyType(txn, key, KeyTypeHash)
		return liveErr
	})
	if err != nil {
		return nil, err
	}
	if !live {
		return nil, nil
	}

	hkey := s.hashKey(key, field)
	val := []byte{}
	err = s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(hkey)
		if err != nil {
			return err
		}
		val, err = s.getValueWithDecompression(item)
		return err
	})
	if err != nil {
		return nil, err
	}
	return val, nil
}

// HDel 实现 Redis HDEL 命令。删除最后一个字段时删除整个键（HA-08），
// 与 Redis 一致（空 hash 不存在）。
func (s *BotreonStore) HDel(key string, fields ...string) (int, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	deletedCount := 0
	propagateArgs := make([][]byte, 0, 2+len(fields))
	propagateArgs = append(propagateArgs, []byte("HDEL"), []byte(key))
	for _, f := range fields {
		propagateArgs = append(propagateArgs, []byte(f))
	}
	err := s.retryUpdate(func(txn *badger.Txn) error {
		deletedCount = 0 // reset each attempt; stale value must not survive conflict retry
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}

		currentCount, err := s.hashReadCountInTxn(txn, key)
		if err != nil {
			return err
		}

		for _, field := range fields {
			hkey := s.hashKey(key, field)
			_, err := txn.Get(hkey)
			if err == nil {
				if err := txn.Delete(hkey); err != nil {
					return err
				}
				deletedCount++
				if currentCount > 0 {
					currentCount--
				}
			} else if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
		}

		if deletedCount == 0 {
			return nil
		}
		countKey := s.hashCountKey(key)
		if currentCount == 0 {
			// 最后一个字段已删除：Redis 删除整个键（EXISTS → 0，TYPE → none）。
			if err := txn.Delete(countKey); err != nil {
				return err
			}
			return txn.Delete(TypeOfKeyGet(key))
		}
		return setEntryPreserveTTL(txn, countKey, helper.Uint64ToBytes(currentCount))
	}, 30, encodePropagateCommand(propagateArgs...))
	return deletedCount, err
}

// HLen 实现 Redis HLEN 命令。
// 返回存活字段数：字段级 TTL 过期的字段由 badger 迭代器自动过滤（HA-15）。
// 观察到"计数键存在但 0 个存活字段"（全部字段已过期）时惰性清除空键。
func (s *BotreonStore) HLen(key string) (uint64, error) {
	var count uint64
	var emptyHash bool
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		n, purge, err := s.hashLiveFieldCountInTxn(txn, key)
		if err != nil {
			return err
		}
		count = n
		emptyHash = purge
		return nil
	})
	if err != nil {
		return 0, err
	}
	if emptyHash {
		s.maybePurgeEmptyHash(key)
	}
	return count, nil
}

// hashLiveFieldCountInTxn 迭代统计存活字段数。purge=true 表示键已"空"
// （计数键存在但全部字段已过期——惰性清除候选）。
func (s *BotreonStore) hashLiveFieldCountInTxn(txn *badger.Txn, key string) (uint64, bool, error) {
	prefix := hashFieldPrefix(key)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false
	iter := txn.NewIterator(opts)
	defer iter.Close()
	count := uint64(0)
	for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
		count++
	}
	if count == 0 {
		if _, err := txn.Get(s.hashCountKey(key)); err == nil {
			return 0, true, nil
		}
	}
	return count, false, nil
}

// maybePurgeEmptyHash 惰性清除"全部字段已过期"的空 hash 键（计数键 + TYPE_ + 残留字段键）。
// 由迭代型读路径（HLEN/HGETALL/HKEYS/HVALS/HSCAN/HRANDFIELD）与 Exists/Type 触发。
// 事务内双重检查，字段被并发重新写入时为无害空操作。
func (s *BotreonStore) maybePurgeEmptyHash(key string) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	_ = s.retryUpdate(func(txn *badger.Txn) error {
		typeItem, err := txn.Get(TypeOfKeyGet(key))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		typeVal, err := typeItem.ValueCopy(nil)
		if err != nil {
			return err
		}
		if string(typeVal) != KeyTypeHash {
			return nil
		}
		n, _, err := s.hashLiveFieldCountInTxn(txn, key)
		if err != nil {
			return err
		}
		if n > 0 {
			return nil
		}
		return purgeHashKeyInTxn(txn, key)
	}, 30, encodePropagateCommand([]byte("DEL"), []byte(key)))
}

// HGetAll 实现 Redis HGETALL 命令
func (s *BotreonStore) HGetAll(key string) (map[string][]byte, error) {
	result := make(map[string][]byte)
	var emptyHash bool
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		iter := txn.NewIterator(badger.DefaultIteratorOptions)
		defer iter.Close()
		prefixBytes := hashFieldPrefix(key)
		for iter.Seek(prefixBytes); iter.ValidForPrefix(prefixBytes); iter.Next() {
			item := iter.Item()
			// 字段 = 前缀后的全部字节（可含冒号等任意字节——HA-05）
			field := string(item.Key()[len(prefixBytes):])
			val, err := s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			result[field] = val
		}
		if len(result) == 0 {
			if _, err := txn.Get(s.hashCountKey(key)); err == nil {
				emptyHash = true
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if emptyHash {
		s.maybePurgeEmptyHash(key)
	}
	return result, nil
}

// getAllHashFields 获取哈希表中的所有字段名（存活字段）。
func (s *BotreonStore) getAllHashFields(txn *badger.Txn, key string) ([]string, error) {
	fields := []string{}
	prefixBytes := hashFieldPrefix(key)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefixBytes
	opts.PrefetchValues = false
	iter := txn.NewIterator(opts)
	defer iter.Close()
	for iter.Seek(prefixBytes); iter.ValidForPrefix(prefixBytes); iter.Next() {
		fields = append(fields, string(iter.Item().Key()[len(prefixBytes):]))
	}
	return fields, nil
}

// HExists 实现 Redis HEXISTS 命令，检查字段是否存在
func (s *BotreonStore) HExists(key, field string) (bool, error) {
	exists := false
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		hkey := s.hashKey(key, field)
		_, err := txn.Get(hkey)
		if err == nil {
			exists = true
			return nil
		}
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		return err
	})
	return exists, err
}

// HKeys 实现 Redis HKEYS 命令，获取所有字段名
func (s *BotreonStore) HKeys(key string) ([]string, error) {
	fields := []string{}
	var emptyHash bool
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		var err error
		fields, err = s.getAllHashFields(txn, key)
		if err != nil {
			return err
		}
		if len(fields) == 0 {
			if _, err := txn.Get(s.hashCountKey(key)); err == nil {
				emptyHash = true
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if emptyHash {
		s.maybePurgeEmptyHash(key)
	}
	return fields, nil
}

// HVals 实现 Redis HVALS 命令，获取所有字段值
func (s *BotreonStore) HVals(key string) ([][]byte, error) {
	values := [][]byte{}
	var emptyHash bool
	err := s.db.View(func(txn *badger.Txn) error {
		live, err := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if err != nil {
			return err
		}
		if !live {
			return nil
		}
		prefixBytes := hashFieldPrefix(key)
		iter := txn.NewIterator(badger.DefaultIteratorOptions)
		defer iter.Close()
		for iter.Seek(prefixBytes); iter.ValidForPrefix(prefixBytes); iter.Next() {
			item := iter.Item()
			val, err := s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			values = append(values, val)
		}
		if len(values) == 0 {
			if _, err := txn.Get(s.hashCountKey(key)); err == nil {
				emptyHash = true
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if emptyHash {
		s.maybePurgeEmptyHash(key)
	}
	return values, nil
}

// HMSet 实现 Redis HMSET 命令（Go API 形态：map）。
// 经 HSetMulti 走统一类型检查（HA-22）与原子写（HA-23）。
func (s *BotreonStore) HMSet(key string, fieldValues map[string]any) error {
	pairs := make([]HashPair, 0, len(fieldValues))
	for field, value := range fieldValues {
		bValue, convErr := encodeHashValue(value)
		if convErr != nil {
			return fmt.Errorf("HMSet: failed to convert value for field %s: %v", field, convErr)
		}
		pairs = append(pairs, HashPair{Field: field, Value: string(bValue)})
	}
	_, err := s.HSetMulti(key, pairs)
	return err
}

// HMGet 实现 Redis HMGET 命令，批量获取多个字段值
func (s *BotreonStore) HMGet(key string, fields ...string) ([][]byte, error) {
	values := make([][]byte, len(fields))
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		for i, field := range fields {
			hkey := s.hashKey(key, field)
			item, err := txn.Get(hkey)
			if errors.Is(err, badger.ErrKeyNotFound) {
				values[i] = nil
				continue
			}
			if err != nil {
				return err
			}
			val, err := s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			values[i] = val
		}
		return nil
	})
	return values, err
}

// HSetNX 实现 Redis HSETNX 命令，仅当字段不存在时设置
func (s *BotreonStore) HSetNX(key, field string, value any) (bool, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	success := false
	bValue, err := encodeHashValue(value)
	if err != nil {
		return false, fmt.Errorf("HSetNX: failed to convert value: %v", err)
	}
	hkey := s.hashKey(key, field)
	err = s.retryUpdate(func(txn *badger.Txn) error {
		success = false // reset each attempt; stale value must not survive conflict retry
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}
		// 检查字段是否存在
		_, getErr := txn.Get(hkey)
		if getErr == nil {
			// 字段已存在，不设置
			return nil
		}
		if !errors.Is(getErr, badger.ErrKeyNotFound) {
			return getErr
		}

		// 字段不存在，设置它（带压缩）
		if err := s.setValueWithCompression(txn, hkey, bValue); err != nil {
			return err
		}

		// 更新计数器
		currentCount, err := s.hashReadCountInTxn(txn, key)
		if err != nil {
			return err
		}
		currentCount++
		if err := setEntryPreserveTTL(txn, s.hashCountKey(key), helper.Uint64ToBytes(currentCount)); err != nil {
			return err
		}

		success = true
		return nil
	}, 30, encodePropagateCommand(
		[]byte("HSETNX"),
		[]byte(key),
		[]byte(field),
		bValue,
	))
	return success, err
}

// HIncrBy 实现 Redis HINCRBY 命令，将字段值增加整数。
// 溢出返回错误（HA-14）；字段 TTL 保留（与 Redis 一致——F3 实测）。
func (s *BotreonStore) HIncrBy(key, field string, increment int64) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var result int64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		result = 0 // reset each attempt; stale value must not survive conflict retry
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}

		hkey := s.hashKey(key, field)
		var currentValue int64
		var fieldExpiresAt uint64
		fieldExists := false

		item, err := txn.Get(hkey)
		switch {
		case errors.Is(err, badger.ErrKeyNotFound):
			currentValue = 0
		case err != nil:
			return err
		default:
			fieldExists = true
			fieldExpiresAt = item.ExpiresAt()
			val, err := s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			intVal, err := strconv.ParseInt(string(val), 10, 64)
			if err != nil {
				return errors.New("ERR hash value is not an integer")
			}
			currentValue = intVal
		}

		// 溢出检查（HA-14）——Redis: ERR increment or decrement would overflow
		if (increment > 0 && currentValue > math.MaxInt64-increment) ||
			(increment < 0 && currentValue < math.MinInt64-increment) {
			return errors.New("ERR increment or decrement would overflow")
		}
		result = currentValue + increment

		if err := s.setHashFieldEntry(txn, hkey, []byte(strconv.FormatInt(result, 10)), fieldExpiresAt); err != nil {
			return err
		}

		// 更新计数器（如果字段是新创建的）
		if !fieldExists {
			currentCount, err := s.hashReadCountInTxn(txn, key)
			if err != nil {
				return err
			}
			currentCount++
			if err := setEntryPreserveTTL(txn, s.hashCountKey(key), helper.Uint64ToBytes(currentCount)); err != nil {
				return err
			}
		}

		return nil
	}, 30, encodePropagateCommand(
		[]byte("HINCRBY"),
		[]byte(key),
		[]byte(field),
		[]byte(strconv.FormatInt(increment, 10)),
	))
	return result, err
}

// hashFloatPrecision 匹配 x87 long double 的 64 位尾数——Redis HINCRBYFLOAT
// 用 long double 算术（0.1+0.2 = 0.3），float64 会得到 0.30000000000000004。
const hashFloatPrecision = 64

// parseHashLongDouble 解析十进制串为 64 位尾数精度（x87 long double 等价）。
// "inf"/"infinity"/"nan" 等 IEEE 特殊值文本（big.ParseFloat 可解析）统一拒绝。
func parseHashLongDouble(s string) (*big.Float, error) {
	f, _, err := big.ParseFloat(s, 10, hashFloatPrecision, big.ToNearestEven)
	if err != nil {
		return nil, errors.New("ERR value is not a valid float")
	}
	if f.IsInf() {
		return nil, errors.New("ERR value is NaN or Infinity")
	}
	// NaN：big.Float 无 NaN 形态，ParseFloat("nan") 返回 Inf——上面已拒。
	return f, nil
}

// formatHashLongDouble 按 Redis ld2string(LD_STR_AUTO) 输出：
// %.17Lf（定点 17 位小数）+ 去尾零。
func formatHashLongDouble(v *big.Float) string {
	s := v.Text('f', 17)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(s, "0")
		s = strings.TrimSuffix(s, ".")
	}
	return s
}

// HIncrByFloat 实现 Redis HINCRBYFLOAT 命令。
// Redis 用 long double 算术与格式化——以 big.Float(64 位尾数) 逐位复刻：
// 0.1+0.2 → "0.3"、1e308+1e308 → 长定点串（8.2.1 实测一致）。
// 存储 = 响应（同串）；字段 TTL 保留（F3 实测）。
func (s *BotreonStore) HIncrByFloat(key, field, increment string) (string, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	incr, err := parseHashLongDouble(increment)
	if err != nil {
		// inf/nan 文案对齐 8.2.1 实测：inf → NaN or Infinity；nan → not a valid float
		if strings.EqualFold(increment, "inf") || strings.EqualFold(increment, "infinity") ||
			strings.EqualFold(increment, "+inf") || strings.EqualFold(increment, "+infinity") {
			return "", errors.New("ERR value is NaN or Infinity")
		}
		if strings.EqualFold(increment, "nan") {
			return "", errors.New("ERR value is not a valid float")
		}
		return "", err
	}

	result := ""
	err = s.retryUpdate(func(txn *badger.Txn) error {
		result = "" // reset each attempt; stale value must not survive conflict retry
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}

		hkey := s.hashKey(key, field)
		current := big.NewFloat(0).SetPrec(hashFloatPrecision)
		var fieldExpiresAt uint64
		fieldExists := false

		item, err := txn.Get(hkey)
		switch {
		case errors.Is(err, badger.ErrKeyNotFound):
			// 新字段从 0 起算
		case err != nil:
			return err
		default:
			fieldExists = true
			fieldExpiresAt = item.ExpiresAt()
			val, err := s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			parsed, perr := parseHashLongDouble(string(val))
			if perr != nil {
				return errors.New("ERR hash value is not a float")
			}
			current = parsed
		}

		sum := new(big.Float).SetPrec(hashFloatPrecision).Add(current, incr)
		if sum.IsInf() {
			return errors.New("ERR increment or decrement would overflow")
		}
		result = formatHashLongDouble(sum)

		if err := s.setHashFieldEntry(txn, hkey, []byte(result), fieldExpiresAt); err != nil {
			return err
		}

		if !fieldExists {
			currentCount, err := s.hashReadCountInTxn(txn, key)
			if err != nil {
				return err
			}
			currentCount++
			if err := setEntryPreserveTTL(txn, s.hashCountKey(key), helper.Uint64ToBytes(currentCount)); err != nil {
				return err
			}
		}

		return nil
	}, 30, encodePropagateCommand(
		[]byte("HINCRBYFLOAT"),
		[]byte(key),
		[]byte(field),
		[]byte(increment),
	))
	return result, err
}

// setHashFieldEntry 写入字段值（按需压缩）并保留字段 TTL（ExpiresAt 秒）。
// Redis 语义：HSET 覆盖会清字段 TTL（调用方传 0），HINCRBY* 保留（传原值）。
func (s *BotreonStore) setHashFieldEntry(txn *badger.Txn, hkey, value []byte, expiresAt uint64) error {
	if shouldCompress(value, s.compressionType) {
		compressed, err := compressData(value, s.compressionType)
		if err != nil {
			return fmt.Errorf("compression error: %w", err)
		}
		if len(compressed) < len(value) {
			value = compressed
		}
	}
	if expiresAt > 0 {
		e := badger.NewEntry(hkey, value)
		e.ExpiresAt = expiresAt
		return txn.SetEntry(e)
	}
	return txn.Set(hkey, value)
}

// setHashFieldExpiresAtInTxn 重写字段条目（原字节、原压缩形态）并设置/清除过期时间。
// 用于 HEXPIRE 家族与 HGETEX——不经过解压/再压缩，字节原样搬运。
func (s *BotreonStore) setHashFieldExpiresAtInTxn(txn *badger.Txn, hkey []byte, expiresAt uint64) error {
	item, err := txn.Get(hkey)
	if err != nil {
		return err
	}
	raw, err := item.ValueCopy(nil)
	if err != nil {
		return err
	}
	if expiresAt > 0 {
		e := badger.NewEntry(hkey, raw)
		e.ExpiresAt = expiresAt
		return txn.SetEntry(e)
	}
	return txn.Set(hkey, raw)
}

// HStrLen 实现 Redis HSTRLEN 命令，获取字段值的字符串长度（解压后——HA-06）
func (s *BotreonStore) HStrLen(key, field string) (int, error) {
	var length int
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		hkey := s.hashKey(key, field)
		item, err := txn.Get(hkey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			length = 0
			return nil
		}
		if err != nil {
			return err
		}
		val, err := s.getValueWithDecompression(item)
		if err != nil {
			return err
		}
		length = len(val)
		return nil
	})
	return length, err
}

// HRandField 实现 Redis HRANDFIELD 命令，随机获取哈希表中的字段。
// count > 0：不重复（蓄水池采样）；count < 0：可重复；count == 0：空（HA-13）。
// withValues: 是否同时返回字段值（值统一解压——HA-06）。
func (s *BotreonStore) HRandField(key string, count int, withValues bool) ([]string, []string, error) {
	fields := []string{}
	values := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		if count == 0 {
			// HRANDFIELD key 0 → 空数组（HA-13；"无 count"由调用方传 1）
			return nil
		}
		if count > 0 {
			return s.hRandFieldReservoir(hRandFieldReservoirOptions{
				Txn:        txn,
				Key:        key,
				Count:      count,
				WithValues: withValues,
				Fields:     &fields,
				Values:     &values,
			})
		}
		// count < 0: allow repeats.
		realCount := -count
		allFields := s.hGetAllFieldNames(txn, key, withValues)
		if len(allFields) == 0 {
			return nil
		}
		for range realCount {
			idx := int(randomFloat64() * float64(len(allFields)))
			fields = append(fields, allFields[idx].Field)
			if withValues {
				values = append(values, string(allFields[idx].Value))
			}
		}
		return nil
	})
	return fields, values, err
}

// hRandFieldReservoirOptions holds parameters for hRandFieldReservoir.
type hRandFieldReservoirOptions struct {
	Txn        *badger.Txn
	Key        string
	Count      int
	WithValues bool
	Fields     *[]string
	Values     *[]string
}

// hRandFieldReservoir uses reservoir sampling to select random fields without loading all into memory.
func (s *BotreonStore) hRandFieldReservoir(options hRandFieldReservoirOptions) error {
	txn := options.Txn
	key := options.Key
	count := options.Count
	withValues := options.WithValues
	fields := options.Fields
	values := options.Values
	prefix := hashFieldPrefix(key)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix

	it := txn.NewIterator(opts)
	defer it.Close()

	// count > 0: distinct via Algorithm R reservoir sampling
	reservoir := make([]hashField, 0, count)
	i := 0
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		field, val, ok := s.parseHashIteratorKey(it, prefix)
		if !ok {
			continue
		}
		if i < count {
			reservoir = append(reservoir, hashField{Field: field, Value: val})
		} else {
			j := randomIntn(i + 1)
			if j < count {
				reservoir[j] = hashField{Field: field, Value: val}
			}
		}
		i++
	}

	for j := range len(reservoir) {
		*fields = append(*fields, reservoir[j].Field)
		if withValues {
			*values = append(*values, string(reservoir[j].Value))
		}
	}
	return nil
}

// parseHashIteratorKey extracts field and value (decompressed) from a hash iterator item.
func (s *BotreonStore) parseHashIteratorKey(it *badger.Iterator, prefix []byte) (string, []byte, bool) {
	key := it.Item().Key()
	field := string(key[len(prefix):])
	val, err := s.getValueWithDecompression(it.Item())
	if err != nil {
		return "", nil, false
	}
	return field, val, true
}

// hGetAllFieldNames 只加载 field 名（和可选的 value），不强制读全部 value。
// value 统一解压（HA-06）。
func (s *BotreonStore) hGetAllFieldNames(txn *badger.Txn, key string, withValues bool) []hashField {
	fields := []hashField{}
	prefix := hashFieldPrefix(key)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = withValues

	it := txn.NewIterator(opts)
	defer it.Close()

	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		fieldName := string(item.Key()[len(prefix):])
		if withValues {
			fieldValue, err := s.getValueWithDecompression(item)
			if err != nil {
				continue
			}
			fields = append(fields, hashField{Field: fieldName, Value: fieldValue})
		} else {
			fields = append(fields, hashField{Field: fieldName})
		}
	}
	return fields
}

// hashField 哈希字段结构
type hashField struct {
	Field string
	Value []byte
}

// HScanResult HSCAN结果
type HScanResult struct {
	Cursor uint64
	Fields map[string][]byte
}

// HScan 实现 Redis HSCAN 命令，增量迭代哈希表的字段
func (s *BotreonStore) HScan(key string, cursor uint64, pattern string, count int) (HScanResult, error) {
	var result HScanResult
	result.Cursor = 0
	result.Fields = make(map[string][]byte)

	if count <= 0 {
		count = 10
	}

	seekKey := s.scanBookmarkLookup(cursor)
	s.scanBookmarkRelease(cursor)

	err := s.db.View(func(txn *badger.Txn) error {
		live, err := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if err != nil {
			return err
		}
		if !live {
			return nil
		}

		prefix := hashFieldPrefix(key)
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		opts.PrefetchValues = true

		iter := txn.NewIterator(opts)
		defer iter.Close()

		if seekKey != nil {
			iter.Seek(seekKey)
			// 只跳过 bookmark 键本身（HA-09）：bookmark 键若已被删除，
			// Seek 落到下一个存活键——必须返回它（Redis 迭代保证：
			// 迭代期间一直存在的元素至少返回一次）。
			if iter.ValidForPrefix(prefix) && bytes.Equal(iter.Item().Key(), seekKey) {
				iter.Next()
			}
		} else {
			iter.Seek(prefix)
		}

		collected := 0
		lastKey := []byte{}
		for iter.ValidForPrefix(prefix) && collected < count {
			item := iter.Item()
			keyBytes := item.KeyCopy(nil)
			fieldName := string(keyBytes[len(prefix):])

			if pattern == "" || pattern == "*" || matchPattern(fieldName, pattern) {
				fieldVal, err := s.getValueWithDecompression(item)
				if err != nil {
					return err
				}
				result.Fields[fieldName] = fieldVal
				collected++
			}

			lastKey = keyBytes
			iter.Next()
		}

		if iter.ValidForPrefix(prefix) {
			result.Cursor = s.scanBookmarkStore(lastKey)
		} else {
			result.Cursor = 0
		}

		return nil
	})

	return result, err
}
