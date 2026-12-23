package store

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// ErrKeyNotFound 表示键不存在
var ErrKeyNotFound = errors.New("key not found")

// stringKey 方法用于生成存储在 Badger 数据库中的键
func (s *BotreonStore) stringKey(key string) string {
	return KeyTypeString + ":" + key
}

// Set 实现 Redis SET 命令
func (s *BotreonStore) Set(key string, value string) error {
	if err := s.checkErrorInjector("Set"); err != nil {
		return err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		// Redis 语义：SET 无条件覆盖任何类型（LS-14/ST-02）。异类型/已过期键的
		// 容器数据一并清扫，防止存储残留泄漏。
		if _, _, err := s.stringOverwritePrepareInTxn(txn, key); err != nil {
			return err
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		return s.setValueWithCompression(txn, []byte(strKey), []byte(value))
		// 注：日志值 = SET 全重放形式（D4——含 value——零对齐 feed 值源——a4 §10 附7）。
	}, 30, encodePropagateCommand([]byte("SET"), []byte(key), []byte(value)))
	return err
}

// SetWithTTL 字符串操作，设置键值对并设置过期时间
func (s *BotreonStore) SetWithTTL(key, value string, ttl time.Duration) error {
	if err := s.checkErrorInjector("SetWithTTL"); err != nil {
		return err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	// 绝对过期点（秒级）在重试外计算一次：传播与落盘一致、不随 retry 漂移。
	// 秒级存储无法表示亚秒，统一向上取整到整秒边界（过期时刻不早于请求，
	// 最多延后 <1s；精度偏差见 compatibility.md）。
	nowMs := time.Now().UnixMilli()
	expireAtSec := nowMs / 1000
	if ttl > 0 {
		ttlMs := ttl.Milliseconds()
		if ttlMs <= 0 {
			ttlMs = 1
		}
		if ttlMs > math.MaxInt64-nowMs {
			expireAtSec = math.MaxInt64 / 1000
		} else {
			expireAtSec = ceilDiv1000(nowMs + ttlMs)
		}
	}
	err := s.retryUpdate(func(txn *badger.Txn) error {
		if _, _, err := s.stringOverwritePrepareInTxn(txn, key); err != nil {
			return err
		}
		if ttl <= 0 {
			// 非正 TTL：SETEX/PSETEX 已在 server 层拒绝；内部调用按立即过期处理。
			return txn.Delete(TypeOfKeyGet(key))
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		return s.setEntryWithCompressionExpiresAt(
			txn,
			[]byte(strKey),
			[]byte(value),
			uint64(expireAtSec),
		)
	}, 30, encodePropagateCommand(
		[]byte("SET"),
		[]byte(key),
		[]byte(value),
		[]byte("PXAT"),
		[]byte(strconv.FormatInt(expireAtSec*1000, 10)),
	))
	return err
}

// SetEX 实现 Redis SETEX 命令，设置键值对并设置过期时间（秒）
func (s *BotreonStore) SetEX(key string, value string, seconds int) error {
	return s.SetWithTTL(key, value, time.Duration(seconds)*time.Second)
}

// PSETEX 实现 Redis PSETEX 命令，设置键值对并设置过期时间（毫秒）
func (s *BotreonStore) PSETEX(key string, value string, milliseconds int64) error {
	return s.SetWithTTL(key, value, time.Duration(milliseconds)*time.Millisecond)
}

// SetNX 实现 Redis SETNX 命令，仅当键不存在时设置
func (s *BotreonStore) SetNX(key string, value string) (bool, error) {
	if err := s.checkErrorInjector("SetNX"); err != nil {
		return false, err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	success := false
	err := s.retryUpdate(func(txn *badger.Txn) error {
		success = false // reset each attempt; stale value must not survive conflict retry
		// ST-02：任何类型的存活键都算“已存在”（Redis SETNX → 0，不改写）。
		alive, keyType, err := s.keyIsAliveInTxn(txn, key)
		if err != nil {
			return err
		}
		if alive {
			return nil
		}
		if err := s.stringDeadCleanupInTxn(txn, key, keyType); err != nil {
			return err
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		if err := s.setValueWithCompression(txn, []byte(strKey), []byte(value)); err != nil {
			return err
		}
		success = true
		return nil
	}, 30, encodePropagateCommand([]byte("SETNX"), []byte(key), []byte(value)))
	return success, err
}

// GetSet 实现 Redis GETSET 命令，设置新值并返回旧值
func (s *BotreonStore) GetSet(key string, value string) (string, bool, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var oldValue string
	found := false
	err := s.retryUpdate(func(txn *badger.Txn) error {
		oldValue = "" // reset each attempt; stale value must not survive conflict retry
		found = false
		// ST-02：活异类型键 → WRONGTYPE（不覆盖）；死残留清扫。
		live, err := s.stringWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if live {
			v, readErr := s.readStringValueInTxn(txn, key)
			if readErr == nil {
				oldValue = v
				found = true
			} else if !errors.Is(readErr, badger.ErrKeyNotFound) {
				return readErr
			}
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		return s.setValueWithCompression(txn, []byte(strKey), []byte(value))
	}, 30, encodePropagateCommand([]byte("GETSET"), []byte(key), []byte(value)))
	if err != nil {
		return "", false, err
	}
	return oldValue, found, nil
}

// MGet 实现 Redis MGET 命令，获取多个键的值
// MGet 实现 Redis MGET 命令（ST-06）：返回每键的值与存在位；异类型/缺失/
// 过期键 → found=false（nil 元素），空串元素 found=true。
func (s *BotreonStore) MGet(keys ...string) ([]string, []bool, error) {
	values := make([]string, len(keys))
	found := make([]bool, len(keys))
	err := s.db.View(func(txn *badger.Txn) error {
		for i, key := range keys {
			live, err := s.stringReadCheckInTxn(txn, key)
			if errors.Is(err, ErrWrongType) {
				continue // 异类型 → nil 元素（Redis MGET 不整条报错）
			}
			if err != nil {
				return err
			}
			if !live {
				continue
			}
			val, err := s.readStringValueInTxn(txn, key)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			values[i] = val
			found[i] = true
		}
		return nil
	})
	return values, found, err
}

// MSet 实现 Redis MSET 命令，设置多个键值对
func (s *BotreonStore) MSet(keyValues ...string) error {
	if err := s.checkErrorInjector("MSet"); err != nil {
		return err
	}
	if len(keyValues)%2 != 0 {
		return errors.New("MSET requires an even number of arguments")
	}
	lockKeys := make([]string, 0, len(keyValues)/2)
	for i := 0; i < len(keyValues); i += 2 {
		lockKeys = append(lockKeys, keyValues[i])
	}
	unlock := s.keyLockMgr.LockMulti(lockKeys)
	defer unlock()
	return s.retryUpdate(func(txn *badger.Txn) error {
		for i := 0; i < len(keyValues); i += 2 {
			key := keyValues[i]
			value := keyValues[i+1]
			// ST-16：覆盖异类型键时清扫旧容器数据 + 标 zset rank cache 脏。
			if _, _, err := s.stringOverwritePrepareInTxn(txn, key); err != nil {
				return err
			}
			if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
				return err
			}
			strKey := s.stringKey(key)
			if err := s.setValueWithCompression(txn, []byte(strKey), []byte(value)); err != nil {
				return err
			}
		}
		return nil
	}, 30, encodePropagateStringArgs([]byte("MSET"), keyValues))
}

// MSetNX 实现 Redis MSETNX 命令，仅当所有键都不存在时设置多个键值对
func (s *BotreonStore) MSetNX(keyValues ...string) (bool, error) {
	if err := s.checkErrorInjector("MSetNX"); err != nil {
		return false, err
	}
	if len(keyValues)%2 != 0 {
		return false, errors.New("MSETNX requires an even number of arguments")
	}
	lockKeys := make([]string, 0, len(keyValues)/2)
	for i := 0; i < len(keyValues); i += 2 {
		lockKeys = append(lockKeys, keyValues[i])
	}
	unlock := s.keyLockMgr.LockMulti(lockKeys)
	defer unlock()
	success := false
	err := s.retryUpdate(func(txn *badger.Txn) error {
		success = false // reset each attempt; stale value must not survive conflict retry
		// 先检查所有键是否都不存在（ST-02：任意类型存活键均视为已存在）。
		keyTypes := make([]string, 0, len(keyValues)/2)
		for i := 0; i < len(keyValues); i += 2 {
			alive, keyType, err := s.keyIsAliveInTxn(txn, keyValues[i])
			if err != nil {
				return err
			}
			if alive {
				return nil
			}
			keyTypes = append(keyTypes, keyType)
		}
		for i := 0; i < len(keyValues); i += 2 {
			key := keyValues[i]
			value := keyValues[i+1]
			if err := s.stringDeadCleanupInTxn(txn, key, keyTypes[i/2]); err != nil {
				return err
			}
			if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
				return err
			}
			strKey := s.stringKey(key)
			if err := s.setValueWithCompression(txn, []byte(strKey), []byte(value)); err != nil {
				return err
			}
		}
		success = true
		return nil
	}, 30, encodePropagateStringArgs([]byte("MSETNX"), keyValues))
	return success, err
}

// Get 实现 Redis GET 命令
func (s *BotreonStore) Get(key string) (string, error) {
	if err := s.checkErrorInjector("Get"); err != nil {
		return "", err
	}
	var val string
	err := s.db.View(func(txn *badger.Txn) error {
		// ST-05：判活 + 类型（过期异类型残留视为不存在，不报 WRONGTYPE）。
		live, err := s.stringReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			return ErrKeyNotFound
		}
		v, err := s.readStringValueInTxn(txn, key)
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return ErrKeyNotFound // 返回特定错误表示键不存在
			}
			return err
		}
		val = v
		return nil
	})
	if errors.Is(err, ErrKeyNotFound) {
		return "", ErrKeyNotFound
	}
	return val, err
}

// getIntValue 获取整数值，如果键不存在或不是整数，返回0和错误
func (s *BotreonStore) getIntValue(txn *badger.Txn, key string) (int64, error) {
	strKey := s.stringKey(key)
	item, err := txn.Get([]byte(strKey))
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return 0, nil // 键不存在时返回0
		}
		return 0, err
	}
	val, err := s.getValueWithDecompression(item)
	if err != nil {
		return 0, err
	}
	// ST-11：Redis string2ll 严格解析（拒 '+', '007', '-0', 空格）。
	intVal, ok := ParseRedisInt64(string(val))
	if !ok {
		return 0, errValueNotInteger
	}
	return intVal, nil
}

// setIntValue 设置整数值
func (s *BotreonStore) setIntValue(txn *badger.Txn, key string, value int64) error {
	if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
		return err
	}
	strKey := s.stringKey(key)
	// 十进制数字串不会命中压缩魔数；保留既有 TTL（ST-04）。
	return setEntryPreserveTTL(txn, []byte(strKey), []byte(strconv.FormatInt(value, 10)))
}

// INCR 实现 Redis INCR 命令，将键的值加1
func (s *BotreonStore) INCR(key string) (int64, error) {
	return s.INCRBY(key, 1)
}

// INCRBY 实现 Redis INCRBY 命令，将键的值增加指定整数
func (s *BotreonStore) INCRBY(key string, increment int64) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var newValue int64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		newValue = 0 // reset each attempt; stale value must not survive conflict retry
		// ST-02/ST-05：事务内判活 + 类型（活异类型 WRONGTYPE；死残留清扫）。
		live, err := s.stringWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		var oldValue int64
		if live {
			oldValue, err = s.getIntValue(txn, key)
			if err != nil {
				return err
			}
		}
		// Check for overflow/underflow
		if increment > 0 && oldValue > math.MaxInt64-increment {
			return errIncrOverflow
		}
		if increment < 0 && oldValue < math.MinInt64-increment {
			return errIncrOverflow
		}
		newValue = oldValue + increment
		return s.setIntValue(txn, key, newValue)
	}, 30, encodePropagateCommand([]byte("INCRBY"), []byte(key), []byte(strconv.FormatInt(increment, 10))))
	return newValue, err
}

// DECR 实现 Redis DECR 命令，将键的值减1
func (s *BotreonStore) DECR(key string) (int64, error) {
	return s.INCRBY(key, -1)
}

// DECRBY 实现 Redis DECRBY 命令，将键的值减少指定整数
func (s *BotreonStore) DECRBY(key string, decrement int64) (int64, error) {
	// ST-11：decrement == MinInt64 时 -decrement 回绕 → Redis 报 decrement would overflow。
	if decrement == math.MinInt64 {
		return 0, errDecrOverflow
	}
	return s.INCRBY(key, -decrement)
}

// INCRBYFLOAT 实现 Redis INCRBYFLOAT 命令，将键的值增加指定浮点数
func (s *BotreonStore) INCRBYFLOAT(key string, increment string) (string, error) {
	// ST-11：big.Float(64 位尾数) 复刻 Redis long double 算术与格式化。
	incr, incrErr := parseIncrFloat(increment)
	if incrErr != nil {
		return "", incrErr
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var result string
	err := s.retryUpdate(func(txn *badger.Txn) error {
		result = "" // reset each attempt; stale value must not survive conflict retry
		live, err := s.stringWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		current := big.NewFloat(0).SetPrec(stringFloatPrecision)
		if live {
			raw, readErr := s.readStringValueInTxn(txn, key)
			if readErr == nil {
				parsed, perr := parseIncrFloat(raw)
				if perr != nil {
					return perr
				}
				current = parsed
			} else if !errors.Is(readErr, badger.ErrKeyNotFound) {
				return readErr
			}
		}
		sum := new(big.Float).SetPrec(stringFloatPrecision).Add(current, incr)
		if sum.IsInf() {
			return errIncrNaNInf
		}
		result = formatHashLongDouble(sum)
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		return s.setValueWithCompressionPreserveTTL(txn, []byte(strKey), []byte(result))
	}, 30, encodePropagateCommand([]byte("INCRBYFLOAT"), []byte(key), []byte(increment)))
	if err != nil {
		return "", err
	}
	return result, nil
}

// APPEND 实现 Redis APPEND 命令，追加字符串
func (s *BotreonStore) APPEND(key string, value string) (int, error) {
	if err := s.checkErrorInjector("APPEND"); err != nil {
		return 0, err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var newLength int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		// ST-02/ST-05：事务内判活 + WRONGTYPE；死残留清扫。
		live, err := s.stringWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		existingValue := ""
		if live {
			v, readErr := s.readStringValueInTxn(txn, key)
			if readErr != nil && !errors.Is(readErr, badger.ErrKeyNotFound) {
				return readErr
			}
			existingValue = v
		}
		newValue := existingValue + value
		newLength = len(newValue)
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		// ST-04：APPEND 保留既有键级 TTL（Redis 语义）。
		return s.setValueWithCompressionPreserveTTL(txn, []byte(strKey), []byte(newValue))
	}, 30, encodePropagateCommand([]byte("APPEND"), []byte(key), []byte(value)))
	return newLength, err
}

// StrLen 实现 Redis STRLEN 命令，获取字符串长度
func (s *BotreonStore) StrLen(key string) (int, error) {
	var length int
	err := s.db.View(func(txn *badger.Txn) error {
		live, err := s.stringReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			length = 0
			return nil
		}
		val, err := s.readStringValueInTxn(txn, key)
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				length = 0
				return nil
			}
			return err
		}
		length = len(val)
		return nil
	})
	return length, err
}

// GetRange 实现 Redis GETRANGE 命令，获取字符串的子串
func (s *BotreonStore) GetRange(key string, start, end int) (string, error) {
	var result string
	err := s.db.View(func(txn *badger.Txn) error {
		live, err := s.stringReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			result = ""
			return nil
		}
		str, err := s.readStringValueInTxn(txn, key)
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				result = ""
				return nil
			}
			return err
		}
		strLen := len(str)
		// 处理负数索引
		if start < 0 {
			start = max(strLen+start, 0)
		}
		if end < 0 {
			end = strLen + end
			if end < 0 {
				end = -1
			}
		}
		if start > strLen {
			result = ""
			return nil
		}
		if end >= strLen {
			end = strLen - 1
		}
		if start > end {
			result = ""
			return nil
		}
		result = str[start : end+1]
		return nil
	})
	return result, err
}

// SetRange 实现 Redis SETRANGE 命令，设置字符串的子串
func (s *BotreonStore) SetRange(key string, offset int, value string) (int, error) {
	// ST-12：负偏移 / 超过 512MB 上限的错误对齐 Redis 8.2.1。
	if offset < 0 {
		return 0, errors.New("offset is out of range")
	}
	const maxStringSize = 512 * 1024 * 1024
	if int64(offset)+int64(len(value)) > maxStringSize {
		return 0, errors.New("string exceeds maximum allowed size (proto-max-bulk-len)")
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var newLength int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		live, err := s.stringWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		existingValue := ""
		if live {
			v, readErr := s.readStringValueInTxn(txn, key)
			if readErr != nil && !errors.Is(readErr, badger.ErrKeyNotFound) {
				return readErr
			}
			existingValue = v
		}
		// ST-12：空 value 不扩长、不补零、不创建键，返回当前长度。
		if len(value) == 0 {
			newLength = len(existingValue)
			return nil
		}
		if offset > len(existingValue) {
			existingValue += strings.Repeat("\x00", offset-len(existingValue))
		}
		var newValue string
		if offset > 0 {
			newValue = existingValue[:offset]
		}
		newValue += value
		if offset+len(value) < len(existingValue) {
			newValue += existingValue[offset+len(value):]
		}
		newLength = len(newValue)
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		// ST-04：SETRANGE 保留既有 key 的 TTL。
		return s.setValueWithCompressionPreserveTTL(txn, []byte(strKey), []byte(newValue))
	}, 30, encodePropagateCommand(
		[]byte("SETRANGE"),
		[]byte(key),
		[]byte(strconv.Itoa(offset)),
		[]byte(value),
	))
	if err != nil {
		return 0, err
	}
	return newLength, nil
}

// getStringBytes 获取字符串的字节数组
func (s *BotreonStore) getStringBytes(txn *badger.Txn, key string) ([]byte, error) {
	strKey := s.stringKey(key)
	item, err := txn.Get([]byte(strKey))
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return []byte{}, nil
		}
		return nil, err
	}
	val, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	return decompressData(val)
}

// GetBit 实现 Redis GETBIT 命令，获取指定位的值
func (s *BotreonStore) GetBit(key string, offset int) (int, error) {
	var bit int
	err := s.db.View(func(txn *badger.Txn) error {
		live, err := s.stringReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			return nil
		}
		data, err := s.getStringBytes(txn, key)
		if err != nil {
			return err
		}
		byteIndex := offset / 8
		bitIndex := offset % 8
		if byteIndex >= len(data) {
			bit = 0
			return nil
		}
		if (data[byteIndex] & (1 << (7 - bitIndex))) != 0 {
			bit = 1
		} else {
			bit = 0
		}
		return nil
	})
	return bit, err
}

// SetBit 实现 Redis SETBIT 命令，设置指定位的值
func (s *BotreonStore) SetBit(key string, offset int, value int) (int, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var oldBit int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		// ST-02/ST-05：事务内判活 + 类型。
		if _, err := s.stringWriteCheckInTxn(txn, key); err != nil {
			return err
		}
		data, err := s.getStringBytes(txn, key)
		if err != nil {
			return err
		}
		byteIndex := offset / 8
		bitIndex := offset % 8
		// 扩展数据如果需要
		if byteIndex >= len(data) {
			newData := make([]byte, byteIndex+1)
			copy(newData, data)
			data = newData
		}
		// 获取旧位值
		if (data[byteIndex] & (1 << (7 - bitIndex))) != 0 {
			oldBit = 1
		} else {
			oldBit = 0
		}
		// 设置新位值
		if value == 1 {
			data[byteIndex] |= (1 << (7 - bitIndex))
		} else {
			data[byteIndex] &^= (1 << (7 - bitIndex))
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		// ST-04：SETBIT 保留既有 TTL。
		return s.setValueWithCompressionPreserveTTL(txn, []byte(strKey), data)
	}, 30, encodePropagateCommand(
		[]byte("SETBIT"),
		[]byte(key),
		[]byte(strconv.Itoa(offset)),
		[]byte(strconv.Itoa(value)),
	))
	return oldBit, err
}

// BitCount 实现 Redis BITCOUNT 命令，计算字符串中1的位数
func (s *BotreonStore) BitCount(key string, start, end int) (int, error) {
	return s.BitCountWithUnit(
		key,
		start,
		end,
		"BYTE",
	)
}

// BitCountWithUnit 实现 BITCOUNT 的 BYTE/BIT 单位（Redis 7 语义）：
// BYTE 时 start/end 是字节索引；BIT 时是位索引（统计该位范围内的置位数）。
func (s *BotreonStore) BitCountWithUnit(key string, start, end int, unit string) (int, error) {
	var count int
	err := s.db.View(func(txn *badger.Txn) error {
		live, err := s.stringReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			return nil
		}
		data, err := s.getStringBytes(txn, key)
		if err != nil {
			return err
		}
		if len(data) == 0 {
			return nil
		}
		// BIT 单位：把位索引转换为字节索引（按 8 位对齐）
		if strings.EqualFold(unit, "BIT") {
			if start < 0 {
				start = len(data)*8 + start
			}
			if end < 0 {
				end = len(data)*8 + end
			}
			if start < 0 {
				start = 0
			}
			if end >= len(data)*8 {
				end = len(data)*8 - 1
			}
			if start > end {
				return nil
			}
			// 逐位统计
			for bit := start; bit <= end; bit++ {
				if (data[bit/8] & (1 << (7 - uint(bit%8)))) != 0 {
					count++
				}
			}
			return nil
		}
		// BYTE 单位（默认）：处理负数索引
		if start < 0 {
			start = max(len(data)+start, 0)
		}
		if end < 0 {
			end = len(data) + end
			if end < 0 {
				end = -1
			}
		}
		if start > len(data) {
			return nil
		}
		if end >= len(data) {
			end = len(data) - 1
		}
		if start > end {
			return nil
		}
		// 计算指定范围内的1的位数
		for i := start; i <= end; i++ {
			for j := range 8 {
				if (data[i] & (1 << (7 - j))) != 0 {
					count++
				}
			}
		}
		return nil
	})
	return count, err
}

// BitOp 实现 Redis BITOP 命令，位操作
func (s *BotreonStore) BitOp(op string, destKey string, keys ...string) (int, error) {
	unlock := s.keyLockMgr.LockMulti(append([]string{destKey}, keys...))
	defer unlock()
	var resultLength int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		if len(keys) == 0 {
			return errors.New("BITOP requires at least one source key")
		}
		// 获取所有源键的数据（ST-09：活异类型源键 WRONGTYPE；缺失/过期当空）。
		sources := make([][]byte, len(keys))
		maxLen := 0
		for i, key := range keys {
			live, err := s.stringReadCheckInTxn(txn, key)
			if err != nil {
				return err
			}
			if !live {
				sources[i] = nil
				continue
			}
			data, err := s.getStringBytes(txn, key)
			if err != nil {
				return err
			}
			sources[i] = data
			if len(data) > maxLen {
				maxLen = len(data)
			}
		}
		// 目标键：任何类型都覆盖（Redis BITOP dest 覆盖语义）。
		if _, _, err := s.stringOverwritePrepareInTxn(txn, destKey); err != nil {
			return err
		}
		if maxLen == 0 {
			// ST-09：全空/全缺失源 → 删除 dest，返回 0（Redis 8.2.1 实测）。
			if err := purgeContainerDataInTxn(txn, s, destKey, KeyTypeString); err != nil {
				return err
			}
			if err := txn.Delete(TypeOfKeyGet(destKey)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
			resultLength = 0
			return nil
		}
		// 执行位操作
		result := make([]byte, maxLen)
		for i := range maxLen {
			var byteVal byte
			switch op {
			case "AND":
				byteVal = 0xFF
				for _, src := range sources {
					var b byte
					if i < len(src) {
						b = src[i]
					}
					byteVal &= b
				}
			case "OR":
				for _, src := range sources {
					var b byte
					if i < len(src) {
						b = src[i]
					}
					byteVal |= b
				}
			case "XOR":
				for _, src := range sources {
					var b byte
					if i < len(src) {
						b = src[i]
					}
					byteVal ^= b
				}
			case "NOT":
				if len(keys) != 1 {
					return errors.New("BITOP NOT requires exactly one source key")
				}
				var b byte
				if i < len(sources[0]) {
					b = sources[0][i]
				}
				byteVal = ^b
			default:
				return fmt.Errorf("unknown bitop operation: %s", op)
			}
			result[i] = byteVal
		}
		resultLength = len(result)
		if err := txn.Set(TypeOfKeyGet(destKey), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(destKey)
		return s.setValueWithCompression(txn, []byte(strKey), result)
	}, 30, encodePropagateStringArgs([]byte("BITOP"), append([]string{op, destKey}, keys...)))
	return resultLength, err
}

// BitPos 实现 Redis BITPOS 命令，查找第一个设置或清除的位
func (s *BotreonStore) BitPos(key string, bit int, start, end int) (int, error) {
	return s.BitPosWithUnit(BitPosWithUnitOptions{
		Key:    key,
		Bit:    bit,
		Start:  start,
		End:    end,
		HasEnd: end != -1,
		Unit:   "BYTE",
	})
}

// BitPosWithUnitOptions holds parameters for BitPosWithUnit.
type BitPosWithUnitOptions struct {
	Key   string
	Bit   int
	Start int
	End   int
	// HasEnd 表示调用方显式给了 end（ST-08：bit=0 无 end 且未命中时 Redis
	// 返回 len*8，而给了 end 才返回 -1）。
	HasEnd bool
	Unit   string
}

// BitPosWithUnit 实现 BITPOS 的 BYTE/BIT 单位（Redis 7 语义）：
// BYTE 时 start/end 是字节索引；BIT 时是位索引，返回位索引位置。
func (s *BotreonStore) BitPosWithUnit(opts BitPosWithUnitOptions) (int, error) {
	key := opts.Key
	bit := opts.Bit
	start := opts.Start
	end := opts.End
	unit := opts.Unit
	hasEnd := opts.HasEnd
	pos := -1
	err := s.db.View(func(txn *badger.Txn) error {
		live, err := s.stringReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			// 缺失/过期键：bit=1 → -1；bit=0 → 0（Redis 8.2.1 实测）。
			if bit == 1 {
				pos = -1
			} else {
				pos = 0
			}
			return nil
		}
		data, err := s.getStringBytes(txn, key)
		if err != nil {
			return err
		}
		if len(data) == 0 {
			// 存在的空串：两个 bit 都返回 -1（ST-08，Redis 8.2.1 实测）。
			pos = -1
			return nil
		}
		// BIT 单位：start/end 是位索引，负数按位长度换算
		if strings.EqualFold(unit, "BIT") {
			if start < 0 {
				start = max(len(data)*8+start, 0)
			}
			if end < 0 {
				end = len(data)*8 + end
				if end < 0 {
					end = -1
				}
			}
			if start >= len(data)*8 {
				pos = -1
				return nil
			}
			if end >= len(data)*8 {
				end = len(data)*8 - 1
			}
			if start > end {
				pos = -1
				return nil
			}
			for bitOffset := start; bitOffset <= end; bitOffset++ {
				currentBit := 0
				if (data[bitOffset/8] & (1 << (7 - uint(bitOffset%8)))) != 0 {
					currentBit = 1
				}
				if currentBit == bit {
					pos = bitOffset
					return nil
				}
			}
			// ST-08：bit=0 且未指定 end → 视字符串右侧无限补 0，返回 len*8。
			if bit == 0 && !hasEnd {
				pos = len(data) * 8
				return nil
			}
			pos = -1
			return nil
		}
		// BYTE 单位（默认）：处理负数索引
		if start < 0 {
			start = max(len(data)+start, 0)
		}
		if end < 0 {
			end = len(data) + end
			if end < 0 {
				end = -1
			}
		}
		if start > len(data) {
			pos = -1
			return nil
		}
		if end >= len(data) {
			end = len(data) - 1
		}
		if start > end {
			pos = -1
			return nil
		}
		for i := start; i <= end; i++ {
			for j := range 8 {
				bitOffset := i*8 + j
				currentBit := 0
				if (data[i] & (1 << (7 - j))) != 0 {
					currentBit = 1
				}
				if currentBit == bit {
					pos = bitOffset
					return nil
				}
			}
		}
		// ST-08：bit=0 且未指定 end → 返回 len*8。
		if bit == 0 && !hasEnd {
			pos = len(data) * 8
			return nil
		}
		pos = -1
		return nil
	})
	return pos, err
}

// BitLen 实现 Redis BITLEN 命令，获取字符串的位长度
func (s *BotreonStore) BitLen(key string) (int, error) {
	var length int
	err := s.db.View(func(txn *badger.Txn) error {
		data, err := s.getStringBytes(txn, key)
		if err != nil {
			return err
		}
		length = len(data) * 8
		return nil
	})
	return length, err
}

// StringEntry 批量写入的一条记录
type StringEntry struct {
	Key   string
	Value string
	TTL   time.Duration
}

// SetStringBatch 批量写入多个字符串键值对
// 用于 RDB 加载等场景，减少事务数
func (s *BotreonStore) SetStringBatch(entries []StringEntry) error {
	if err := s.checkErrorInjector("SetStringBatch"); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}

	lockKeys := make([]string, 0, len(entries))
	for _, e := range entries {
		lockKeys = append(lockKeys, e.Key)
	}
	unlock := s.keyLockMgr.LockMulti(lockKeys)
	defer unlock()

	if err := s.retryUpdate(func(txn *badger.Txn) error {
		for _, e := range entries {
			if _, _, prepErr := s.stringOverwritePrepareInTxn(txn, e.Key); prepErr != nil {
				return prepErr
			}
			if err := txn.Set(TypeOfKeyGet(e.Key), []byte(KeyTypeString)); err != nil {
				return err
			}
			var expiresAt uint64
			if e.TTL > 0 {
				expireAtMs := time.Now().UnixMilli() + e.TTL.Milliseconds()
				expiresAt = uint64((expireAtMs + 999) / 1000)
			}
			strKey := s.stringKey(e.Key)
			if err := s.setEntryWithCompressionExpiresAt(
				txn,
				[]byte(strKey),
				[]byte(e.Value),
				expiresAt,
			); err != nil {
				return err
			}
		}
		return nil
	}, 30); err != nil {
		return err
	}

	return nil
}

// ST-07：BITFIELD 重写——MSB-first 位序（与 SETBIT/GETBIT 一致）、GET 只读不扩写、
// 回复恒为整数数组（OVERFLOW FAIL 溢出元素为 nil）、OVERFLOW WRAP/SAT/FAIL、
// 负 offset 与非法子命令按 Redis 8.2.1 拒绝。

type bitFieldOpKind int

const (
	bitFieldGet bitFieldOpKind = iota
	bitFieldSet
	bitFieldIncrBy
)

type bitFieldOperation struct {
	kind     bitFieldOpKind
	signed   bool
	bits     int
	offset   int64
	value    int64
	overflow string
}

const (
	bitFieldErrInvalidType     = "Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is."
	bitFieldErrInvalidOverflow = "Invalid OVERFLOW type specified"
	bitFieldErrBadOffset       = "bit offset is not an integer or out of range"
	maxStringValueSize         = 512 * 1024 * 1024
)

// parseBitFieldType parses a type string like "i8", "u16", "i32", "i64".
func parseBitFieldType(typeStr string) (isSigned bool, bits int, err error) {
	if len(typeStr) < 2 {
		return false, 0, errors.New(bitFieldErrInvalidType)
	}
	switch typeStr[0] {
	case 'i', 'I':
		isSigned = true
	case 'u', 'U':
		isSigned = false
	default:
		return false, 0, errors.New(bitFieldErrInvalidType)
	}
	bits, convErr := strconv.Atoi(typeStr[1:])
	if convErr != nil || bits <= 0 || bits > 64 {
		return false, 0, errors.New(bitFieldErrInvalidType)
	}
	// Redis：i1..i64 合法；u1..u63 合法，u64 不支持。
	if !isSigned && bits == 64 {
		return false, 0, errors.New(bitFieldErrInvalidType)
	}
	return isSigned, bits, nil
}

// parseBitFieldOperations parses BITFIELD operation tokens (ST-07).
func parseBitFieldOperations(operations []string) ([]bitFieldOperation, error) {
	ops := make([]bitFieldOperation, 0, len(operations))
	overflow := "WRAP" // Redis 默认 WRAP
	// BM-01：支持 `#` 前缀——`#N` 表示第 N 个类型宽度偏移（offset = N × bits），
	// 对齐 Redis 8.2.1：`u8 #1`=bit 8、`u16 #1`=bit 16、`u4 #3`=bit 12。
	parseOffset := func(tok string, bits int) (int64, error) {
		if strings.HasPrefix(tok, "#") {
			idx, ok := ParseRedisInt64(tok[1:])
			if !ok || idx < 0 {
				return 0, errors.New(bitFieldErrBadOffset)
			}
			return idx * int64(bits), nil
		}
		v, ok := ParseRedisInt64(tok)
		if !ok || v < 0 {
			return 0, errors.New(bitFieldErrBadOffset)
		}
		return v, nil
	}
	parseValue := func(tok string) (int64, error) {
		v, ok := ParseRedisInt64(tok)
		if !ok {
			return 0, errors.New("value is not an integer or out of range")
		}
		return v, nil
	}
	for i := 0; i < len(operations); {
		opName := strings.ToUpper(operations[i])
		i++
		if opName == "OVERFLOW" {
			if i >= len(operations) {
				return nil, errors.New("syntax error")
			}
			mode := strings.ToUpper(operations[i])
			i++
			switch mode {
			case "WRAP", "SAT", "FAIL":
				overflow = mode
			default:
				return nil, errors.New(bitFieldErrInvalidOverflow)
			}
			continue
		}
		var kind bitFieldOpKind
		switch opName {
		case "GET":
			kind = bitFieldGet
		case "SET":
			kind = bitFieldSet
		case "INCRBY":
			kind = bitFieldIncrBy
		default:
			return nil, errors.New("syntax error")
		}
		if i+1 >= len(operations) {
			return nil, errors.New("syntax error")
		}
		signed, bits, typeErr := parseBitFieldType(operations[i])
		if typeErr != nil {
			return nil, typeErr
		}
		offset, offErr := parseOffset(operations[i+1], bits)
		if offErr != nil {
			return nil, offErr
		}
		i += 2
		op := bitFieldOperation{kind: kind, signed: signed, bits: bits, offset: offset, overflow: overflow}
		if kind == bitFieldSet || kind == bitFieldIncrBy {
			if i >= len(operations) {
				return nil, errors.New("syntax error")
			}
			v, valErr := parseValue(operations[i])
			if valErr != nil {
				return nil, valErr
			}
			i++
			op.value = v
		}
		if offset+int64(bits) > int64(maxStringValueSize)*8 {
			return nil, errors.New("string exceeds maximum allowed size (proto-max-bulk-len)")
		}
		ops = append(ops, op)
	}
	return ops, nil
}

// bitFieldGetBit 读取 MSB-first 位（bit 0 = 字节 0 的最高位 0x80），越界返回 0。
func bitFieldGetBit(data []byte, off int64) byte {
	byteIdx := off / 8
	if byteIdx >= int64(len(data)) {
		return 0
	}
	return (data[byteIdx] >> (7 - uint(off%8))) & 1
}

// bitFieldSetBit 写入 MSB-first 位（调用方保证 data 已扩够）。
func bitFieldSetBit(data []byte, off int64, b byte) {
	byteIdx := off / 8
	mask := byte(1) << (7 - uint(off%8))
	if b != 0 {
		data[byteIdx] |= mask
	} else {
		data[byteIdx] &^= mask
	}
}

// bitFieldExtract 从 MSB-first 位流提取 bits 位整数（signed 做符号扩展）。
func bitFieldExtract(data []byte, off int64, bits int, signed bool) int64 {
	var v uint64
	for j := range bits {
		v = (v << 1) | uint64(bitFieldGetBit(data, off+int64(j)))
	}
	if signed && bits < 64 && v&(uint64(1)<<uint(bits-1)) != 0 {
		v |= ^uint64(0) << uint(bits)
	}
	return int64(v)
}

// bitFieldWrite 把 value 的低 bits 位按 MSB-first 写入（低 bits 位截断）。
func bitFieldWrite(data []byte, off int64, bits int, value int64) {
	uv := uint64(value)
	for j := range bits {
		shift := uint(bits - 1 - j)
		bitFieldSetBit(data, off+int64(j), byte((uv>>shift)&1))
	}
}

// bitFieldBounds 返回 signed/unsigned bits 位的取值范围。
func bitFieldBounds(signed bool, bits int) (lo, hi *big.Int) {
	if signed {
		half := new(big.Int).Lsh(big.NewInt(1), uint(bits-1))
		hi = new(big.Int).Sub(half, big.NewInt(1))
		lo = new(big.Int).Neg(half)
		return lo, hi
	}
	hi = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), uint(bits)), big.NewInt(1))
	return big.NewInt(0), hi
}

// bitFieldIncrApply 做 INCRBY 溢出处理（WRAP/SAT/FAIL）。
// 返回 (新值, 是否溢出, 是否应写入该字段)。FAIL 溢出时 overflowed=true 且
// 调用方以 nil 元素回复且不改该字段。
func bitFieldIncrApply(old int64, op bitFieldOperation) (newVal int64, overflowed bool, apply bool) {
	lo, hi := bitFieldBounds(op.signed, op.bits)
	sum := new(big.Int).Add(big.NewInt(old), big.NewInt(op.value))
	if sum.Cmp(lo) >= 0 && sum.Cmp(hi) <= 0 {
		return sum.Int64(), false, true
	}
	switch op.overflow {
	case "FAIL":
		return 0, true, false
	case "SAT":
		if sum.Cmp(lo) < 0 {
			return lo.Int64(), true, true
		}
		return hi.Int64(), true, true
	default: // WRAP
		mod := new(big.Int).Lsh(big.NewInt(1), uint(op.bits))
		wrapped := new(big.Int).Mod(sum, mod)
		if op.signed {
			half := new(big.Int).Lsh(big.NewInt(1), uint(op.bits-1))
			if wrapped.Cmp(half) >= 0 {
				wrapped.Sub(wrapped, mod)
			}
		}
		return wrapped.Int64(), true, true
	}
}

// BitField implements the BITFIELD command (ST-07).
// 返回 []any：int64 结果；nil 表示 OVERFLOW FAIL 溢出的空元素。
func (s *BotreonStore) BitField(key string, operations []string) ([]any, error) {
	ops, err := parseBitFieldOperations(operations)
	if err != nil {
		return nil, err
	}
	if len(ops) == 0 {
		return []any{}, nil
	}
	hasWrite := false
	for _, op := range ops {
		if op.kind != bitFieldGet {
			hasWrite = true
			break
		}
	}
	results := make([]any, 0, len(ops))

	if !hasWrite {
		// 纯 GET：只读、无锁、不扩写、不创建键（ST-07）。
		err = s.db.View(func(txn *badger.Txn) error {
			live, readErr := s.stringReadCheckInTxn(txn, key)
			if readErr != nil {
				return readErr
			}
			var data []byte
			if live {
				data, readErr = s.getStringBytes(txn, key)
				if readErr != nil {
					return readErr
				}
			}
			for _, op := range ops {
				results = append(results, bitFieldExtract(data, op.offset, op.bits, op.signed))
			}
			return nil
		})
		return results, err
	}

	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err = s.retryUpdate(func(txn *badger.Txn) error {
		results = results[:0]
		live, err := s.stringWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		var data []byte
		if live {
			data, err = s.getStringBytes(txn, key)
			if err != nil {
				return err
			}
			// 拷贝一份，避免原地修改读到的切片。
			data = append([]byte(nil), data...)
		}
		modified := false
		// BM-03：跟踪最大写覆盖长度与是否有写操作尝试（含被 OVERFLOW FAIL 跳过）。
		// Redis 对 missing 键上含写操作的 BITFIELD 总是创建键——即使所有写都被 FAIL
		// 跳过——返回覆盖长度的零填充串；已存在键且全部 FAIL 则保持原值。
		maxNeed := 0
		writeAttempted := false
		for _, op := range ops {
			switch op.kind {
			case bitFieldGet:
				results = append(results, bitFieldExtract(data, op.offset, op.bits, op.signed))
			case bitFieldSet:
				writeAttempted = true
				need := int((op.offset + int64(op.bits) + 7) / 8)
				if need > maxNeed {
					maxNeed = need
				}
				old := bitFieldExtract(data, op.offset, op.bits, op.signed)
				// BM-02：OVERFLOW FAIL 且 SET 值超出类型范围 → 不写入，回报 nil 元素，
				// 继续后续操作（对齐 Redis 8.2.1；INCRBY 已有此语义）。
				if op.overflow == "FAIL" {
					lo, hi := bitFieldBounds(op.signed, op.bits)
					v := big.NewInt(op.value)
					if v.Cmp(lo) < 0 || v.Cmp(hi) > 0 {
						results = append(results, nil)
						continue
					}
				}
				if need > len(data) {
					data = append(data, make([]byte, need-len(data))...)
				}
				bitFieldWrite(data, op.offset, op.bits, op.value)
				results = append(results, old)
				modified = true
			case bitFieldIncrBy:
				writeAttempted = true
				need := int((op.offset + int64(op.bits) + 7) / 8)
				if need > maxNeed {
					maxNeed = need
				}
				old := bitFieldExtract(data, op.offset, op.bits, op.signed)
				newVal, _, apply := bitFieldIncrApply(old, op)
				if !apply {
					// OVERFLOW FAIL：该字段不改，回报 nil 元素，继续后续操作。
					results = append(results, nil)
					continue
				}
				if need > len(data) {
					data = append(data, make([]byte, need-len(data))...)
				}
				bitFieldWrite(data, op.offset, op.bits, newVal)
				results = append(results, newVal)
				modified = true
			}
		}
		if !modified {
			// BM-03：missing 键 + 有写操作尝试（全被 FAIL 跳过）→ 创建零填充串。
			if !live && writeAttempted && maxNeed > 0 {
				data = make([]byte, maxNeed)
			} else {
				return nil
			}
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		// ST-04：BITFIELD 写保留既有 TTL。
		return s.setValueWithCompressionPreserveTTL(txn, []byte(strKey), data)
	}, 30, encodePropagateStringArgs([]byte("BITFIELD"), append([]string{key}, operations...)))
	return results, err
}

// SetOptions 描述 SET 命令的完整选项（ST-03）。ExpireAtSec 为秒级绝对过期时间。
type SetOptions struct {
	Key         string
	Value       string
	NX          bool
	XX          bool
	Get         bool
	KeepTTL     bool
	HasExpiry   bool
	ExpireAtSec uint64
}

// SetOutcome 是 SetWithOptions 的结果（供 server 构造 RESP）。
type SetOutcome struct {
	Written   bool
	OldExists bool
	OldValue  string
}

// SetWithOptions 实现 Redis SET 的完整选项语义（ST-03）：
//   - 校验 NX/XX 互斥（server 已校验选项组合；此处兜底）
//   - 活异类型键：GET → ErrWrongType（不改写）；NX → 不写返回 nil；XX/无条件 → 覆盖
//   - NX GET 命中已有 string → 不写，返回旧值；XX GET 命中 → 写并返回旧值
//   - KEEPTTL 保留原键 TTL（含异类型旧键）；否则清 TTL（Redis SET 语义）
//   - 过期时间用秒级绝对点；已在过去/现在 → 键立即消失（仍回 OK，不留 TYPE_ 孤儿）
func (s *BotreonStore) SetWithOptions(opts SetOptions) (SetOutcome, error) {
	if opts.NX && opts.XX {
		return SetOutcome{}, errors.New("syntax error")
	}
	if opts.KeepTTL && opts.HasExpiry {
		return SetOutcome{}, errors.New("syntax error")
	}
	if err := s.checkErrorInjector("Set"); err != nil {
		return SetOutcome{}, err
	}
	key := opts.Key
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var out SetOutcome
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		out = SetOutcome{}
		alive, keyType, err := s.keyIsAliveInTxn(txn, key)
		if err != nil {
			return err
		}
		if alive && keyType != KeyTypeString && opts.Get {
			return ErrWrongType
		}
		if alive {
			out.OldExists = true
			if keyType == KeyTypeString && opts.Get {
				v, readErr := s.readStringValueInTxn(txn, key)
				if readErr != nil && !errors.Is(readErr, badger.ErrKeyNotFound) {
					return readErr
				}
				out.OldValue = v
			}
		}
		if opts.NX && out.OldExists {
			return nil // 不写
		}
		if opts.XX && !out.OldExists {
			return nil // 不写
		}
		// 计算要保留的旧 TTL（KeepTTL，任意旧类型）。
		var keptExpiresAt uint64
		if opts.KeepTTL && alive {
			if keyType == KeyTypeString {
				if item, getErr := txn.Get([]byte(s.stringKey(key))); getErr == nil {
					if exp := item.ExpiresAt(); exp > uint64(time.Now().Unix()) {
						keptExpiresAt = exp
					}
				}
			} else {
				keptExpiresAt = s.existingExpiryInTxn(txn, key, keyType)
			}
		}
		// 写路径准备：清扫任意旧类型容器数据（活/死）。
		if keyType != "" {
			if err := purgeContainerDataInTxn(txn, s, key, keyType); err != nil {
				return err
			}
			if keyType == KeyTypeSortedSet {
				s.markZSetDirty(key)
			}
			if err := txn.Delete(TypeOfKeyGet(key)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
		}
		out.Written = true
		// 过期点已在过去/现在：Redis 返回 OK 但键立即不存在；不落 TYPE_ 孤儿。
		if opts.HasExpiry && opts.ExpireAtSec <= uint64(time.Now().Unix()) {
			return nil
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		var expiresAt uint64
		switch {
		case opts.HasExpiry:
			expiresAt = opts.ExpireAtSec
		case opts.KeepTTL:
			expiresAt = keptExpiresAt
		}
		strKey := s.stringKey(key)
		return s.setEntryWithCompressionExpiresAt(txn, []byte(strKey), []byte(opts.Value), expiresAt)
	}, 30, func() []byte {
		if !out.Written {
			// 条件未满足（NX/XX）无实际写——占 ts 的 NOOP 墓碑。
			return noopLogValue()
		}
		if opts.HasExpiry && opts.ExpireAtSec == 0 {
			// 过期点已在过去：实际效果是删除键；不能传 PXAT 0（从侧重放校验非法）。
			return encodePropagateCommand([]byte("DEL"), []byte(key))
		}
		args := [][]byte{[]byte("SET"), []byte(key), []byte(opts.Value)}
		if opts.NX {
			args = append(args, []byte("NX"))
		}
		if opts.XX {
			args = append(args, []byte("XX"))
		}
		if opts.Get {
			args = append(args, []byte("GET"))
		}
		if opts.KeepTTL {
			args = append(args, []byte("KEEPTTL"))
		}
		if opts.HasExpiry {
			args = append(args, []byte("PXAT"), []byte(strconv.FormatUint(opts.ExpireAtSec*1000, 10)))
		}
		return encodePropagateCommand(args...)
	})
	if err != nil {
		return SetOutcome{}, err
	}
	return out, nil
}

// GetDel 实现原子 GETDEL（ST-13）：读值与删除在同一事务内。
func (s *BotreonStore) GetDel(key string) (string, bool, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var value string
	found := false
	err := s.retryUpdate(func(txn *badger.Txn) error {
		value = ""
		found = false
		live, err := s.stringReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			return nil
		}
		v, readErr := s.readStringValueInTxn(txn, key)
		if readErr != nil {
			if errors.Is(readErr, badger.ErrKeyNotFound) {
				return nil
			}
			return readErr
		}
		value = v
		found = true
		if err := txn.Delete([]byte(s.stringKey(key))); err != nil {
			return err
		}
		return txn.Delete(TypeOfKeyGet(key))
	}, 30, encodePropagateCommand([]byte("GETDEL"), []byte(key)))
	return value, found, err
}

// GetEx 实现 GETEX（ST-13）：读取值并原子地修改过期策略。
//   - persist=true → 移除 TTL
//   - hasExpire=true → 设置为绝对毫秒过期点（过去/现在 → 返回值后删除键）
func (s *BotreonStore) GetEx(
	key string,
	persist bool,
	hasExpire bool,
	expireAtSec uint64,
) (string, bool, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var value string
	found := false
	action := byte('n') // n:无改动作(纯GET)；p:PERSIST；d:立即删除；e:设置绝对毫秒过期
	nowSec := uint64(time.Now().Unix())
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		value = ""
		found = false
		action = 'n'
		live, err := s.stringReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			return nil
		}
		item, getErr := txn.Get([]byte(s.stringKey(key)))
		if getErr != nil {
			if errors.Is(getErr, badger.ErrKeyNotFound) {
				return nil
			}
			return getErr
		}
		rawStored, copyErr := item.ValueCopy(nil)
		if copyErr != nil {
			return copyErr
		}
		decoded, decErr := decompressData(rawStored)
		if decErr != nil {
			return decErr
		}
		value = string(decoded)
		found = true
		strKey := []byte(s.stringKey(key))
		if hasExpire {
			if expireAtSec <= nowSec {
				// 过去/现在 → 立即删除键（仍返回旧值）。
				action = 'd'
				if delErr := txn.Delete(strKey); delErr != nil {
					return delErr
				}
				return txn.Delete(TypeOfKeyGet(key))
			}
			action = 'e'
			e := badger.NewEntry(strKey, rawStored)
			e.ExpiresAt = expireAtSec
			return txn.SetEntry(e)
		}
		if persist {
			// 去掉 TTL：重写同值 entry（无 ExpiresAt）。
			action = 'p'
			return txn.Set(strKey, rawStored)
		}
		return nil
	}, 30, func() []byte {
		if !found {
			return noopLogValue()
		}
		switch action {
		case 'd':
			return encodePropagateCommand([]byte("DEL"), []byte(key))
		case 'p':
			return encodePropagateCommand([]byte("PERSIST"), []byte(key))
		case 'e':
			return encodePropagateCommand(
				[]byte("PEXPIREAT"),
				[]byte(key),
				[]byte(strconv.FormatUint(expireAtSec*1000, 10)),
			)
		default:
			return noopLogValue()
		}
	})
	if err != nil {
		return "", false, err
	}
	return value, found, nil
}
