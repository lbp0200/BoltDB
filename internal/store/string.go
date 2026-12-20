package store

import (
	"errors"
	"fmt"
	"math"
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
		// Redis 语义：SET 无条件覆盖任何类型（LS-14）。异类型/已过期键的
		// 容器数据一并清扫，防止存储残留泄漏。
		badgerTypeKey := TypeOfKeyGet(key)
		item, err := txn.Get(badgerTypeKey)
		if err == nil {
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			oldType := string(val)
			if oldType != "" && oldType != KeyTypeString {
				if purgeErr := purgeContainerDataInTxn(txn, s, key, oldType); purgeErr != nil {
					return purgeErr
				}
				if oldType == KeyTypeSortedSet {
					s.markZSetDirty(key)
				}
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		if err := txn.Set(badgerTypeKey, []byte(KeyTypeString)); err != nil {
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
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		// Redis 语义：SET 无条件覆盖任何类型（LS-14，同 Set）
		typeKey := TypeOfKeyGet(key)
		item, err := txn.Get(typeKey)
		if err == nil {
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			oldType := string(val)
			if oldType != "" && oldType != KeyTypeString {
				if purgeErr := purgeContainerDataInTxn(txn, s, key, oldType); purgeErr != nil {
					return purgeErr
				}
				if oldType == KeyTypeSortedSet {
					s.markZSetDirty(key)
				}
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		return s.setEntryWithCompression(
			txn,
			[]byte(strKey),
			[]byte(value),
			ttl,
		)
	}, 30, encodePropagateCommand(
		[]byte("SET"),
		[]byte(key),
		[]byte(value),
		[]byte("PXAT"),
		[]byte(strconv.FormatInt(time.Now().Add(ttl).UnixMilli(), 10)),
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
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	success := false
	err := s.retryUpdate(func(txn *badger.Txn) error {
		success = false // reset each attempt; stale value must not survive conflict retry
		strKey := s.stringKey(key)
		_, err := txn.Get([]byte(strKey))
		if err == nil {
			// 键已存在
			return nil
		}
		if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		// 键不存在，可以设置
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		if err := s.setValueWithCompression(txn, []byte(strKey), []byte(value)); err != nil {
			return err
		}
		success = true
		return nil
	}, 30, encodePropagateCommand([]byte("SETNX"), []byte(key), []byte(value)))
	return success, err
}

// GetSet 实现 Redis GETSET 命令，设置新值并返回旧值
func (s *BotreonStore) GetSet(key string, value string) (string, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var oldValue string
	err := s.retryUpdate(func(txn *badger.Txn) error {
		oldValue = "" // reset each attempt; stale value must not survive conflict retry
		strKey := s.stringKey(key)
		item, err := txn.Get([]byte(strKey))
		if err == nil {
			val, err := s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			oldValue = string(val)
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		return s.setValueWithCompression(txn, []byte(strKey), []byte(value))
	}, 30, encodePropagateCommand([]byte("GETSET"), []byte(key), []byte(value)))
	if err != nil {
		return "", err
	}
	return oldValue, nil
}

// MGet 实现 Redis MGET 命令，获取多个键的值
func (s *BotreonStore) MGet(keys ...string) ([]string, error) {
	values := make([]string, len(keys))
	err := s.db.View(func(txn *badger.Txn) error {
		for i, key := range keys {
			// Check type first to avoid returning garbled data for non-string keys
			typeKey := TypeOfKeyGet(key)
			item, err := txn.Get(typeKey)
			if err != nil {
				if errors.Is(err, badger.ErrKeyNotFound) {
					values[i] = "" // 键不存在返回空字符串
					continue
				}
				return err
			}
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			keyType := string(val)
			if keyType != "" && keyType != KeyTypeString {
				return ErrWrongType
			}

			// Read the string value
			strKey := s.stringKey(key)
			item, err = txn.Get([]byte(strKey))
			if err != nil {
				if errors.Is(err, badger.ErrKeyNotFound) {
					values[i] = "" // 键不存在返回空字符串
					continue
				}
				return err
			}
			val, err = s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			values[i] = string(val)
		}
		return nil
	})
	return values, err
}

// MSet 实现 Redis MSET 命令，设置多个键值对
func (s *BotreonStore) MSet(keyValues ...string) error {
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
			if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
				return err
			}
			strKey := s.stringKey(key)
			if err := txn.Set([]byte(strKey), []byte(value)); err != nil {
				return err
			}
		}
		return nil
	}, 30, encodePropagateStringArgs([]byte("MSET"), keyValues))
}

// MSetNX 实现 Redis MSETNX 命令，仅当所有键都不存在时设置多个键值对
func (s *BotreonStore) MSetNX(keyValues ...string) (bool, error) {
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
		// 先检查所有键是否都不存在
		for i := 0; i < len(keyValues); i += 2 {
			key := keyValues[i]
			strKey := s.stringKey(key)
			_, err := txn.Get([]byte(strKey))
			if err == nil {
				// 至少有一个键存在，不能设置
				return nil
			}
			if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
		}
		// 所有键都不存在，可以设置
		for i := 0; i < len(keyValues); i += 2 {
			key := keyValues[i]
			value := keyValues[i+1]
			if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
				return err
			}
			strKey := s.stringKey(key)
			if err := txn.Set([]byte(strKey), []byte(value)); err != nil {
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
	// 读缓存已移除，直接读取 BadgerDB

	var val string
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(TypeOfKeyGet(key))
		if err == nil {
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			keyType := string(val)
			if keyType != "" && keyType != KeyTypeString {
				return ErrWrongType
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		strKey := s.stringKey(key)
		item2, err := txn.Get([]byte(strKey))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return ErrKeyNotFound // 返回特定错误表示键不存在
			}
			return err
		}
		valBytes, err := s.getValueWithDecompression(item2)
		if err != nil {
			return err
		}
		val = string(valBytes)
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
	intVal, err := strconv.ParseInt(string(val), 10, 64)
	if err != nil {
		return 0, errors.New("value is not an integer")
	}
	return intVal, nil
}

// setIntValue 设置整数值
func (s *BotreonStore) setIntValue(txn *badger.Txn, key string, value int64) error {
	if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
		return err
	}
	strKey := s.stringKey(key)
	if err := txn.Set([]byte(strKey), []byte(strconv.FormatInt(value, 10))); err != nil {
		return err
	}
	return nil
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
		// Check if key exists with a different type before overwriting
		typeKey := TypeOfKeyGet(key)
		item, err := txn.Get(typeKey)
		if err == nil {
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			keyType := string(val)
			if keyType != "" && keyType != KeyTypeString {
				return ErrWrongType
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		oldValue, err := s.getIntValue(txn, key)
		if err != nil {
			return err
		}
		// Check for overflow/underflow
		if increment > 0 && oldValue > math.MaxInt64-increment {
			return errors.New("increment overflow")
		}
		if increment < 0 && oldValue < math.MinInt64-increment {
			return errors.New("increment overflow")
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
	return s.INCRBY(key, -decrement)
}

// INCRBYFLOAT 实现 Redis INCRBYFLOAT 命令，将键的值增加指定浮点数
func (s *BotreonStore) INCRBYFLOAT(key string, increment float64) (float64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var newValue float64
	var newValueStr string
	err := s.retryUpdate(func(txn *badger.Txn) error {
		newValue = 0
		newValueStr = "" // reset each attempt; stale value must not survive conflict retry
		strKey := s.stringKey(key)
		item, err := txn.Get([]byte(strKey))
		var oldFloat float64
		if err == nil {
			val, err := s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			oldFloat, err = strconv.ParseFloat(string(val), 64)
			if err != nil {
				return errors.New("value is not a valid float")
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		newValue = oldFloat + increment
		if math.IsInf(newValue, 0) || math.IsNaN(newValue) {
			return errors.New("increment would produce NaN or Infinity")
		}
		newValueStr = strconv.FormatFloat(
			newValue,
			'f',
			-1,
			64,
		)
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		return s.setValueWithCompression(txn, []byte(strKey), []byte(newValueStr))
	}, 30, encodePropagateCommand([]byte("INCRBYFLOAT"), []byte(key), []byte(strconv.FormatFloat(
		increment,
		'f',
		-1,
		64,
	))))
	if err != nil {
		return 0, err
	}
	return newValue, nil
}

// APPEND 实现 Redis APPEND 命令，追加字符串
func (s *BotreonStore) APPEND(key string, value string) (int, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	// Single transaction: read old value + write new value (eliminates View→Update gap)
	var newLength int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		strKey := s.stringKey(key)
		var existingValue string
		item, err := txn.Get([]byte(strKey))
		if err == nil {
			val, vErr := s.getValueWithDecompression(item)
			if vErr != nil {
				return vErr
			}
			existingValue = string(val)
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		newValue := existingValue + value
		newLength = len(newValue)

		// Check type
		badgerTypeKey := TypeOfKeyGet(key)
		typeItem, tErr := txn.Get(badgerTypeKey)
		if tErr == nil {
			typeVal, vErr := typeItem.ValueCopy(nil)
			if vErr != nil {
				return vErr
			}
			keyType := string(typeVal)
			if keyType != "" && keyType != KeyTypeString {
				return ErrWrongType
			}
		} else if !errors.Is(tErr, badger.ErrKeyNotFound) {
			return tErr
		}

		if err := txn.Set(badgerTypeKey, []byte(KeyTypeString)); err != nil {
			return err
		}
		return s.setValueWithCompression(txn, []byte(strKey), []byte(newValue))
	}, 30, encodePropagateCommand([]byte("APPEND"), []byte(key), []byte(value)))
	return newLength, err
}

// StrLen 实现 Redis STRLEN 命令，获取字符串长度
func (s *BotreonStore) StrLen(key string) (int, error) {
	var length int
	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeString); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		item, err := txn.Get([]byte(strKey))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				length = 0
				return nil
			}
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

// GetRange 实现 Redis GETRANGE 命令，获取字符串的子串
func (s *BotreonStore) GetRange(key string, start, end int) (string, error) {
	var result string
	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeString); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		item, err := txn.Get([]byte(strKey))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				result = ""
				return nil
			}
			return err
		}
		val, err := s.getValueWithDecompression(item)
		if err != nil {
			return err
		}
		str := string(val)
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
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var newLength int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		strKey := s.stringKey(key)
		item, err := txn.Get([]byte(strKey))
		var existingValue string
		if err == nil {
			val, err := s.getValueWithDecompression(item)
			if err != nil {
				return err
			}
			existingValue = string(val)
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		if offset > len(existingValue) {
			existingValue += string(make([]byte, offset-len(existingValue)))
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
		return s.setValueWithCompression(txn, []byte(strKey), []byte(newValue))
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
		// 保存（带压缩）
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(key)
		return s.setValueWithCompression(txn, []byte(strKey), data)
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
		// 获取所有源键的数据
		sources := make([][]byte, len(keys))
		maxLen := 0
		for i, key := range keys {
			data, err := s.getStringBytes(txn, key)
			if err != nil {
				return err
			}
			sources[i] = data
			if len(data) > maxLen {
				maxLen = len(data)
			}
		}
		if maxLen == 0 {
			// 所有键都为空，结果也为空
			if err := txn.Set(TypeOfKeyGet(destKey), []byte(KeyTypeString)); err != nil {
				return err
			}
			strKey := s.stringKey(destKey)
			return txn.Set([]byte(strKey), []byte{})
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
		// 保存结果
		if err := txn.Set(TypeOfKeyGet(destKey), []byte(KeyTypeString)); err != nil {
			return err
		}
		strKey := s.stringKey(destKey)
		return txn.Set([]byte(strKey), result)
	}, 30, encodePropagateStringArgs([]byte("BITOP"), append([]string{op, destKey}, keys...)))
	return resultLength, err
}

// BitPos 实现 Redis BITPOS 命令，查找第一个设置或清除的位
func (s *BotreonStore) BitPos(key string, bit int, start, end int) (int, error) {
	return s.BitPosWithUnit(BitPosWithUnitOptions{
		Key:   key,
		Bit:   bit,
		Start: start,
		End:   end,
		Unit:  "BYTE",
	})
}

// BitPosWithUnitOptions holds parameters for BitPosWithUnit.
type BitPosWithUnitOptions struct {
	Key   string
	Bit   int
	Start int
	End   int
	Unit  string
}

// BitPosWithUnit 实现 BITPOS 的 BYTE/BIT 单位（Redis 7 语义）：
// BYTE 时 start/end 是字节索引；BIT 时是位索引，返回位索引位置。
func (s *BotreonStore) BitPosWithUnit(opts BitPosWithUnitOptions) (int, error) {
	key := opts.Key
	bit := opts.Bit
	start := opts.Start
	end := opts.End
	unit := opts.Unit
	pos := -1
	err := s.db.View(func(txn *badger.Txn) error {
		data, err := s.getStringBytes(txn, key)
		if err != nil {
			return err
		}
		if len(data) == 0 {
			if bit == 1 {
				pos = -1
			} else {
				pos = 0
			}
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
			// 逐位查找（返回位索引）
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
		// 查找指定位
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
		// 未找到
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

// BitFieldResult represents the result of a BITFIELD operation
type BitFieldResult struct {
	Value       int64 // The result value (nil if overflow)
	Overshifted bool  // Whether the result was overflowed/undershifted
}

// BitFieldResultWithOverflow wraps a result with overflow information
type BitFieldResultWithOverflow struct {
	Value    int64
	Overflow string // "overflow", "sat", "fail"
}

// parseBitFieldType parses a type string like "i8", "u16", "i32", "u64" etc.
func parseBitFieldType(typeStr string) (isSigned bool, bits int, err error) {
	if len(typeStr) < 2 {
		return false, 0, fmt.Errorf("invalid type: %s", typeStr)
	}
	switch typeStr[0] {
	case 'i':
		isSigned = true
	case 'u':
		isSigned = false
	default:
		return false, 0, fmt.Errorf("invalid type: %s", typeStr)
	}
	bits, err = strconv.Atoi(typeStr[1:])
	if err != nil {
		return false, 0, fmt.Errorf("invalid bit count: %s", typeStr)
	}
	if bits <= 0 || bits > 64 {
		return false, 0, fmt.Errorf("invalid bit count: %d", bits)
	}
	return isSigned, bits, nil
}

// BitField implements the BITFIELD command
// BITFIELD key [GET type offset | SET type offset value | INCRBY type offset increment] ...
func (s *BotreonStore) BitField(key string, operations []string) ([]any, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	// Parse operations

	ops, err := parseBitFieldOperations(operations)
	if err != nil {
		return nil, err
	}

	// Execute operations in a transaction
	results := make([]any, 0, len(ops))

	err = s.retryUpdate(func(txn *badger.Txn) error {
		// First, get the current value
		data, err := s.getStringBytes(txn, key)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				// Key doesn't exist, treat as all zeros
				data = []byte{}
			} else {
				return err
			}
		}
		originalLen := len(data)
		var remainingTTL time.Duration

		for _, op := range ops {
			// Convert offset: negative means counting from the end of the
			// string (Redis BITFIELD semantics: -1 = last bit, -8 = last byte).
			bitOffset := op.offset
			if bitOffset < 0 {
				bitOffset = int64(len(data))*8 + bitOffset
				if bitOffset < 0 {
					return errors.New("BITFIELD: offset out of range")
				}
			}

			// Calculate byte and bit positions
			byteIndex := int(bitOffset) / 8
			numBytes := (int(bitOffset) + int(op.bits) + 7) / 8

			// Ensure data is long enough
			if byteIndex >= len(data) {
				newData := make([]byte, numBytes)
				copy(newData, data)
				data = newData
			}

			// Extract value from data (LSB first: offset 0 = bit 0, offset 1 = bit 1, etc.)
			var extractedValue int64 = 0
			for j := range op.bits {
				currentBitOffset := bitOffset + int64(j)
				currentByteIndex := int(currentBitOffset) / 8
				currentBitIndex := uint(currentBitOffset) % 8
				if currentByteIndex < len(data) && (data[currentByteIndex]&(1<<currentBitIndex)) != 0 {
					extractedValue |= int64(1) << uint(j)
				}
			}

			// For signed types, convert from unsigned to signed
			if op.isSigned {
				// Check if the sign bit is set
				signBit := int64(1) << (uint(op.bits) - 1)
				if (extractedValue & signBit) != 0 {
					// Sign extend: fill all bits above op.bits with 1s
					// mask = all 1s for bits >= op.bits (e.g., 0xFF...80 for 8 bits)
					mask := ^(int64(1) << uint(op.bits)) + 1
					extractedValue |= mask
				}
			}

			var resultValue int64
			switch op.op {
			case "GET":
				resultValue = extractedValue
				results = append(results, resultValue)
			case "SET":
				// Write value to data (LSB first)
				for j := range op.bits {
					currentBitOffset := bitOffset + int64(j)
					currentByteIndex := int(currentBitOffset) / 8
					currentBitIndex := uint(currentBitOffset) % 8
					bitValue := (op.value >> uint(j)) & 1
					if bitValue == 1 {
						data[currentByteIndex] |= (1 << currentBitIndex)
					} else {
						data[currentByteIndex] &^= (1 << currentBitIndex)
					}
				}
				resultValue = extractedValue
				results = append(results, resultValue)
			case "INCRBY":
				if err := applyBitFieldIncrBy(
					data,
					bitOffset,
					extractedValue,
					op,
					&results,
				); err != nil {
					return err
				}
				continue // INCRBY write-back already handled above
			}

			// Update TTL if needed (compute remaining TTL before any deletion)
			if len(data) > originalLen {
				typeKey := TypeOfKeyGet(key)
				if item, err := txn.Get(typeKey); err == nil {
					val, err := item.ValueCopy(nil)
					if err != nil {
						return err
					}
					if string(val) == KeyTypeString {
						strKey := s.stringKey(key)
						if strItem, err := txn.Get([]byte(strKey)); err == nil {
							if expiresAt := strItem.ExpiresAt(); expiresAt > 0 {
								nowUnix := uint64(time.Now().Unix())
								// 秒格式
								if expiresAt > nowUnix {
									// #nosec G115 - expiresAt is within int64 range
									remainingTTL = time.Duration(expiresAt-nowUnix) * time.Second
								}
							}
						}
					}
				}
			}
		}

		if err := s.saveBitFieldData(
			txn,
			key,
			data,
			remainingTTL,
		); err != nil {
			return err
		}
		return nil
	}, 30, encodePropagateStringArgs([]byte("BITFIELD"), append([]string{key}, operations...)))

	return results, err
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
			if err := txn.Set(TypeOfKeyGet(e.Key), []byte(KeyTypeString)); err != nil {
				return err
			}
			strKey := s.stringKey(e.Key)
			if err := s.setEntryWithCompression(
				txn,
				[]byte(strKey),
				[]byte(e.Value),
				e.TTL,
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

type bitFieldOperation struct {
	op       string // "GET", "SET", "INCRBY"
	isSigned bool
	bits     int
	offset   int64
	value    int64
	overflow string // "WRAP" (default), "SAT", "FAIL"
}

// parseBitFieldOperations parses BITFIELD operation tokens.
func parseBitFieldOperations(operations []string) ([]bitFieldOperation, error) {
	ops := make([]bitFieldOperation, 0, len(operations))
	overflow := "WRAP" // Redis 默认 WRAP
	for i := 0; i < len(operations); {
		opName := operations[i]
		i++

		// OVERFLOW <WRAP|SAT|FAIL> 选项：作用于其后的 INCRBY 操作
		if strings.EqualFold(opName, "OVERFLOW") {
			if i >= len(operations) {
				return nil, errors.New("BITFIELD: missing OVERFLOW mode")
			}
			mode := strings.ToUpper(operations[i])
			i++
			switch mode {
			case "WRAP", "SAT", "FAIL":
				overflow = mode
			default:
				return nil, fmt.Errorf("BITFIELD: invalid OVERFLOW mode: %s", mode)
			}
			continue
		}

		if i >= len(operations) {
			return nil, fmt.Errorf("BITFIELD: missing arguments for %s", opName)
		}

		// Next argument should be the type (e.g., "u8", "i16")
		typeStr := operations[i]
		i++

		isSigned, bits, err := parseBitFieldType(typeStr)
		if err != nil {
			return nil, err
		}

		if i >= len(operations) {
			return nil, fmt.Errorf("BITFIELD: missing offset for %s %s", opName, typeStr)
		}

		offsetStr := operations[i]
		i++

		offset, err := strconv.ParseInt(offsetStr, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("BITFIELD: invalid offset: %s", offsetStr)
		}

		var value int64 = 0
		if opName == "SET" || opName == "INCRBY" {
			if i >= len(operations) {
				return nil, fmt.Errorf("BITFIELD: missing value for %s %s", opName, typeStr)
			}
			valueStr := operations[i]
			i++
			value, err = strconv.ParseInt(valueStr, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("BITFIELD: invalid value: %s", valueStr)
			}
		}

		ops = append(ops, bitFieldOperation{
			op:       opName,
			isSigned: isSigned,
			bits:     bits,
			offset:   offset,
			value:    value,
			overflow: overflow,
		})
	}
	return ops, nil
}

// applyBitFieldIncrBy applies INCRBY overflow handling and writes result bits.
func applyBitFieldIncrBy(data []byte, bitOffset, extractedValue int64, op bitFieldOperation, results *[]any) error {
	// Calculate new value with overflow handling.
	// Use subtraction-based detection to avoid Go int64 silent wrap.
	if op.isSigned {
		// 有符号范围 [-(2^(bits-1)), 2^(bits-1)-1]
		minVal := int64(-(1 << uint(op.bits-1)))
		maxVal := int64((1 << uint(op.bits-1)) - 1)
		overflowed := false
		if op.value > 0 && extractedValue > maxVal-op.value {
			overflowed = true
		} else if op.value < 0 && extractedValue < minVal-op.value {
			overflowed = true
		}
		newValue := extractedValue + op.value
		if overflowed {
			switch op.overflow {
			case "FAIL":
				return errors.New("BITFIELD: overflow detected")
			case "SAT":
				if op.value > 0 {
					newValue = maxVal
				} else {
					newValue = minVal
				}
			default: // WRAP
				if op.bits < 64 {
					mod := int64(1) << uint(op.bits)
					newValue %= mod
					if newValue >= int64(1)<<uint(op.bits-1) {
						newValue -= mod
					}
				}
			}
		}
		// Write new value to data (LSB first)
		for j := range op.bits {
			currentBitOffset := bitOffset + int64(j)
			currentByteIndex := int(currentBitOffset) / 8
			currentBitIndex := uint(currentBitOffset) % 8
			bitValue := (newValue >> uint(j)) & 1
			if bitValue == 1 {
				data[currentByteIndex] |= (1 << currentBitIndex)
			} else {
				data[currentByteIndex] &^= (1 << currentBitIndex)
			}
		}
		*results = append(*results, newValue)
	} else {
		// 无符号范围 [0, 2^bits-1]
		if op.bits == 64 {
			// u64: use uint64 arithmetic to avoid int64(1)<<64 overflow
			uOld := uint64(extractedValue)
			uInc := uint64(op.value)
			uNew := uOld + uInc
			// Detect overflow for both positive and negative increments
			overflowed := false
			if op.value > 0 {
				overflowed = uNew < uOld // carry-out
			} else if op.value < 0 {
				overflowed = uNew > uOld // borrow (underflow)
			}
			if overflowed {
				switch op.overflow {
				case "FAIL":
					return errors.New("BITFIELD: overflow detected")
				case "SAT":
					if op.value > 0 {
						uNew = math.MaxUint64
					} else {
						uNew = 0
					}
				default: // WRAP: unsigned wrap is the natural result
				}
			}
			newValue := int64(uNew)
			for j := range op.bits {
				currentBitOffset := bitOffset + int64(j)
				currentByteIndex := int(currentBitOffset) / 8
				currentBitIndex := uint(currentBitOffset) % 8
				bitValue := (newValue >> uint(j)) & 1
				if bitValue == 1 {
					data[currentByteIndex] |= (1 << currentBitIndex)
				} else {
					data[currentByteIndex] &^= (1 << currentBitIndex)
				}
			}
			*results = append(*results, newValue)
		} else {
			// bits < 64: safe to use int64
			maxVal := int64((1 << uint(op.bits)) - 1)
			newValue := extractedValue + op.value
			overflowed := false
			if op.value > 0 && extractedValue > maxVal-op.value {
				overflowed = true
			} else if op.value < 0 && extractedValue < 0-op.value {
				overflowed = true
			}
			if overflowed {
				switch op.overflow {
				case "FAIL":
					return errors.New("BITFIELD: overflow detected")
				case "SAT":
					if op.value > 0 {
						newValue = maxVal
					} else {
						newValue = 0
					}
				default: // WRAP
					mod := int64(1) << uint(op.bits)
					newValue %= mod
					if newValue < 0 {
						newValue += mod
					}
				}
			}
			// Write new value to data (LSB first)
			for j := range op.bits {
				currentBitOffset := bitOffset + int64(j)
				currentByteIndex := int(currentBitOffset) / 8
				currentBitIndex := uint(currentBitOffset) % 8
				bitValue := (newValue >> uint(j)) & 1
				if bitValue == 1 {
					data[currentByteIndex] |= (1 << currentBitIndex)
				} else {
					data[currentByteIndex] &^= (1 << currentBitIndex)
				}
			}
			*results = append(*results, newValue)
		}
	}
	return nil
}

func (s *BotreonStore) saveBitFieldData(txn *badger.Txn, key string, data []byte, remainingTTL time.Duration) error {
	// Save the updated data (preserve TTL if there was one)
	if len(data) > 0 {
		strKey := s.stringKey(key)
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		if remainingTTL > 0 {
			if err := txn.Delete([]byte(strKey)); err != nil {
				return err
			}
			e := badger.NewEntry([]byte(strKey), data).WithTTL(remainingTTL)
			if err := txn.SetEntry(e); err != nil {
				return err
			}
		} else {
			if err := txn.Set([]byte(strKey), data); err != nil {
				return err
			}
		}
	}

	return nil
}
