package store

import (
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/lbp0200/BoltDB/internal/helper"

	"github.com/dgraph-io/badger/v4"
)

// HashExpireCondition 是 HEXPIRE 家族的 NX/XX/GT/LT 条件。
type HashExpireCondition int

// HEXPIRE 条件常量。
const (
	HashExpireCondNone HashExpireCondition = iota
	HashExpireCondNX
	HashExpireCondXX
	HashExpireCondGT
	HashExpireCondLT
)

// HSetExOptions 是 HSETEX 的过期选项（归一化为绝对秒）。
type HSetExOptions struct {
	// ExpirySet 为 true 时 WhenUnixSec 生效（EX/PX/EXAT/PXAT 归一化结果）。
	ExpirySet   bool
	WhenUnixSec int64
	// KeepTTL: 覆盖已有 TTL 的字段时保留原 TTL（新字段无 TTL）。
	KeepTTL bool
}

// HGetExOptions 是 HGETEX 的过期选项。
type HGetExOptions struct {
	// ExpirySet 为 true 时对命中的字段设置 WhenUnixSec。
	ExpirySet   bool
	WhenUnixSec int64
	// Persist 为 true 时清除字段 TTL（优先于 ExpirySet）。
	Persist bool
}

// String 返回条件的命令拼写。
func (c HashExpireCondition) String() string {
	switch c {
	case HashExpireCondNX:
		return "NX"
	case HashExpireCondXX:
		return "XX"
	case HashExpireCondGT:
		return "GT"
	case HashExpireCondLT:
		return "LT"
	default:
		return ""
	}
}

// hExpireConditionMet 评估 NX/XX/GT/LT（current==0 视为无限 TTL：
// GT 失败、LT 成功——Redis 8.2.1 实测）。
func hExpireConditionMet(cond HashExpireCondition, current, when uint64) bool {
	switch cond {
	case HashExpireCondNX:
		return current == 0
	case HashExpireCondXX:
		return current != 0
	case HashExpireCondGT:
		return current != 0 && when > current
	case HashExpireCondLT:
		return current == 0 || when < current
	default:
		return true
	}
}

// msToSecCeil 毫秒转秒（向上取整——字段 TTL 为秒级粒度）。
func msToSecCeil(ms int64) int64 {
	return (ms + 999) / 1000
}

// HIncrOverflowGuard 报告 HINCRBY 是否会溢出（供实现与测试共用）。
func HIncrOverflowGuard(current, increment int64) bool {
	return (increment > 0 && current > math.MaxInt64-increment) ||
		(increment < 0 && current < math.MinInt64-increment)
}

// hExpireFieldsInTxn 对每个字段求值并应用过期设置。返回每字段回复：
// -2 字段不存在；0 条件不满足；1 TTL 已设置；2 字段已删除（when 已过去）。
// 维护计数（字段删除减计，归零删键——与 HDel 一致）。
func (s *BotreonStore) hExpireFieldsInTxn(
	txn *badger.Txn,
	key string,
	whenUnixSec int64,
	cond HashExpireCondition,
	fields []string,
) ([]int64, error) {
	replies := make([]int64, len(fields))
	nowSec := time.Now().Unix()
	deleteMode := whenUnixSec <= nowSec

	currentCount, err := s.hashReadCountInTxn(txn, key)
	if err != nil {
		return nil, err
	}
	deletedTotal := uint64(0)

	for i, field := range fields {
		hkey := s.hashKey(key, field)
		item, err := txn.Get(hkey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			replies[i] = -2
			continue
		}
		if err != nil {
			return nil, err
		}

		if deleteMode {
			// when 已过去（含 HEXPIRE 0 / HEXPIREAT 过去时间戳）：删除字段
			if err := txn.Delete(hkey); err != nil {
				return nil, err
			}
			replies[i] = 2
			deletedTotal++
			if currentCount > 0 {
				currentCount--
			}
			continue
		}

		current := item.ExpiresAt()
		when := uint64(whenUnixSec)
		if !hExpireConditionMet(cond, current, when) {
			replies[i] = 0
			continue
		}
		if err := s.setHashFieldExpiresAtInTxn(txn, hkey, when); err != nil {
			return nil, err
		}
		replies[i] = 1
	}

	if deletedTotal > 0 {
		countKey := s.hashCountKey(key)
		if currentCount == 0 {
			if err := txn.Delete(countKey); err != nil {
				return nil, err
			}
			if err := txn.Delete(TypeOfKeyGet(key)); err != nil {
				return nil, err
			}
		} else if err := setEntryPreserveTTL(txn, countKey, helper.Uint64ToBytes(currentCount)); err != nil {
			return nil, err
		}
	}
	return replies, nil
}

// hExpirePropagateValue 构造 HEXPIRE 家族的传播日志值（eager）：
// when 未过去 → HEXPIREAT（副本按同一绝对时间与条件重放）；
// when 已过去（删除路径）→ HDEL（副本直接删）。
func hExpirePropagateValue(key string, whenUnixSec int64, cond HashExpireCondition, fields []string) []byte {
	if whenUnixSec <= time.Now().Unix() {
		args := make([][]byte, 0, 2+len(fields))
		args = append(args, []byte("HDEL"), []byte(key))
		for _, f := range fields {
			args = append(args, []byte(f))
		}
		return encodePropagateCommand(args...)
	}
	args := make([][]byte, 0, 5+len(fields))
	args = append(args, []byte("HEXPIREAT"), []byte(key), []byte(strconv.FormatInt(whenUnixSec, 10)))
	if cond != HashExpireCondNone {
		args = append(args, []byte(cond.String()))
	}
	args = append(args, []byte("FIELDS"), []byte(strconv.Itoa(len(fields))))
	for _, f := range fields {
		args = append(args, []byte(f))
	}
	return encodePropagateCommand(args...)
}

// hFieldsPropagateValue 构造 "CMD key FIELDS n f..." 形态的传播值。
func hFieldsPropagateValue(cmd, key string, fields []string) []byte {
	args := make([][]byte, 0, 4+len(fields))
	args = append(args, []byte(cmd), []byte(key), []byte("FIELDS"), []byte(strconv.Itoa(len(fields))))
	for _, f := range fields {
		args = append(args, []byte(f))
	}
	return encodePropagateCommand(args...)
}

// HExpireAt 是 HEXPIRE/HEXPIREAT/HPEXPIRE/HPEXPIREAT 的统一核心（绝对秒）。
func (s *BotreonStore) HExpireAt(
	key string,
	whenUnixSec int64,
	cond HashExpireCondition,
	fields []string,
) ([]int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	replies := []int64(nil)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}
		var err error
		replies, err = s.hExpireFieldsInTxn(txn, key, whenUnixSec, cond, fields)
		return err
	}, 30, hExpirePropagateValue(key, whenUnixSec, cond, fields))
	return replies, err
}

// HExpire 实现 HEXPIRE（相对秒）。
func (s *BotreonStore) HExpire(key string, seconds int64, cond HashExpireCondition, fields []string) ([]int64, error) {
	if seconds < 0 {
		return nil, errors.New("ERR invalid expire time, must be >= 0")
	}
	return s.HExpireAt(key, time.Now().Unix()+seconds, cond, fields)
}

// HPExpire 实现 HPEXPIRE（相对毫秒，向上取整到秒——字段 TTL 为秒级粒度）。
func (s *BotreonStore) HPExpire(key string, milliseconds int64, cond HashExpireCondition, fields []string) ([]int64, error) {
	if milliseconds < 0 {
		return nil, errors.New("ERR invalid expire time, must be >= 0")
	}
	return s.HExpire(key, msToSecCeil(milliseconds), cond, fields)
}

// HFieldExpiresAt 返回每字段的绝对过期秒：-2 字段不存在（或键不存在），
// -1 无 TTL，>0 绝对 Unix 秒。供 HTTL/HPTTL/HEXPIRETIME/HPEXPIRETIME 共用。
func (s *BotreonStore) HFieldExpiresAt(key string, fields []string) ([]int64, error) {
	result := make([]int64, len(fields))
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeHash)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			for i := range result {
				result[i] = -2
			}
			return nil
		}
		nowSec := time.Now().Unix()
		for i, field := range fields {
			item, err := txn.Get(s.hashKey(key, field))
			if errors.Is(err, badger.ErrKeyNotFound) {
				result[i] = -2
				continue
			}
			if err != nil {
				return err
			}
			expiresAt := int64(item.ExpiresAt())
			switch {
			case expiresAt == 0:
				result[i] = -1
			case expiresAt <= nowSec:
				result[i] = -2 // 已过期（badger 尚未物理回收的边界）
			default:
				result[i] = expiresAt
			}
		}
		return nil
	})
	return result, err
}

// HPersist 实现 HPERSIST：每字段 1=已移除 TTL，-1=本无 TTL，-2=字段不存在。
func (s *BotreonStore) HPersist(key string, fields []string) ([]int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	replies := []int64(nil)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}
		replies = make([]int64, len(fields))
		for i, field := range fields {
			hkey := s.hashKey(key, field)
			item, err := txn.Get(hkey)
			if errors.Is(err, badger.ErrKeyNotFound) {
				replies[i] = -2
				continue
			}
			if err != nil {
				return err
			}
			if item.ExpiresAt() == 0 {
				replies[i] = -1
				continue
			}
			if err := s.setHashFieldExpiresAtInTxn(txn, hkey, 0); err != nil {
				return err
			}
			replies[i] = 1
		}
		return nil
	}, 30, hFieldsPropagateValue("HPERSIST", key, fields))
	return replies, err
}

// HGetDel 实现 HGETDEL：返回字段值（缺失为 nil）并删除字段。
// 最后一个字段删除后整键删除（与 HDel 一致）。
func (s *BotreonStore) HGetDel(key string, fields []string) ([][]byte, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	hdelArgs := make([][]byte, 0, 2+len(fields))
	hdelArgs = append(hdelArgs, []byte("HDEL"), []byte(key))
	for _, f := range fields {
		hdelArgs = append(hdelArgs, []byte(f))
	}

	values := [][]byte(nil)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}
		currentCount, err := s.hashReadCountInTxn(txn, key)
		if err != nil {
			return err
		}
		values = make([][]byte, len(fields))
		deletedTotal := 0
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
			if err := txn.Delete(hkey); err != nil {
				return err
			}
			deletedTotal++
			if currentCount > 0 {
				currentCount--
			}
		}
		if deletedTotal == 0 {
			return nil
		}
		countKey := s.hashCountKey(key)
		if currentCount == 0 {
			if err := txn.Delete(countKey); err != nil {
				return err
			}
			return txn.Delete(TypeOfKeyGet(key))
		}
		return setEntryPreserveTTL(txn, countKey, helper.Uint64ToBytes(currentCount))
	}, 30, encodePropagateCommand(hdelArgs...))
	return values, err
}

// HSetEx 实现 HSETEX：批量写字段并设置过期（Redis 8 语法）。恒返回 1（8.2.1 实测）。
func (s *BotreonStore) HSetEx(key string, opts HSetExOptions, pairs []HashPair) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	propagateArgs := make([][]byte, 0, 6+2*len(pairs))
	propagateArgs = append(propagateArgs, []byte("HSETEX"), []byte(key))
	switch {
	case opts.ExpirySet:
		propagateArgs = append(propagateArgs, []byte("EXAT"), []byte(strconv.FormatInt(opts.WhenUnixSec, 10)))
	case opts.KeepTTL:
		propagateArgs = append(propagateArgs, []byte("KEEPTTL"))
	}
	propagateArgs = append(propagateArgs, []byte("FIELDS"), []byte(strconv.Itoa(len(pairs))))
	for _, p := range pairs {
		propagateArgs = append(propagateArgs, []byte(p.Field), []byte(p.Value))
	}

	err := s.retryUpdate(func(txn *badger.Txn) error {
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
			var oldExpiresAt uint64
			item, err := txn.Get(hkey)
			if errors.Is(err, badger.ErrKeyNotFound) {
				exists = false
			} else if err != nil {
				return err
			} else {
				oldExpiresAt = item.ExpiresAt()
			}

			// 新 TTL：显式选项优先；KEEPTTL 保留旧 TTL；否则清除（覆盖即清除）
			var newExpiresAt uint64
			switch {
			case opts.ExpirySet:
				newExpiresAt = uint64(opts.WhenUnixSec)
			case opts.KeepTTL:
				newExpiresAt = oldExpiresAt
			}
			if err := s.setHashFieldEntry(txn, hkey, []byte(p.Value), newExpiresAt); err != nil {
				return err
			}
			if !exists {
				currentCount++
			}
		}
		return setEntryPreserveTTL(txn, s.hashCountKey(key), helper.Uint64ToBytes(currentCount))
	}, 30, encodePropagateCommand(propagateArgs...))
	if err != nil {
		return 0, err
	}
	return 1, nil
}

// HGetEx 实现 HGETEX：读取字段值（缺失为 nil）并可选设置/清除字段 TTL。
func (s *BotreonStore) HGetEx(key string, opts HGetExOptions, fields []string) ([][]byte, error) {
	if !opts.ExpirySet && !opts.Persist {
		// 纯读：无传播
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
				item, err := txn.Get(s.hashKey(key, field))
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

	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var propagateValue []byte
	if opts.Persist {
		propagateValue = hFieldsPropagateValue("HPERSIST", key, fields)
	} else {
		args := make([][]byte, 0, 5+len(fields))
		args = append(args, []byte("HEXPIREAT"), []byte(key), []byte(strconv.FormatInt(opts.WhenUnixSec, 10)),
			[]byte("FIELDS"), []byte(strconv.Itoa(len(fields))))
		for _, f := range fields {
			args = append(args, []byte(f))
		}
		propagateValue = encodePropagateCommand(args...)
	}

	values := [][]byte(nil)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		if err := s.hashWriteCheckInTxn(txn, key); err != nil {
			return err
		}
		values = make([][]byte, len(fields))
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

			switch {
			case opts.Persist:
				if item.ExpiresAt() != 0 {
					if err := s.setHashFieldExpiresAtInTxn(txn, hkey, 0); err != nil {
						return err
					}
				}
			case opts.ExpirySet:
				if err := s.setHashFieldExpiresAtInTxn(txn, hkey, uint64(opts.WhenUnixSec)); err != nil {
					return err
				}
			}
		}
		return nil
	}, 30, propagateValue)
	return values, err
}
