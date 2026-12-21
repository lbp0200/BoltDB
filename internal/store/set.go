package store

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/lbp0200/BoltDB/internal/helper"
)

// randomFloat64 生成 [0, 1) 范围的随机浮点数
func randomFloat64() float64 {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	// 将字节转换为 [0, 1) 范围的浮点数
	return float64(binary.BigEndian.Uint64(b)) / (1 << 64)
}

func (s *BotreonStore) retryUpdate(fn func(*badger.Txn) error, maxRetries int, logValue ...[]byte) error {
	// snapshotMu 读锁由 server processRequest 持有，跨越 commit → PropagateCommand
	// （Issue #3）。这里不再 RLock：嵌套 RLock 在 FULLRESYNC 写者排队时会死锁。
	// 见 docs/failures/snapshot-inconsistency.md §4。

	// 主动背压：在进入 retry 循环前检查 L0 状态
	bpCfg := s.bpConfig.Load()
	if bpCfg.Enabled {
		delay, reject := s.preWriteCheck()
		if reject {
			s.retryMu.Lock()
			s.retryMetrics.l0Rejected++
			s.retryMu.Unlock()
			return fmt.Errorf("write rejected: L0 score %.1f exceeds hard threshold %.0f",
				s.l0ScoreCached(), bpCfg.L0HardThreshold)
		}
		if delay > 0 {
			s.retryMu.Lock()
			s.retryMetrics.l0Delayed++
			s.retryMu.Unlock()
			time.Sleep(delay)
		}
	}

	// 限流：防止 retry goroutine 雪崩
	slot := s.backpressure.Load()
	slot.Acquire()
	defer slot.Release()

	s.retryMu.Lock()
	s.retryMetrics.activeRetries++
	s.retryMu.Unlock()

	var err error
	for i := range maxRetries {
		attemptStart := time.Now()
		err = s.commitTS(fn, logValue...)
		s.recordUpdateLatency(time.Since(attemptStart))
		if err == nil {
			s.retryMu.Lock()
			s.retryMetrics.activeRetries--
			s.retryMu.Unlock()
			return nil
		}
		if errors.Is(err, badger.ErrConflict) {
			s.retryMu.Lock()
			s.retryMetrics.conflicts++
			s.retryMu.Unlock()
			baseBackoff := min(time.Duration(1<<uint(i))*time.Millisecond, 50*time.Millisecond)
			jitter := time.Duration(randomFloat64() * float64(baseBackoff) * 0.5)
			backoff := baseBackoff + jitter
			time.Sleep(backoff)
			continue
		}
		if errors.Is(err, badger.ErrBlockedWrites) {
			s.retryMu.Lock()
			s.retryMetrics.writesBlocked++
			s.retryMu.Unlock()
			baseBackoff := min(time.Duration(1<<uint(i))*time.Millisecond, 2*time.Second)
			jitter := time.Duration(randomFloat64() * float64(baseBackoff) * 0.2)
			backoff := baseBackoff + jitter
			time.Sleep(backoff)
			continue
		}
		s.retryMu.Lock()
		s.retryMetrics.activeRetries--
		s.retryMu.Unlock()
		return err
	}
	s.retryMu.Lock()
	s.retryMetrics.activeRetries--
	s.retryMu.Unlock()
	return fmt.Errorf("max retries exhausted (%d): %w", maxRetries, err)
}

// retryUpdateLazy 与 retryUpdate 相同，但 logValue 延迟求值（见 commitTSLazy——
// XADD 的 stream id 固化用——修复 log 帧写 `*` 导致从侧 id 漂移 2026-09-06）。
func (s *BotreonStore) retryUpdateLazy(fn func(*badger.Txn) error, maxRetries int, logValue func() []byte) error {
	bpCfg := s.bpConfig.Load()
	if bpCfg.Enabled {
		delay, reject := s.preWriteCheck()
		if reject {
			s.retryMu.Lock()
			s.retryMetrics.l0Rejected++
			s.retryMu.Unlock()
			return fmt.Errorf("write rejected: L0 score %.1f exceeds hard threshold %.0f",
				s.l0ScoreCached(), bpCfg.L0HardThreshold)
		}
		if delay > 0 {
			s.retryMu.Lock()
			s.retryMetrics.l0Delayed++
			s.retryMu.Unlock()
			time.Sleep(delay)
		}
	}
	slot := s.backpressure.Load()
	slot.Acquire()
	defer slot.Release()
	s.retryMu.Lock()
	s.retryMetrics.activeRetries++
	s.retryMu.Unlock()
	var err error
	for i := range maxRetries {
		attemptStart := time.Now()
		err = s.commitTSLazy(fn, logValue)
		s.recordUpdateLatency(time.Since(attemptStart))
		if err == nil {
			s.retryMu.Lock()
			s.retryMetrics.activeRetries--
			s.retryMu.Unlock()
			return nil
		}
		if errors.Is(err, badger.ErrConflict) {
			s.retryMu.Lock()
			s.retryMetrics.conflicts++
			s.retryMu.Unlock()
			baseBackoff := min(time.Duration(1<<uint(i))*time.Millisecond, 50*time.Millisecond)
			jitter := time.Duration(randomFloat64() * float64(baseBackoff) * 0.5)
			backoff := baseBackoff + jitter
			time.Sleep(backoff)
			continue
		}
		if errors.Is(err, badger.ErrBlockedWrites) {
			s.retryMu.Lock()
			s.retryMetrics.writesBlocked++
			s.retryMu.Unlock()
			baseBackoff := min(time.Duration(1<<uint(i))*time.Millisecond, 2*time.Second)
			jitter := time.Duration(randomFloat64() * float64(baseBackoff) * 0.2)
			backoff := baseBackoff + jitter
			time.Sleep(backoff)
			continue
		}
		s.retryMu.Lock()
		s.retryMetrics.activeRetries--
		s.retryMu.Unlock()
		return err
	}
	s.retryMu.Lock()
	s.retryMetrics.activeRetries--
	s.retryMu.Unlock()
	return fmt.Errorf("max retries exhausted (%d): %w", maxRetries, err)
}

// recordUpdateLatency 记录单次 db.Update 尝试的慢写分桶（阶段 0 观测——零开销设计：
// 快速路径（≤10ms）仅一次时间差比较即返回，无锁；仅慢写（>10ms）在 retryMu 下自增，
// 避免给写路径（C5：对任何额外扰动极度敏感——1c-complete-fix-design.md §2）增加常规锁开销）。
func (s *BotreonStore) recordUpdateLatency(d time.Duration) {
	if d <= 10*time.Millisecond {
		return
	}
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	if d > 100*time.Millisecond {
		s.retryMetrics.slowWrite100ms++
	} else if d > 50*time.Millisecond {
		s.retryMetrics.slowWrite50ms++
	} else {
		s.retryMetrics.slowWrite10ms++
	}
}

// setNamespace 是 set 的长度定界键空间根前缀（SET-01）：
//
//	SET|<len(key)>|<key>|m|<member>   成员键
//	SET|<len(key)>|<key>|c            计数键（键级 TTL 唯一锚点 + 存活锚点）
//
// 长度定界保证不同 key 的物理键空间永不重叠（嵌套键 a / a:member 完全隔离），
// 键名与成员名均可含冒号等任意字节。不做旧格式（SET:<key>:member:<m>）历史迁移。
const setNamespace = "SET|"

// setRoot 返回 set 键空间的根前缀（以 "|" 结尾）。
func setRoot(key string) string {
	return setNamespace + strconv.Itoa(len(key)) + "|" + key + "|"
}

// setDataPrefixBytes 返回该 key 全部 set 数据（成员+计数）的物理前缀，
// 用于 DEL/RENAME/cleanup 的前缀删除——长度定界后不再误伤嵌套兄弟键。
func setDataPrefixBytes(key string) []byte {
	return []byte(setRoot(key))
}

// setMemberPrefix 返回成员键前缀（SET|<len>|<key>|m|）。
func setMemberPrefix(key string) []byte {
	return []byte(setRoot(key) + "m|")
}

// setCountKeyBytes 返回计数键（SET|<len>|<key>|c）。
func setCountKeyBytes(key string) []byte {
	return []byte(setRoot(key) + "c")
}

// SetRootOf 导出 set 数据根前缀（供 replication/RDB 使用）。
func SetRootOf(key string) []byte { return setDataPrefixBytes(key) }

// SetCountKeyOf 导出计数键（键级 TTL 唯一挂点，存活判定的 value key）。
func SetCountKeyOf(key string) []byte { return setCountKeyBytes(key) }

// SetMemberPrefixOf 导出成员键前缀（供 replication/RDB 读取成员使用）。
func SetMemberPrefixOf(key string) []byte { return setMemberPrefix(key) }

// setMemberKey 生成成员物理键：SET|<len(key)>|<key>|m|<member>。
func (s *BotreonStore) setMemberKey(key, member string) []byte {
	return []byte(setRoot(key) + "m|" + member)
}

// parseSetStorageKey 从 SET|<len>|<key>|<rest> 还原逻辑键；格式不符返回 false。
func parseSetStorageKey(k string) (string, bool) {
	rest, ok := strings.CutPrefix(k, setNamespace)
	if !ok {
		return "", false
	}
	bar := strings.IndexByte(rest, '|')
	if bar <= 0 {
		return "", false
	}
	length, err := strconv.Atoi(rest[:bar])
	if err != nil || length < 0 {
		return "", false
	}
	rest = rest[bar+1:]
	if len(rest) <= length || rest[length] != '|' {
		return "", false
	}
	return rest[:length], true
}

// setWriteCheckInTxn 是 set 写路径的统一前置检查（SET-02/03/13）：
//  1. 活的非 set → ErrWrongType；
//  2. 死键/孤儿残留 → 清扫任意陈旧类型容器数据 + 本类型残留 + TYPE_，返回 alive=false；
//  3. 活 set → alive=true。
func (s *BotreonStore) setWriteCheckInTxn(txn *badger.Txn, key string) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return false, err
	}
	if alive {
		if keyType != KeyTypeSet {
			return false, ErrWrongType
		}
		return true, nil
	}
	if keyType != "" {
		if err := purgeContainerDataInTxn(txn, s, key, keyType); err != nil {
			return false, err
		}
		if keyType == KeyTypeSortedSet {
			s.markZSetDirty(key)
		}
		if err := txn.Delete(TypeOfKeyGet(key)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
			return false, err
		}
	}
	// 清理 TYPE_ 已缺失的本类型孤儿残留（成员键 / count 键）。
	if err := deleteByPrefix(txn, setDataPrefixBytes(key)); err != nil {
		return false, err
	}
	return false, nil
}

// setReadCheckInTxn 读路径检查（SET-02/03）：活的非 set → ErrWrongType；
// 缺失/过期（含死残留）→ (false, nil)。读事务内不写。
func (s *BotreonStore) setReadCheckInTxn(txn *badger.Txn, key string) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return false, err
	}
	if !alive {
		return false, nil
	}
	if keyType != KeyTypeSet {
		return false, ErrWrongType
	}
	return true, nil
}

// setLiveMembersInTxn 读取活 set 的全部成员（判活 + 类型检查；缺失/过期 → 空）。
func (s *BotreonStore) setLiveMembersInTxn(txn *badger.Txn, key string) ([]string, error) {
	alive, err := s.setReadCheckInTxn(txn, key)
	if err != nil || !alive {
		return nil, err
	}
	return s.getAllMembers(txn, key)
}

// setReadCountInTxn 读取 count 键（缺失 → 0）。
func (s *BotreonStore) setReadCountInTxn(txn *badger.Txn, key string) (uint64, error) {
	item, err := txn.Get(setCountKeyBytes(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	val, err := item.ValueCopy(nil)
	if err != nil {
		return 0, err
	}
	return helper.BytesToUint64(val), nil
}

// deleteSetKeyInTxn 删除 set 键的全部数据（成员 + count）与 TYPE_
// （弹空删键 SET-04 / STORE 覆盖 SET-07）。
func deleteSetKeyInTxn(txn *badger.Txn, key string) error {
	if err := deleteByPrefix(txn, setDataPrefixBytes(key)); err != nil {
		return err
	}
	if err := txn.Delete(TypeOfKeyGet(key)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}
	return nil
}

// SAdd 实现 Redis SADD 命令
func (s *BotreonStore) SAdd(key string, members ...string) (int, error) {
	if err := s.checkErrorInjector("SAdd"); err != nil {
		return 0, err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	added := 0
	err := s.retryUpdate(func(txn *badger.Txn) error {
		added = 0 // reset each attempt; stale value must not survive conflict retry
		alive, err := s.setWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		count, err := s.setReadCountInTxn(txn, key)
		if err != nil {
			return err
		}
		for _, member := range members {
			memberKey := s.setMemberKey(key, member)
			_, err := txn.Get(memberKey)
			if errors.Is(err, badger.ErrKeyNotFound) {
				if err := txn.Set(memberKey, []byte{}); err != nil {
					return err
				}
				count++
				added++
				continue
			}
			if err != nil {
				return err
			}
		}
		if added == 0 {
			return nil
		}
		countKey := setCountKeyBytes(key)
		if alive {
			// 既有键：保留键级 TTL（挂 count 键，SET-04/09 同族）。
			return setEntryPreserveTTL(txn, countKey, helper.Uint64ToBytes(count))
		}
		if err := txn.Set(countKey, helper.Uint64ToBytes(count)); err != nil {
			return err
		}
		return txn.Set(TypeOfKeyGet(key), []byte(KeyTypeSet))
	}, 30, encodePropagateStringArgs([]byte("SADD"), append([]string{key}, members...)))
	return added, err
}

// SRem 实现 Redis SREM 命令
func (s *BotreonStore) SRem(key string, members ...string) (int, error) {
	if err := s.checkErrorInjector("SRem"); err != nil {
		return 0, err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	removed := 0
	err := s.retryUpdate(func(txn *badger.Txn) error {
		removed = 0 // reset each attempt; stale value must not survive conflict retry
		alive, err := s.setWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !alive {
			return nil
		}
		count, err := s.setReadCountInTxn(txn, key)
		if err != nil {
			return err
		}
		for _, member := range members {
			memberKey := s.setMemberKey(key, member)
			_, err := txn.Get(memberKey)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if err := txn.Delete(memberKey); err != nil {
				return err
			}
			if count > 0 {
				count--
			}
			removed++
		}
		if removed == 0 {
			return nil
		}
		if count == 0 {
			// 弹空删键（SET-04）：Redis 中空集合不存在。
			return deleteSetKeyInTxn(txn, key)
		}
		return setEntryPreserveTTL(txn, setCountKeyBytes(key), helper.Uint64ToBytes(count))
	}, 30, encodePropagateStringArgs([]byte("SREM"), append([]string{key}, members...)))
	return removed, err
}

// SCard 实现 Redis SCARD 命令
func (s *BotreonStore) SCard(key string) (uint64, error) {
	var count uint64
	err := s.db.View(func(txn *badger.Txn) error {
		alive, err := s.setReadCheckInTxn(txn, key)
		if err != nil || !alive {
			return err
		}
		count, err = s.setReadCountInTxn(txn, key)
		return err
	})
	return count, err
}

// SIsMember 实现 Redis SISMEMBER 命令
func (s *BotreonStore) SIsMember(key string, member string) (bool, error) {
	exists := false
	err := s.db.View(func(txn *badger.Txn) error {
		alive, err := s.setReadCheckInTxn(txn, key)
		if err != nil || !alive {
			return err
		}
		_, err = txn.Get(s.setMemberKey(key, member))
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

// getAllMembers 获取集合中的所有成员（前缀 SET|<len>|<key>|m|）。
func (s *BotreonStore) getAllMembers(txn *badger.Txn, key string) ([]string, error) {
	members := []string{}
	prefix := setMemberPrefix(key)
	iter := txn.NewIterator(badger.DefaultIteratorOptions)
	defer iter.Close()

	for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
		k := iter.Item().Key()
		members = append(members, string(k[len(prefix):]))
	}
	return members, nil
}

// SMembers 实现 Redis SMEMBERS 命令
func (s *BotreonStore) SMembers(key string) ([]string, error) {
	members := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		alive, err := s.setReadCheckInTxn(txn, key)
		if err != nil || !alive {
			return err
		}
		members, err = s.getAllMembers(txn, key)
		return err
	})
	return members, err
}

// SPop 实现 Redis SPOP 命令，随机弹出并删除一个成员。
// 返回 (member, found, err)：found=false 表示键不存在/空；空串成员是合法成员
// （found=true 且 member==""），调用方必须按 found 判空（SET-06 三态 API）。
// 双向搜索：目标索引在后半部时从末尾反向扫描，平均迭代步数 N/2 → N/4。
func (s *BotreonStore) SPop(key string) (string, bool, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var member string
	found := false
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		member = "" // reset each attempt; stale value must not survive conflict retry
		found = false
		alive, err := s.setWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !alive {
			return nil
		}
		count, err := s.setReadCountInTxn(txn, key)
		if err != nil {
			return err
		}
		if count == 0 {
			return deleteSetKeyInTxn(txn, key)
		}

		// #nosec G115 - count is bounded by practical set size limits
		targetIndex := randomIntn(int(count))
		prefix := setMemberPrefix(key)

		popMember := func(k []byte) error {
			member = string(k[len(prefix):])
			found = true
			if err := txn.Delete(k); err != nil {
				return err
			}
			count--
			if count == 0 {
				return deleteSetKeyInTxn(txn, key)
			}
			return setEntryPreserveTTL(txn, setCountKeyBytes(key), helper.Uint64ToBytes(count))
		}

		if uint64(targetIndex) < count/2 {
			iter := txn.NewIterator(badger.DefaultIteratorOptions)
			defer iter.Close()
			currentIndex := 0
			for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
				if currentIndex == targetIndex {
					return popMember(iter.Item().KeyCopy(nil))
				}
				currentIndex++
			}
		} else {
			reverseOpts := badger.DefaultIteratorOptions
			reverseOpts.Reverse = true
			iter := txn.NewIterator(reverseOpts)
			defer iter.Close()
			targetFromEnd := int(count) - 1 - targetIndex
			endKey := make([]byte, len(prefix)+1)
			copy(endKey, prefix)
			endKey[len(prefix)] = 0xFF
			currentFromEnd := 0
			for iter.Seek(endKey); iter.ValidForPrefix(prefix); iter.Next() {
				if currentFromEnd == targetFromEnd {
					return popMember(iter.Item().KeyCopy(nil))
				}
				currentFromEnd++
			}
		}

		// 计数与实际成员不一致（孤儿残留）：按空集合清理。
		return deleteSetKeyInTxn(txn, key)
	}, 30, func() []byte {
		// D4 确定性规范化：传播实际弹出的成员（SREM），而非 raw SPOP——
		// raw SPOP 在从侧独立随机 pop 会弹出不同成员导致主从发散
		// （TestRegressionLiveSPOPNoDoubleProp——Redis/KVrocks 同理：
		// 复制的是 effect 不是 intent）。空 pop 记 NOOP 墓碑（占住本 ts——
		// feed 连续性要求每个已分配 ts 恰一日志键）。
		if !found {
			return noopLogValue()
		}
		return encodePropagateCommand([]byte("SREM"), []byte(key), []byte(member))
	})
	return member, found, err
}

// SPopN 实现 Redis SPOP 命令（带count参数），随机弹出并删除多个成员
func (s *BotreonStore) SPopN(key string, count int) ([]string, error) {
	if err := s.checkErrorInjector("SPopN"); err != nil {
		return nil, err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	members := []string{}
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		members = nil // reset each attempt; stale slice must not survive conflict retry
		alive, err := s.setWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !alive || count <= 0 {
			return nil
		}
		allMembers, err := s.getAllMembers(txn, key)
		if err != nil {
			return err
		}
		if len(allMembers) == 0 {
			return deleteSetKeyInTxn(txn, key)
		}
		popCount := min(count, len(allMembers))
		randomShuffle(len(allMembers), func(i, j int) {
			allMembers[i], allMembers[j] = allMembers[j], allMembers[i]
		})
		for i := range popCount {
			member := allMembers[i]
			if err := txn.Delete(s.setMemberKey(key, member)); err != nil {
				return err
			}
			members = append(members, member)
		}
		countVal, err := s.setReadCountInTxn(txn, key)
		if err != nil {
			return err
		}
		if countVal >= uint64(popCount) {
			countVal -= uint64(popCount)
		} else {
			countVal = 0
		}
		if countVal == 0 {
			// 弹空删键（SET-04）
			return deleteSetKeyInTxn(txn, key)
		}
		return setEntryPreserveTTL(txn, setCountKeyBytes(key), helper.Uint64ToBytes(countVal))
	}, 30, func() []byte {
		// D4 确定性规范化：同 SPop（SREM of actual members——EXEC 内 SPOP
		// 经此同一 store 路径规范化——TestRegressionMultiExecSPOPCanonical）。
		if len(members) == 0 {
			return noopLogValue()
		}
		args := make([][]byte, 0, 2+len(members))
		args = append(args, []byte("SREM"), []byte(key))
		for _, m := range members {
			args = append(args, []byte(m))
		}
		return encodePropagateCommand(args...)
	})
	return members, err
}

// SRandMember 实现 Redis SRANDMEMBER 命令，随机获取一个成员（不删除）。
// 返回 (member, found, err)：空串成员合法（found=true, member==""）。
func (s *BotreonStore) SRandMember(key string) (string, bool, error) {
	var member string
	found := false
	err := s.db.View(func(txn *badger.Txn) error {
		alive, err := s.setReadCheckInTxn(txn, key)
		if err != nil || !alive {
			return err
		}
		// Single random: reservoir of size 1, O(1) memory
		prefix := setMemberPrefix(key)
		iter := txn.NewIterator(badger.DefaultIteratorOptions)
		defer iter.Close()

		i := 0
		for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
			k := iter.Item().Key()
			m := string(k[len(prefix):])
			if !found {
				member = m
				found = true
			} else {
				j := randomIntn(i + 1)
				if j == 0 {
					member = m
				}
			}
			i++
		}
		return nil
	})
	return member, found, err
}

// maxSRandMemberNegative 限制 SRANDMEMBER 负 count（可重复抽样）的绝对值上限，
// 防止巨大负数（如 -9e18）构造超大响应耗尽内存（SET-10，已声明偏差：
// Redis 无显式上限，但会受 output-buffer-limit 断开连接/耗尽内存）。
const maxSRandMemberNegative = 1_000_000

// errSetRandMemberRange 表示 SRANDMEMBER 负 count 超出实现上限。
var errSetRandMemberRange = errors.New("value is out of range")

// SRandMemberN 实现 Redis SRANDMEMBER 命令（带count参数），随机获取多个成员（不删除）。
//   - count > 0：不重复抽样 min(count, 基数) 个成员（SET-10：Redis 语义）；
//   - count < 0：返回 |count| 个可重复成员（绝对值上限 maxSRandMemberNegative）；
//   - count == 0：空数组。
func (s *BotreonStore) SRandMemberN(key string, count int64) ([]string, error) {
	if count < -maxSRandMemberNegative {
		return nil, errSetRandMemberRange
	}
	members := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		alive, err := s.setReadCheckInTxn(txn, key)
		if err != nil || !alive || count == 0 {
			return err
		}
		allMembers, err := s.getAllMembers(txn, key)
		if err != nil {
			return err
		}
		if len(allMembers) == 0 {
			return nil
		}
		if count < 0 {
			n := int(-count)
			for range n {
				index := randomIntn(len(allMembers))
				members = append(members, allMembers[index])
			}
			return nil
		}
		n := min(count, int64(len(allMembers)))
		// 不重复抽样：partial Fisher-Yates，取前 n 个。
		randomShuffle(len(allMembers), func(i, j int) {
			allMembers[i], allMembers[j] = allMembers[j], allMembers[i]
		})
		members = append(members, allMembers[:int(n)]...)
		return nil
	})
	return members, err
}

// SMove 实现 Redis SMOVE 命令，将成员从源集合移动到目标集合。
// 语义对齐 Redis（SET-03/04/05/13）：
//   - 源键不存在/过期 → 0（不检查目标类型）；
//   - 源活异类型 → ErrWrongType；目标活异类型 → ErrWrongType（即使成员不在源）；
//   - source == destination：成员在 → 1 不变；不在 → 0（不删除成员）；
//   - 源弹空即删键；目标保留自身 TTL，新建目标无 TTL。
func (s *BotreonStore) SMove(source, destination, member string) (bool, error) {
	if err := s.checkErrorInjector("SMove"); err != nil {
		return false, err
	}
	unlock := s.keyLockMgr.LockMulti([]string{source, destination})
	defer unlock()
	moved := false
	err := s.retryUpdate(func(txn *badger.Txn) error {
		moved = false // reset each attempt; stale value must not survive conflict retry
		sourceAlive, err := s.setWriteCheckInTxn(txn, source)
		if err != nil {
			return err
		}
		if !sourceAlive {
			return nil
		}
		if source == destination {
			_, err := txn.Get(s.setMemberKey(source, member))
			if err == nil {
				moved = true
				return nil
			}
			if errors.Is(err, badger.ErrKeyNotFound) {
				return nil
			}
			return err
		}
		// 目标类型检查（Redis 在成员查询前检查目标类型）。
		destAlive, err := s.setWriteCheckInTxn(txn, destination)
		if err != nil {
			return err
		}
		sourceMemberKey := s.setMemberKey(source, member)
		if _, err := txn.Get(sourceMemberKey); errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		} else if err != nil {
			return err
		}
		// 从源集合删除。
		if err := txn.Delete(sourceMemberKey); err != nil {
			return err
		}
		srcCount, err := s.setReadCountInTxn(txn, source)
		if err != nil {
			return err
		}
		if srcCount > 0 {
			srcCount--
		}
		if srcCount == 0 {
			if err := deleteSetKeyInTxn(txn, source); err != nil {
				return err
			}
		} else if err := setEntryPreserveTTL(txn, setCountKeyBytes(source), helper.Uint64ToBytes(srcCount)); err != nil {
			return err
		}
		// 目标集合：仅当不含该成员时添加（保留目标自身 TTL）。
		destMemberKey := s.setMemberKey(destination, member)
		if _, err := txn.Get(destMemberKey); errors.Is(err, badger.ErrKeyNotFound) {
			if err := txn.Set(destMemberKey, []byte{}); err != nil {
				return err
			}
			destCount, err := s.setReadCountInTxn(txn, destination)
			if err != nil {
				return err
			}
			destCount++
			if destAlive {
				if err := setEntryPreserveTTL(txn, setCountKeyBytes(destination), helper.Uint64ToBytes(destCount)); err != nil {
					return err
				}
			} else {
				if err := txn.Set(setCountKeyBytes(destination), helper.Uint64ToBytes(destCount)); err != nil {
					return err
				}
				if err := txn.Set(TypeOfKeyGet(destination), []byte(KeyTypeSet)); err != nil {
					return err
				}
			}
		} else if err != nil {
			return err
		}
		moved = true
		return nil
	}, 30, encodePropagateCommand(
		[]byte("SMOVE"),
		[]byte(source),
		[]byte(destination),
		[]byte(member),
	))
	return moved, err
}

// SInter 实现 Redis SINTER 命令，计算多个集合的交集（判活 + 类型检查，SET-02/03）。
func (s *BotreonStore) SInter(keys ...string) ([]string, error) {
	result := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		if len(keys) == 0 {
			return nil
		}
		// 先对所有源键判活/类型（Redis 对任一源异类型都报 WRONGTYPE）。
		membersPerKey := make([][]string, len(keys))
		for i, k := range keys {
			m, err := s.setLiveMembersInTxn(txn, k)
			if err != nil {
				return err
			}
			membersPerKey[i] = m
		}
		if len(membersPerKey[0]) == 0 {
			return nil
		}
		other := make([]map[string]struct{}, 0, len(keys)-1)
		for i := 1; i < len(keys); i++ {
			m := make(map[string]struct{}, len(membersPerKey[i]))
			for _, mem := range membersPerKey[i] {
				m[mem] = struct{}{}
			}
			other = append(other, m)
		}
		for _, member := range membersPerKey[0] {
			inAll := true
			for _, m := range other {
				if _, ok := m[member]; !ok {
					inAll = false
					break
				}
			}
			if inAll {
				result = append(result, member)
			}
		}
		return nil
	})
	return result, err
}

// SUnion 实现 Redis SUNION 命令，计算多个集合的并集（判活 + 类型检查，SET-02/03）。
func (s *BotreonStore) SUnion(keys ...string) ([]string, error) {
	result := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		seen := make(map[string]struct{})
		for _, key := range keys {
			members, err := s.setLiveMembersInTxn(txn, key)
			if err != nil {
				return err
			}
			for _, member := range members {
				if _, ok := seen[member]; !ok {
					seen[member] = struct{}{}
					result = append(result, member)
				}
			}
		}
		return nil
	})
	return result, err
}

// SDiff 实现 Redis SDIFF 命令，计算第一个集合与其他集合的差集（判活 + 类型检查，SET-02/03）。
func (s *BotreonStore) SDiff(keys ...string) ([]string, error) {
	result := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		if len(keys) == 0 {
			return nil
		}
		membersPerKey := make([][]string, len(keys))
		for i, k := range keys {
			m, err := s.setLiveMembersInTxn(txn, k)
			if err != nil {
				return err
			}
			membersPerKey[i] = m
		}
		other := make(map[string]struct{})
		for i := 1; i < len(keys); i++ {
			for _, mem := range membersPerKey[i] {
				other[mem] = struct{}{}
			}
		}
		for _, member := range membersPerKey[0] {
			if _, ok := other[member]; !ok {
				result = append(result, member)
			}
		}
		return nil
	})
	return result, err
}

// setStoreResultInTxn 将 STORE 类命令（SINTERSTORE/SUNIONSTORE/SDIFFSTORE）的
// 计算结果写入 destination（SET-07/08/09）：
//   - 覆盖任意类型 destination（活异类型容器数据清扫 + zset rank cache 失效）；
//   - 空结果删除 destination 键（EXISTS=0 / TYPE=none）；
//   - 结果非空时重写成员 + count + TYPE_，**清除旧 TTL**（Redis STORE 语义）。
func (s *BotreonStore) setStoreResultInTxn(txn *badger.Txn, destination string, result []string) (int, error) {
	_, keyType, err := s.keyIsAliveInTxn(txn, destination)
	if err != nil {
		return 0, err
	}
	if keyType != "" && keyType != KeyTypeSet {
		if err := purgeContainerDataInTxn(txn, s, destination, keyType); err != nil {
			return 0, err
		}
		if keyType == KeyTypeSortedSet {
			s.markZSetDirty(destination)
		}
	}
	if err := deleteSetKeyInTxn(txn, destination); err != nil {
		return 0, err
	}
	if len(result) == 0 {
		return 0, nil
	}
	if err := txn.Set(TypeOfKeyGet(destination), []byte(KeyTypeSet)); err != nil {
		return 0, err
	}
	for _, member := range result {
		if err := txn.Set(s.setMemberKey(destination, member), []byte{}); err != nil {
			return 0, err
		}
	}
	// #nosec G115 - count is bounded by practical set size limits
	if err := txn.Set(setCountKeyBytes(destination), helper.Uint64ToBytes(uint64(len(result)))); err != nil {
		return 0, err
	}
	return len(result), nil
}

// SInterStore 实现 Redis SINTERSTORE 命令，计算交集并存储到目标集合
func (s *BotreonStore) SInterStore(destination string, keys ...string) (int, error) {
	if err := s.checkErrorInjector("SInterStore"); err != nil {
		return 0, err
	}
	unlock := s.keyLockMgr.LockMulti(append([]string{destination}, keys...))
	defer unlock()
	var count int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		count = 0 // reset each attempt; stale value must not survive conflict retry
		membersPerKey := make([][]string, len(keys))
		for i, k := range keys {
			m, err := s.setLiveMembersInTxn(txn, k)
			if err != nil {
				return err
			}
			membersPerKey[i] = m
		}
		result := []string{}
		if len(keys) > 0 && len(membersPerKey[0]) > 0 {
			other := make([]map[string]struct{}, 0, len(keys)-1)
			for i := 1; i < len(keys); i++ {
				m := make(map[string]struct{}, len(membersPerKey[i]))
				for _, mem := range membersPerKey[i] {
					m[mem] = struct{}{}
				}
				other = append(other, m)
			}
			for _, member := range membersPerKey[0] {
				inAll := true
				for _, m := range other {
					if _, ok := m[member]; !ok {
						inAll = false
						break
					}
				}
				if inAll {
					result = append(result, member)
				}
			}
		}
		c, err := s.setStoreResultInTxn(txn, destination, result)
		if err != nil {
			return err
		}
		count = c
		return nil
	}, 30, encodePropagateStringArgs([]byte("SINTERSTORE"), append([]string{destination}, keys...)))
	return count, err
}

// SUnionStore 实现 Redis SUNIONSTORE 命令，计算并集并存储到目标集合
func (s *BotreonStore) SUnionStore(destination string, keys ...string) (int, error) {
	if err := s.checkErrorInjector("SUnionStore"); err != nil {
		return 0, err
	}
	unlock := s.keyLockMgr.LockMulti(append([]string{destination}, keys...))
	defer unlock()
	var count int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		count = 0 // reset each attempt; stale value must not survive conflict retry
		result := []string{}
		seen := make(map[string]struct{})
		for _, key := range keys {
			members, err := s.setLiveMembersInTxn(txn, key)
			if err != nil {
				return err
			}
			for _, member := range members {
				if _, ok := seen[member]; !ok {
					seen[member] = struct{}{}
					result = append(result, member)
				}
			}
		}
		c, err := s.setStoreResultInTxn(txn, destination, result)
		if err != nil {
			return err
		}
		count = c
		return nil
	}, 30, encodePropagateStringArgs([]byte("SUNIONSTORE"), append([]string{destination}, keys...)))
	return count, err
}

// SDiffStore 实现 Redis SDIFFSTORE 命令，计算差集并存储到目标集合
func (s *BotreonStore) SDiffStore(destination string, keys ...string) (int, error) {
	if err := s.checkErrorInjector("SDiffStore"); err != nil {
		return 0, err
	}
	unlock := s.keyLockMgr.LockMulti(append([]string{destination}, keys...))
	defer unlock()
	var count int
	err := s.retryUpdate(func(txn *badger.Txn) error {
		count = 0 // reset each attempt; stale value must not survive conflict retry
		membersPerKey := make([][]string, len(keys))
		for i, k := range keys {
			m, err := s.setLiveMembersInTxn(txn, k)
			if err != nil {
				return err
			}
			membersPerKey[i] = m
		}
		result := []string{}
		if len(keys) > 0 {
			other := make(map[string]struct{})
			for i := 1; i < len(keys); i++ {
				for _, mem := range membersPerKey[i] {
					other[mem] = struct{}{}
				}
			}
			for _, member := range membersPerKey[0] {
				if _, ok := other[member]; !ok {
					result = append(result, member)
				}
			}
		}
		c, err := s.setStoreResultInTxn(txn, destination, result)
		if err != nil {
			return err
		}
		count = c
		return nil
	}, 30, encodePropagateStringArgs([]byte("SDIFFSTORE"), append([]string{destination}, keys...)))
	return count, err
}

// SMIsMember 实现 Redis SMISMEMBER 命令，检查多个成员是否在集合中
func (s *BotreonStore) SMIsMember(key string, members ...string) ([]int64, error) {
	results := make([]int64, len(members))
	err := s.db.View(func(txn *badger.Txn) error {
		alive, err := s.setReadCheckInTxn(txn, key)
		if err != nil || !alive {
			return err
		}
		for i, member := range members {
			_, err := txn.Get(s.setMemberKey(key, member))
			switch {
			case errors.Is(err, badger.ErrKeyNotFound):
				results[i] = 0
			case err != nil:
				return err
			default:
				results[i] = 1
			}
		}
		return nil
	})
	return results, err
}

// SInterCard 实现 Redis SINTERCARD 命令，返回多个集合的交集基数
func (s *BotreonStore) SInterCard(keys ...string) (int64, error) {
	return s.SInterCardWithLimit(0, keys...)
}

// SInterCardWithLimit 返回交集基数；limit > 0 时统计到该值即提前停止
// （Redis SINTERCARD ... LIMIT n 语义）。
func (s *BotreonStore) SInterCardWithLimit(limit int64, keys ...string) (int64, error) {
	var count int64
	err := s.db.View(func(txn *badger.Txn) error {
		if len(keys) == 0 {
			return nil
		}
		membersPerKey := make([][]string, len(keys))
		for i, k := range keys {
			m, err := s.setLiveMembersInTxn(txn, k)
			if err != nil {
				return err
			}
			membersPerKey[i] = m
		}
		if len(membersPerKey[0]) == 0 {
			return nil
		}
		other := make([]map[string]struct{}, 0, len(keys)-1)
		for i := 1; i < len(keys); i++ {
			m := make(map[string]struct{}, len(membersPerKey[i]))
			for _, mem := range membersPerKey[i] {
				m[mem] = struct{}{}
			}
			other = append(other, m)
		}
		for _, member := range membersPerKey[0] {
			inAll := true
			for _, m := range other {
				if _, ok := m[member]; !ok {
					inAll = false
					break
				}
			}
			if inAll {
				count++
				// LIMIT：达到上限即停止（Redis 语义）
				if limit > 0 && count >= limit {
					break
				}
			}
		}
		return nil
	})
	return count, err
}

// SScanResult 定义 SSCAN 命令的返回结果
type SScanResult struct {
	Cursor  uint64
	Members []string
}

// SScan 实现 Redis SSCAN 命令，增量迭代集合的成员
func (s *BotreonStore) SScan(key string, cursor uint64, pattern string, count int) (SScanResult, error) {
	var result SScanResult
	result.Cursor = 0
	result.Members = []string{}

	if count <= 0 {
		count = 10 // 默认值
	}

	seekKey := s.scanBookmarkLookup(cursor)
	s.scanBookmarkRelease(cursor)

	err := s.db.View(func(txn *badger.Txn) error {
		live, err := s.setReadCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if !live {
			return nil
		}
		opts := badger.DefaultIteratorOptions
		prefix := setMemberPrefix(key)
		opts.Prefix = prefix
		opts.PrefetchValues = false

		iter := txn.NewIterator(opts)
		defer iter.Close()

		if seekKey != nil {
			iter.Seek(seekKey)
			// 只跳过 bookmark 键本身（HA-09 同族）：bookmark 键若已被删除，
			// Seek 落到下一个存活键——必须返回它。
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
			member := string(keyBytes[len(prefix):])

			if pattern == "" || pattern == "*" || matchPattern(member, pattern) {
				result.Members = append(result.Members, member)
				collected++
			}

			lastKey = keyBytes
			iter.Next()
		}

		// 检查是否还有更多成员
		if iter.ValidForPrefix(prefix) {
			result.Cursor = s.scanBookmarkStore(lastKey)
		} else {
			result.Cursor = 0 // 0表示迭代完成
		}

		return nil
	})
	return result, err
}
