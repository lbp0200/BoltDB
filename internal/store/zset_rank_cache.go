package store

import (
	"cmp"
	"slices"

	"github.com/dgraph-io/badger/v4"
)

// maxZSetRankCaches 限制缓存的 zset 数量（每个缓存持有全量 members/scores map）。
// 超出时清空被淘汰项的 map 以释放内存（留 dirty 标记避免持旧指针的读者误用）。
const maxZSetRankCaches = 128

// getZSetRankCache 返回指定 zset 的 rank cache（如不存在则创建空缓存，标记 dirty）。
// 新缓存标记 dirty=true，保证首次 ZRANK 时从 BadgerDB 重建。
// 调用方应持读锁（zsetRankMu.RLock）或写锁。
func (s *BotreonStore) getZSetRankCache(zsetName string) *zsetRankCache {
	c, ok := s.zsetRankCaches[zsetName]
	if ok {
		return c
	}
	if len(s.zsetRankCaches) >= maxZSetRankCaches {
		for victimName, victim := range s.zsetRankCaches {
			victim.mu.Lock()
			victim.dirty = true
			victim.epoch++
			victim.members = nil
			victim.scores = nil
			victim.mu.Unlock()
			delete(s.zsetRankCaches, victimName)
			break
		}
	}
	c = &zsetRankCache{dirty: true}
	s.zsetRankCaches[zsetName] = c
	return c
}

// markZSetDirty 在 zset 被修改后使其 rank cache 失效：在缓存对象内递增 epoch
// 并置 dirty、释放 members/scores，但保留缓存条目。
// 这样不会让正在重建的读者持有被摘除的缓存指针继续写入孤立缓存，也不会
// 让写过一次的大 zset 永久占着内存。
func (s *BotreonStore) markZSetDirty(zsetName string) {
	s.zsetRankMu.RLock()
	c, ok := s.zsetRankCaches[zsetName]
	s.zsetRankMu.RUnlock()
	if !ok {
		return
	}
	c.mu.Lock()
	c.epoch++
	c.dirty = true
	c.members = nil
	c.scores = nil
	c.mu.Unlock()
}

// buildZSetRankCache 从 BadgerDB 扫描构建 zset 的 rank cache。
// 调用方必须已获取 c.mu 写锁。
func (s *BotreonStore) buildZSetRankCache(txn *badger.Txn, c *zsetRankCache, zsetName string) {
	prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(zsetName+sortedSetIndex))
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false

	type entry struct {
		member string
		score  float64
	}
	entries := []entry{}

	it := txn.NewIterator(opts)
	defer it.Close()

	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		memberScore, memberName, _, ok := parseZSetIndexKey(it.Item().Key(), prefix)
		if !ok {
			continue
		}
		entries = append(entries, entry{member: memberName, score: float64(memberScore)})
	}

	// Sort by (score, member) — same order as ZRANK
	slices.SortFunc(entries, func(a, b entry) int {
		if c := cmp.Compare(a.score, b.score); c != 0 {
			return c
		}
		return cmp.Compare(a.member, b.member)
	})

	c.members = make(map[string]int64, len(entries))
	c.scores = make(map[string]float64, len(entries))
	for rank, e := range entries {
		c.members[e.member] = int64(rank)
		c.scores[e.member] = e.score
	}
	c.dirty = false
}

// clearAllZSetRankCaches 清空所有 zset rank cache（用于 FLUSHDB/FLUSHALL）。
func (s *BotreonStore) clearAllZSetRankCaches() {
	s.zsetRankMu.Lock()
	s.zsetRankCaches = make(map[string]*zsetRankCache)
	s.zsetRankMu.Unlock()
}

// getZSetRank 返回成员在 zset 中的前向排名（0-based）。
// 如果缓存不存在或 dirty，则从 BadgerDB 重建。
// 返回 -1 表示成员不存在。
func (s *BotreonStore) getZSetRank(zsetName, member string, score float64) (int64, error) {
	_ = score // kept for signature compatibility; rank comes from the cache

	s.zsetRankMu.RLock()
	c, ok := s.zsetRankCaches[zsetName]
	s.zsetRankMu.RUnlock()

	if !ok {
		s.zsetRankMu.Lock()
		c = s.getZSetRankCache(zsetName)
		s.zsetRankMu.Unlock()
	}

	c.mu.RLock()
	if !c.dirty {
		rank, hasMember := c.members[member]
		c.mu.RUnlock()
		if !hasMember {
			return -1, nil
		}
		return rank, nil
	}
	c.mu.RUnlock()

	// Rebuild from BadgerDB. Holding c.mu across the scan serializes with
	// markZSetDirty (which takes c.mu to bump epoch), so a concurrent write
	// either happens before the scan (seen here) or after (marks dirty again).
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.dirty {
		if r, ok := c.members[member]; ok {
			return r, nil
		}
		return -1, nil
	}

	err := s.db.View(func(txn *badger.Txn) error {
		s.buildZSetRankCache(txn, c, zsetName)
		return nil
	})
	if err != nil {
		return -1, err
	}

	if r, ok := c.members[member]; ok {
		return r, nil
	}
	return -1, nil
}
