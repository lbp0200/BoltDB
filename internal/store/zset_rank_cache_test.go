package store

import (
	"fmt"
	"testing"
)

// TestZSetRankCacheBounded 验证 zrank 缓存不会无界增长：
// 超过 maxZSetRankCaches 后逐出，写操作直接移除对应项（原实现只置 dirty，
// 旧 members/scores map 会永久驻留直到 FLUSHDB）。
func TestZSetRankCacheBounded(t *testing.T) {
	s := setupTestStore(t)

	for i := range maxZSetRankCaches * 2 {
		name := fmt.Sprintf("zrankcache:%d", i)
		if err := s.ZAdd(name, []ZSetMember{{Member: "m", Score: float64(i)}}); err != nil {
			t.Fatalf("ZAdd %s: %v", name, err)
		}
		if _, err := s.ZRank(name, "m"); err != nil {
			t.Fatalf("ZRank %s: %v", name, err)
		}
	}

	s.zsetRankMu.RLock()
	n := len(s.zsetRankCaches)
	s.zsetRankMu.RUnlock()
	if n > maxZSetRankCaches {
		t.Fatalf("rank cache entries = %d, want <= %d", n, maxZSetRankCaches)
	}

	// 写操作（ZAdd）保留缓存项但置 dirty、递增 epoch 并释放 members/scores，
	// 下次 ZRANK 重建；不会留下孤立缓存指针，也不会永久占内存。
	keep := fmt.Sprintf("zrankcache:%d", maxZSetRankCaches*2-1)
	if _, err := s.ZRank(keep, "m"); err != nil {
		t.Fatalf("ZRank %s: %v", keep, err)
	}
	s.zsetRankMu.RLock()
	before := s.zsetRankCaches[keep]
	s.zsetRankMu.RUnlock()
	if before == nil {
		t.Fatalf("rank cache for %s missing before write", keep)
	}
	before.mu.RLock()
	epochBefore := before.epoch
	before.mu.RUnlock()
	if err := s.ZAdd(keep, []ZSetMember{{Member: "m2", Score: 1}}); err != nil {
		t.Fatalf("ZAdd %s: %v", keep, err)
	}
	s.zsetRankMu.RLock()
	after := s.zsetRankCaches[keep]
	s.zsetRankMu.RUnlock()
	if after == nil {
		t.Fatalf("rank cache entry for %s should be retained after write", keep)
	}
	after.mu.RLock()
	dirty := after.dirty
	epochAfter := after.epoch
	emptyMaps := after.members == nil && after.scores == nil
	after.mu.RUnlock()
	if !dirty || epochAfter != epochBefore+1 || !emptyMaps {
		t.Fatalf(
			"after write: dirty=%v epoch=%d (want %d) emptyMaps=%v",
			dirty,
			epochAfter,
			epochBefore+1,
			emptyMaps,
		)
	}
	rank, err := s.ZRank(keep, "m2")
	if err != nil || rank != 0 {
		t.Fatalf("ZRank after rebuild: rank=%d err=%v (want 0, nil)", rank, err)
	}
}
