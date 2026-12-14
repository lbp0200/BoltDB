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

	for i := 0; i < maxZSetRankCaches*2; i++ {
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

	// 写操作（ZAdd）会移除该 zset 的缓存项
	keep := fmt.Sprintf("zrankcache:%d", maxZSetRankCaches*2-1)
	if _, err := s.ZRank(keep, "m"); err != nil {
		t.Fatalf("ZRank %s: %v", keep, err)
	}
	if err := s.ZAdd(keep, []ZSetMember{{Member: "m2", Score: 1}}); err != nil {
		t.Fatalf("ZAdd %s: %v", keep, err)
	}
	s.zsetRankMu.RLock()
	_, exists := s.zsetRankCaches[keep]
	s.zsetRankMu.RUnlock()
	if exists {
		t.Fatalf("rank cache for %s should be dropped after write", keep)
	}
}
