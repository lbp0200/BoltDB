package store

import (
	"fmt"
	"testing"
)

// setupTestStoreBenchmark creates a store for benchmark testing
func setupTestStoreBenchmark(b *testing.B) *BotreonStore {
	b.Helper()

	dbPath := b.TempDir()
	store, err := NewBadgerStore(dbPath)
	if err != nil {
		b.Fatalf("failed to create store: %v", err)
	}
	return store
}

// BenchmarkStringSet benchmarks string Set operations
func BenchmarkStringSet(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	b.ResetTimer()
	for b.Loop() {
		_ = store.Set("key", "value")
	}
}

// BenchmarkStringGet benchmarks string Get operations
func BenchmarkStringGet(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	// Pre-populate
	for range 1000 {
		_ = store.Set("key", "value")
	}

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.Get("key")
	}
}

// BenchmarkZAdd benchmarks sorted set ZAdd operations
func BenchmarkZAdd(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	members := []ZSetMember{{Member: "member", Score: 1.0}}

	b.ResetTimer()
	for b.Loop() {
		_ = store.ZAdd("zset", members)
	}
}

// preloadZSet populates a zset with n members for benchmark setup.
// Batches 1000 members per ZAdd: a single 100K-member ZAdd exceeds badger's
// per-request txn size limit ("Txn is too big to fit into one request").
func preloadZSet(b *testing.B, store *BotreonStore, key string, n int) {
	b.Helper()
	const batch = 1000
	for start := 0; start < n; start += batch {
		end := min(start+batch, n)
		members := make([]ZSetMember, end-start)
		for i := start; i < end; i++ {
			members[i-start] = ZSetMember{
				Member: fmt.Sprintf("member-%d", i),
				Score:  float64(i),
			}
		}
		if err := store.ZAdd(key, members); err != nil {
			b.Fatalf("failed to preload zset: %v", err)
		}
	}
}

// BenchmarkZAdd_100 benchmarks ZAdd on a 100-entry sorted set.
func BenchmarkZAdd_100(b *testing.B) {
	benchmarkZAddSized(b, 100)
}

// BenchmarkZAdd_1K benchmarks ZAdd on a 1K-entry sorted set.
func BenchmarkZAdd_1K(b *testing.B) {
	benchmarkZAddSized(b, 1000)
}

// BenchmarkZAdd_10K benchmarks ZAdd on a 10K-entry sorted set.
func BenchmarkZAdd_10K(b *testing.B) {
	benchmarkZAddSized(b, 10000)
}

// BenchmarkZAdd_100K benchmarks ZAdd on a 100K-entry sorted set.
// Not in the CI guard pattern (too slow for Tier A); run manually:
//
//	bash scripts/remote-test.sh -bench=BenchmarkZAdd_100K -benchmem ./internal/store/
func BenchmarkZAdd_100K(b *testing.B) {
	benchmarkZAddSized(b, 100000)
}

func benchmarkZAddSized(b *testing.B, size int) {
	b.Helper()

	store := setupTestStoreBenchmark(b)
	preloadZSet(
		b,
		store,
		"zset",
		size,
	)
	member := ZSetMember{Member: "new-member", Score: float64(size) + 1}

	b.ResetTimer()
	for b.Loop() {
		_ = store.ZAdd("zset", []ZSetMember{member})
	}
}

// BenchmarkZRange_100 benchmarks ZRange on a 100-entry sorted set.
func BenchmarkZRange_100(b *testing.B) {
	benchmarkZRangeSized(b, 100)
}

// BenchmarkZRange_1K benchmarks ZRange on a 1K-entry sorted set.
func BenchmarkZRange_1K(b *testing.B) {
	benchmarkZRangeSized(b, 1000)
}

// BenchmarkZRange_10K benchmarks ZRange on a 10K-entry sorted set.
func BenchmarkZRange_10K(b *testing.B) {
	benchmarkZRangeSized(b, 10000)
}

// BenchmarkZRange_100K benchmarks ZRange on a 100K-entry sorted set.
// Not in the CI guard pattern (too slow for Tier A); run manually:
//
//	bash scripts/remote-test.sh -bench=BenchmarkZRange_100K -benchmem ./internal/store/
func BenchmarkZRange_100K(b *testing.B) {
	benchmarkZRangeSized(b, 100000)
}

func benchmarkZRangeSized(b *testing.B, size int) {
	b.Helper()
	store := setupTestStoreBenchmark(b)
	preloadZSet(
		b,
		store,
		"zset",
		size,
	)

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.ZRange("zset", 0, -1)
	}
}

// BenchmarkZRank_100 benchmarks ZRank on a 100-entry sorted set.
func BenchmarkZRank_100(b *testing.B) {
	benchmarkZRankSized(b, 100)
}

// BenchmarkZRank_1K benchmarks ZRank on a 1K-entry sorted set.
func BenchmarkZRank_1K(b *testing.B) {
	benchmarkZRankSized(b, 1000)
}

// BenchmarkZRank_10K benchmarks ZRank on a 10K-entry sorted set.
func BenchmarkZRank_10K(b *testing.B) {
	benchmarkZRankSized(b, 10000)
}

// BenchmarkZRank_100K benchmarks ZRank on a 100K-entry sorted set.
// Not in the CI guard pattern (too slow for Tier A); run manually:
//
//	bash scripts/remote-test.sh -bench=BenchmarkZRank_100K -benchmem ./internal/store/
func BenchmarkZRank_100K(b *testing.B) {
	benchmarkZRankSized(b, 100000)
}

func benchmarkZRankSized(b *testing.B, size int) {
	b.Helper()
	store := setupTestStoreBenchmark(b)
	preloadZSet(
		b,
		store,
		"zset",
		size,
	)
	// Rank the last member (worst case — full scan)
	target := fmt.Sprintf("member-%d", size-1)

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.ZRank("zset", target)
	}
}

// BenchmarkLPush benchmarks list LPush operations
func BenchmarkLPush(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.LPush("list", "value")
	}
}

// BenchmarkRPush benchmarks list RPush operations
func BenchmarkRPush(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.RPush("list", "value")
	}
}

// BenchmarkLRange benchmarks list LRange operations
func BenchmarkLRange(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	// Pre-populate
	for range 100 {
		_, _ = store.RPush("list", "value")
	}

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.LRange("list", 0, -1)
	}
}

// BenchmarkHSet benchmarks hash HSet operations
func BenchmarkHSet(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	b.ResetTimer()
	for b.Loop() {
		_ = store.HSet("hash", "field", "value")
	}
}

// BenchmarkHGet benchmarks hash HGet operations
func BenchmarkHGet(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	// Pre-populate
	for range 1000 {
		_ = store.HSet("hash", "field", "value")
	}

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.HGet("hash", "field")
	}
}

// BenchmarkSAdd benchmarks set SAdd operations
func BenchmarkSAdd(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.SAdd("set", "member")
	}
}

// BenchmarkSMembers benchmarks set SMembers operations
func BenchmarkSMembers(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	// Pre-populate
	for i := range 100 {
		_, _ = store.SAdd("set", string(rune('a'+i)))
	}

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.SMembers("set")
	}
}

// BenchmarkDel benchmarks Delete operations
func BenchmarkDel(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	// Pre-populate
	for range 100 {
		_ = store.Set("key", "value")
	}

	b.ResetTimer()
	for b.Loop() {
		// Re-populate for each iteration
		for range 100 {
			_ = store.Set("key", "value")
		}
		_, _ = store.Del("key")
	}
}

// BenchmarkExists benchmarks Exists operations
func BenchmarkExists(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	// Pre-populate
	for range 1000 {
		_ = store.Set("key", "value")
	}

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.Exists("key")
	}
}

// BenchmarkGeoSearch_Sized benchmarks GeoSearch on preloaded geosets of
// different sizes (size-parameterized sub-benchmarks expose complexity growth).
func BenchmarkGeoSearch_Sized(b *testing.B) {
	for _, size := range []int{100, 1000} {
		b.Run(fmt.Sprintf("members=%d", size), func(b *testing.B) {
			store := setupTestStoreBenchmark(b)
			members := make([]GeoMember, size)
			for i := range members {
				members[i] = GeoMember{
					Member: fmt.Sprintf("m-%d", i),
					Lon:    116.4 + float64(i%100)*0.001,
					Lat:    39.9 + float64(i/100)*0.001,
				}
			}
			if _, err := store.GeoAdd("geo-bench", members); err != nil {
				b.Fatalf("GeoAdd: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := store.GeoSearch(GeoSearchOptions{
					Key:       "geo-bench",
					CenterLon: 116.4,
					CenterLat: 39.9,
					Radius:    10,
					Unit:      "km",
					Count:     10,
					WithDist:  false,
					WithHash:  false,
					WithCoord: false,
				}); err != nil {
					b.Fatalf("GeoSearch: %v", err)
				}
			}
		})
	}
}

// BenchmarkXRange_Sized benchmarks XRange on preloaded streams of different sizes.
func BenchmarkXRange_Sized(b *testing.B) {
	for _, size := range []int{100, 1000} {
		b.Run(fmt.Sprintf("entries=%d", size), func(b *testing.B) {
			store := setupTestStoreBenchmark(b)
			for range size {
				if _, _, err := store.XAdd(
					"stream-bench",
					StreamXAddOptions{},
					"*",
					map[string]string{"field": "value"},
				); err != nil {
					b.Fatalf("XAdd: %v", err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := store.XRange(
					"stream-bench",
					"-",
					"+",
					10,
				); err != nil {
					b.Fatalf("XRange: %v", err)
				}
			}
		})
	}
}
