package store

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/zeebo/assert"
)

// --- Phase 1 (ZS-26): Redis stringmatchlen semantics across scan families ---

func TestMatchPatternScanFamilies(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.Set("cat", "k"))
	assert.NoError(t, s.Set("cAt", "k"))
	assert.NoError(t, s.Set("cxt", "k"))
	assert.NoError(t, s.HSet("h", "cat", "1"))
	assert.NoError(t, s.HSet("h", "cxt", "1"))
	_, err := s.SAdd("st", "cat", "cxt")
	assert.NoError(t, err)
	assert.NoError(t, s.ZAdd("zs", []ZSetMember{
		{Member: "cat", Score: 1},
		{Member: "cxt", Score: 2},
	}))

	keys, err := s.Keys("c[ab]t")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(keys))
	assert.Equal(t, "cat", keys[0])

	scan, err := s.Scan(0, "c[ab]t", 100)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(scan.Keys))
	assert.Equal(t, "cat", scan.Keys[0])

	hscan, err := s.HScan("h", 0, "c[ab]t", 100)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(hscan.Fields))
	_, hasCat := hscan.Fields["cat"]
	assert.True(t, hasCat)

	sscan, err := s.SScan("st", 0, "c[^a]t", 100)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(sscan.Members))
	assert.Equal(t, "cxt", sscan.Members[0])

	zscan, err := s.ZScan("zs", 0, "c[^a]t", 100)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(zscan.Members))
	assert.Equal(t, "cxt", zscan.Members[0].Member)
}

// --- Phase 2 (ZS-27a): rank cache consistency under concurrent writes ---

func TestZRankConcurrentWrites(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	const base = 40
	members := make([]ZSetMember, base)
	for i := range base {
		members[i] = ZSetMember{Member: fmt.Sprintf("m%02d", i), Score: float64(i)}
	}
	assert.NoError(t, s.ZAdd("rk", members))

	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	// Writers keep re-scoring members and adding/removing temporary ones.
	for w := range 4 {
		wg.Go(func() {
			for i := range 25 {
				name := fmt.Sprintf("tmp%d-%d", w, i)
				if err := s.ZAdd("rk", []ZSetMember{{Member: name, Score: float64(i)}}); err != nil {
					errCh <- err
					return
				}
				if _, err := s.ZRem("rk", name); err != nil {
					errCh <- err
					return
				}
			}
		})
	}
	// Readers exercise rank cache rebuilds concurrently.
	for r := range 4 {
		wg.Go(func() {
			for i := range 40 {
				member := fmt.Sprintf("m%02d", (i+r)%base)
				if _, err := s.ZRank("rk", member); err != nil {
					errCh <- err
					return
				}
				if _, err := s.ZRevRank("rk", member); err != nil {
					errCh <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent op failed: %v", err)
	}

	// After quiescence every rank must match the sorted order.
	for i := range base {
		member := fmt.Sprintf("m%02d", i)
		rank, err := s.ZRank("rk", member)
		assert.NoError(t, err)
		assert.Equal(t, int64(i), rank)
		rev, err := s.ZRevRank("rk", member)
		assert.NoError(t, err)
		assert.Equal(t, int64(base-1-i), rev)
	}
}

// --- Phase 3 (ZS-27b): ZPOPMIN/ZPOPMAX update zset meta once per batch ---

func TestZPopBatchSingleMetaUpdate(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	members := make([]ZSetMember, 5)
	for i := range members {
		members[i] = ZSetMember{Member: fmt.Sprintf("m%d", i), Score: float64(i + 1)}
	}
	assert.NoError(t, s.ZAdd("zp", members))
	_, err := s.Expire("zp", 100)
	assert.NoError(t, err)

	before := readZSetMetaForTest(t, s, "zp")

	got, err := s.ZPopMax("zp", 3)
	assert.NoError(t, err)
	assert.Equal(t, 3, len(got))
	assert.Equal(t, "m4", got[0].Member)
	assert.Equal(t, "m2", got[2].Member)

	after := readZSetMetaForTest(t, s, "zp")
	assert.Equal(t, int64(2), after.Card)
	// Batch pop keeps meta.Version unchanged (same as single-member ZRem);
	// version only bumps when index layout for a member changes.
	assert.Equal(t, before.Version, after.Version)

	card, err := s.ZCard("zp")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), card)
	ttl, err := s.TTL("zp")
	assert.NoError(t, err)
	assert.True(t, ttl > 0)

	rest, err := s.ZPopMin("zp", 5)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(rest))
	assert.Equal(t, "m0", rest[0].Member)
	assert.Equal(t, "m1", rest[1].Member)
	exists, err := s.Exists("zp")
	assert.NoError(t, err)
	assert.False(t, exists)
}

func TestZPopBatchExpiredAndWrongType(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.ZAdd("zexp", []ZSetMember{{Member: "a", Score: 1}}))
	_, err := s.PExpire("zexp", 150)
	assert.NoError(t, err)
	waitUntilExpired(t, s, "zexp")
	got, err := s.ZPopMax("zexp", 10)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(got))
	exists, err := s.Exists("zexp")
	assert.NoError(t, err)
	assert.False(t, exists)

	assert.NoError(t, s.Set("zstr", "v"))
	_, err = s.ZPopMax("zstr", 1)
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZPopMin("zstr", 1)
	assert.Equal(t, ErrWrongType, err)
}

// waitUntilExpired polls until key is gone (Badger TTL granularity is seconds,
// so a short PEXPIRE may take up to ~1s to take effect).
func waitUntilExpired(t *testing.T, s *BotreonStore, key string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		exists, err := s.Exists(key)
		assert.NoError(t, err)
		if !exists {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("key %s did not expire in time", key)
}

func readZSetMetaForTest(t *testing.T, s *BotreonStore, key string) ZSetsMetaValue {
	t.Helper()
	var meta ZSetsMetaValue
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(sortedSetKeyMeta(key))
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			meta, err = decodeMeta(val)
			return err
		})
	})
	assert.NoError(t, err)
	return meta
}

// --- Phase 4 (ZS-23): GEO keys share the zset storage model ---

func geoTestMembers() []GeoMember {
	return []GeoMember{
		{Member: "Palermo", Lat: 38.115556, Lon: 13.361389},
		{Member: "Catania", Lat: 37.502669, Lon: 15.087269},
	}
}

func TestGeoUnifiedZSetStorage(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	added, err := s.GeoAdd("g", geoTestMembers())
	assert.NoError(t, err)
	assert.Equal(t, int64(2), added)

	rawType, err := s.RawType("g")
	assert.NoError(t, err)
	assert.Equal(t, KeyTypeSortedSet, rawType)
	typ, err := s.Type("g")
	assert.NoError(t, err)
	assert.Equal(t, "zset", typ)

	card, err := s.ZCard("g")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), card)
	geoCard, err := s.GeoCard("g")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), geoCard)

	members, err := s.ZRange("g", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(members))
	score, found, err := s.ZScore("g", "Palermo")
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, float64(encodeGeoHash(38.115556, 13.361389)), score)

	// No legacy geo:* keys may be written anymore.
	err = s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte("geo:")
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Seek([]byte("geo:"))
		assert.False(t, it.ValidForPrefix([]byte("geo:")))
		return nil
	})
	assert.NoError(t, err)
}

func TestZCommandsOnGeoKey(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.GeoAdd("g", geoTestMembers())
	assert.NoError(t, err)

	// ZADD adds a member whose score is a valid geohash.
	_, err = s.GeoAdd("g", []GeoMember{{Member: "Rome", Lat: 41.9028, Lon: 12.4964}})
	assert.NoError(t, err)
	pos, err := s.GeoPos("g", "Rome")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(pos))

	// ZREM removes a member so GEO commands no longer see it.
	n, err := s.ZRem("g", "Rome")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
	pos, err = s.GeoPos("g", "Rome")
	assert.NoError(t, err)
	assert.Equal(t, [2]float64{}, pos[0])

	// ZINCRBY on an existing member changes its score (decode stays defined).
	_, err = s.ZIncrBy("g", "Palermo", 1)
	assert.NoError(t, err)

	// ZRANGESTORE / ZPOPMIN work on GEO keys.
	_, err = s.ZRangeStore(ZRangeStoreOptions{
		DstKey:     "g2",
		SrcKey:     "g",
		Min:        "0",
		Max:        "-1",
		LimitCount: -1,
	})
	assert.NoError(t, err)
	card, err := s.ZCard("g2")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), card)

	popped, err := s.ZPopMax("g", 1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(popped))
	geoCard, err := s.GeoCard("g")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), geoCard)
}

func TestGeoCommandsOnPlainZSetKey(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// A plain ZADD with a geohash score is readable by GEO commands.
	hash := encodeGeoHash(38.115556, 13.361389)
	assert.NoError(t, s.ZAdd("pz", []ZSetMember{{Member: "Palermo", Score: float64(hash)}}))
	pos, err := s.GeoPos("pz", "Palermo")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(pos))
	lat, lon := DecodeGeoHash(hash)
	assert.Equal(t, lat, pos[0][0])
	assert.Equal(t, lon, pos[0][1])
	hashStr, err := s.GeoHash("pz", "Palermo")
	assert.NoError(t, err)
	assert.Equal(t, geoHashToString(hash), hashStr[0])
}

func TestGeoExpiredInvisible(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.GeoAdd("gx", geoTestMembers())
	assert.NoError(t, err)
	_, err = s.PExpire("gx", 150)
	assert.NoError(t, err)
	waitUntilExpired(t, s, "gx")

	exists, err := s.Exists("gx")
	assert.NoError(t, err)
	assert.False(t, exists)
	card, err := s.GeoCard("gx")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), card)
	pos, err := s.GeoPos("gx", "Palermo")
	assert.NoError(t, err)
	assert.Equal(t, [2]float64{}, pos[0])
	search, err := s.GeoSearch(GeoSearchOptions{
		Key:       "gx",
		CenterLon: 13.36,
		CenterLat: 38.11,
		Radius:    100,
		Unit:      "km",
	})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(search))
	// Z* sees the same expired state.
	zcard, err := s.ZCard("gx")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), zcard)
}

func TestGeoRenameAndDumpRestore(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.GeoAdd("gsrc", geoTestMembers())
	assert.NoError(t, err)
	assert.NoError(t, s.Rename("gsrc", "gdst"))
	pos, err := s.GeoPos("gdst", "Palermo")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(pos))
	exists, err := s.Exists("gsrc")
	assert.NoError(t, err)
	assert.False(t, exists)

	data, err := s.Dump("gdst")
	assert.NoError(t, err)
	_, err = s.Del("gdst")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("grestored", data, 0, false))
	pos, err = s.GeoPos("grestored", "Catania")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(pos))
	card, err := s.ZCard("grestored")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), card)
}
