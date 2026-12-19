package store

import (
	"math"
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// --- ZS-01: zSetDelInTxn must purge data/index keys too ---

func TestZSetDelPurgesIndexAndData(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// Destination has stale members; ZUNIONSTORE must fully replace it.
	assert.NoError(t, s.ZAdd("dst", []ZSetMember{{Member: "old1", Score: 1}, {Member: "old2", Score: 2}}))
	assert.NoError(t, s.ZAdd("src", []ZSetMember{{Member: "new", Score: 9}}))
	count, err := s.ZUnionStore("dst", []string{"src"}, nil, "SUM")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), count)

	members, err := s.ZRange("dst", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(members))
	assert.Equal(t, "new", members[0].Member)

	// Self-overwrite must not leave ghost members or zero card.
	assert.NoError(t, s.ZAdd("self", []ZSetMember{{Member: "a", Score: 1}, {Member: "b", Score: 2}}))
	count, err = s.ZUnionStore("self", []string{"self"}, nil, "SUM")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), count)
	card, err := s.ZCard("self")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), card)

	// ZSetDel removes all keys of the sorted set.
	assert.NoError(t, s.ZSetDel("self"))
	exists, err := s.Exists("self")
	assert.NoError(t, err)
	assert.False(t, exists)
	sc, err := s.ZScan("self", 0, "", 10)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(sc.Members))
}

// --- ZS-02: ZINCRBY must reject wrong type ---

func TestZIncrByWrongType(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("ws", "v"))

	_, err := s.ZIncrBy("ws", "m", 1)
	assert.Equal(t, ErrWrongType, err)
	typ, err := s.Type("ws")
	assert.NoError(t, err)
	assert.Equal(t, "string", typ)
	val, err := s.Get("ws")
	assert.NoError(t, err)
	assert.Equal(t, "v", val)
}

// --- ZS-03: zset writes preserve existing TTL ---

func TestZSetWritesPreserveTTL(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.ZAdd("zt", []ZSetMember{{Member: "a", Score: 1}}))
	_, err := s.Expire("zt", 100)
	assert.NoError(t, err)

	ops := []func() error{
		func() error {
			_, e := s.ZAddWithOptions("zt", ZAddOptions{}, []ZSetMember{{Member: "b", Score: 2}})
			return e
		},
		func() error {
			_, e := s.ZIncrBy("zt", "a", 1)
			return e
		},
		func() error {
			_, e := s.ZRem("zt", "b")
			return e
		},
	}
	for _, op := range ops {
		assert.NoError(t, op())
		ttl, tErr := s.TTL("zt")
		assert.NoError(t, tErr)
		assert.True(t, ttl > 0)
	}
}

// --- ZS-04: expired zset must be invisible on every read and cannot resurrect ---

func TestExpiredZSetInvisibleAndNoResurrection(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.ZAdd("ze", []ZSetMember{{Member: "a", Score: 1}, {Member: "b", Score: 2}}))
	assert.NoError(t, s.SetWithTTL("ze_str", "x", 1*time.Second))
	ok, err := s.PExpire("ze", 300)
	assert.NoError(t, err)
	assert.True(t, ok)
	ok, err = s.PExpire("ze_str", 300)
	assert.NoError(t, err)
	assert.True(t, ok)

	time.Sleep(1100 * time.Millisecond)

	exists, err := s.Exists("ze")
	assert.NoError(t, err)
	assert.False(t, exists)
	typ, err := s.Type("ze")
	assert.NoError(t, err)
	assert.Equal(t, "none", typ)
	r, err := s.ZRangeByScore(ZRangeByScoreOptions{ZSetName: "ze", MinScore: -1e300, MaxScore: 1e300})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(r))
	n, err := s.ZCount(ZCountOptions{ZSetName: "ze", MinScore: -1e300, MaxScore: 1e300})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
	_, found, err := s.ZScore("ze", "a")
	assert.NoError(t, err)
	assert.False(t, found)
	rank, err := s.ZRank("ze", "a")
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), rank)
	scan, err := s.ZScan("ze", 0, "", 10)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(scan.Members))
	rm, err := s.ZRandMember("ze", 1)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(rm))
	e2, err := s.Exists("ze_str")
	assert.NoError(t, err)
	assert.False(t, e2)
	typ2, err := s.Type("ze_str")
	assert.NoError(t, err)
	assert.Equal(t, "none", typ2)

	// ZADD after expiry creates a fresh set without resurrecting old members.
	assert.NoError(t, s.ZAdd("ze", []ZSetMember{{Member: "c", Score: 5}}))
	card, err := s.ZCard("ze")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), card)
	all, err := s.ZRange("ze", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(all))
	assert.Equal(t, "c", all[0].Member)
}

// --- ZS-05/ZADD CH: duplicate members and unchanged scores ---

func TestZAddDuplicateMembersAndCH(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// Duplicate new member in one command: last score wins, counted once.
	n, err := s.ZAddWithOptions("zd", ZAddOptions{}, []ZSetMember{
		{Member: "a", Score: 1}, {Member: "a", Score: 2},
	})
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
	card, err := s.ZCard("zd")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), card)
	members, err := s.ZRange("zd", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(members))
	assert.Equal(t, 2.0, members[0].Score)

	// Duplicate existing member: last score wins, CH counts changes.
	n, err = s.ZAddWithOptions("zd", ZAddOptions{CH: true}, []ZSetMember{
		{Member: "a", Score: 3}, {Member: "a", Score: 1},
	})
	assert.NoError(t, err)
	assert.Equal(t, int64(2), n)
	members, err = s.ZRange("zd", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, 1.0, members[0].Score)

	// CH with unchanged score reports 0 and does not dirty semantics.
	n, err = s.ZAddWithOptions("zd", ZAddOptions{CH: true}, []ZSetMember{{Member: "a", Score: 1}})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
}

// --- ZS-07: all-skipped ZADD must not create ghost keys ---

func TestZAddAllSkippedCreatesNoKey(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	n, err := s.ZAddWithOptions("ghost", ZAddOptions{XX: true}, []ZSetMember{{Member: "a", Score: 1}})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
	exists, err := s.Exists("ghost")
	assert.NoError(t, err)
	assert.False(t, exists)
}

// --- ZS-06: RDB/DUMP score precision ---

func TestDumpRestoreScorePrecision(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	const precise = 0.30000000000000004
	assert.NoError(t, s.ZAdd("zp", []ZSetMember{{Member: "a", Score: precise}}))

	data, err := s.Dump("zp")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("zp2", data, 0, true))
	score, _, err := s.ZScore("zp2", "a")
	assert.NoError(t, err)
	assert.Equal(t, precise, score)
}

// --- ZS-10: wrong-type validation on all zset read commands ---

func TestZSetReadCommandsWrongType(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("ws", "str"))

	_, err := s.ZRank("ws", "m")
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZRevRank("ws", "m")
	assert.Equal(t, ErrWrongType, err)
	_, _, err = s.ZMScoreEx("ws", "m")
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZRemRangeByRank("ws", 0, 1)
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZRemRangeByLex("ws", "-", "+")
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZRangeByLex(ZRangeByLexOptions{ZSetName: "ws", Min: "-", Max: "+"})
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZCount(ZCountOptions{ZSetName: "ws", MinScore: -1e300, MaxScore: 1e300})
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZScan("ws", 0, "", 10)
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZRandMember("ws", 1)
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZUnionStore("d", []string{"ws"}, nil, "SUM")
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZInterStore("d", []string{"ws"}, nil, "SUM")
	assert.Equal(t, ErrWrongType, err)
	_, err = s.ZDiffStore("d", []string{"ws"})
	assert.Equal(t, ErrWrongType, err)
}

// --- ZS-12: LIMIT semantics (negative offset / zero count / negative count) ---

func TestZSetLimitSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.ZAdd("zs", []ZSetMember{
		{Member: "a", Score: 1}, {Member: "b", Score: 2}, {Member: "c", Score: 3},
	}))

	z, err := s.ZRangeByScore(ZRangeByScoreOptions{ZSetName: "zs", MinScore: -100, MaxScore: 100, Offset: 0, Count: 0})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(z))
	z, err = s.ZRangeByScore(ZRangeByScoreOptions{ZSetName: "zs", MinScore: -100, MaxScore: 100, Offset: -1, Count: 2})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(z))
	z, err = s.ZRangeByScore(ZRangeByScoreOptions{ZSetName: "zs", MinScore: -100, MaxScore: 100, Offset: 1, Count: -1})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(z))

	l, err := s.ZRangeByLex(ZRangeByLexOptions{ZSetName: "zs", Min: "-", Max: "+", Offset: 0, Count: 0})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(l))
	l, err = s.ZRangeByLex(ZRangeByLexOptions{ZSetName: "zs", Min: "-", Max: "+", Offset: -1, Count: 2})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(l))
}

// --- ZS-13: -0 score normalizes to 0 ---

func TestZSetNegativeZeroScore(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.ZAdd("zn", []ZSetMember{{Member: "a", Score: math.Copysign(0, -1)}}))
	score, found, err := s.ZScore("zn", "a")
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, 0.0, score)
	assert.False(t, math.Signbit(score))
	// ZINCRBY on it must stay finite.
	next, err := s.ZIncrBy("zn", "a", 1)
	assert.NoError(t, err)
	assert.Equal(t, 1.0, next)
}

// --- ZS-20: ZINCRBY creating a member wakes a blocked BZPOPMIN ---

func TestZIncrByNotifiesBlockingZPop(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	type result struct {
		key    string
		member *ZSetMember
		err    error
	}
	done := make(chan result, 1)
	go func() {
		k, m, err := s.BZPopMinBlocking(t.Context(), []string{"bz_key"}, 2000)
		done <- result{key: k, member: m, err: err}
	}()
	time.Sleep(100 * time.Millisecond)
	if _, err := s.ZIncrBy("bz_key", "m", 5); err != nil {
		t.Fatalf("ZIncrBy: %v", err)
	}
	select {
	case r := <-done:
		if r.err != nil || r.member == nil || r.member.Member != "m" || r.member.Score != 5 {
			t.Fatalf("BZPOPMIN woke with %+v", r)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("BZPOPMIN not woken by ZINCRBY")
	}
}
