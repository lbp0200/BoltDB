package server

import (
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func TestGeoZSetCrossCommands(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := zsetExec(t, h, state, "GEOADD", "g", "13.361389", "38.115556", "Palermo")
	assert.Equal(t, int64(1), int64(*resp.(*proto.Integer)))
	resp = zsetExec(t, h, state, "GEOADD", "g", "15.087269", "37.502669", "Catania")
	assert.Equal(t, int64(1), int64(*resp.(*proto.Integer)))

	typ := zsetExec(t, h, state, "TYPE", "g")
	assert.Equal(t, "zset", string(*typ.(*proto.SimpleString)))

	card := zsetExec(t, h, state, "ZCARD", "g")
	assert.Equal(t, int64(2), int64(*card.(*proto.Integer)))

	rng := zsetExec(t, h, state, "ZRANGE", "g", "0", "-1")
	arr, ok := rng.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))

	score := zsetExec(t, h, state, "ZSCORE", "g", "Palermo")
	_, ok = score.(*proto.BulkString)
	assert.True(t, ok)

	// ZADD on a GEO key adds a member; GEO commands stay usable.
	added := zsetExec(t, h, state, "ZADD", "g", "1", "extra")
	assert.Equal(t, int64(1), int64(*added.(*proto.Integer)))
	card = zsetExec(t, h, state, "ZCARD", "g")
	assert.Equal(t, int64(3), int64(*card.(*proto.Integer)))
	pos := zsetExec(t, h, state, "GEOPOS", "g", "extra")
	posArr, ok := pos.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(posArr.Elems))

	// ZREM removes a member from GEO view too.
	rem := zsetExec(t, h, state, "ZREM", "g", "Palermo")
	assert.Equal(t, int64(1), int64(*rem.(*proto.Integer)))
	geoPos := zsetExec(t, h, state, "GEOPOS", "g", "Palermo")
	geoPosArr, ok := geoPos.(*proto.NestedArray)
	assert.True(t, ok)
	// GEO-07：缺失成员 RESP2 回空数组（Redis 语义）
	empty, isEmpty := geoPosArr.Elems[0].(*proto.NestedArray)
	assert.True(t, isEmpty)
	assert.Equal(t, 0, len(empty.Elems))
}

func TestGeoCopyCommand(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "GEOADD", "gsrc", "13.361389", "38.115556", "Palermo")
	cp := zsetExec(t, h, state, "COPY", "gsrc", "gdst")
	assert.Equal(t, int64(1), int64(*cp.(*proto.Integer)))

	typ := zsetExec(t, h, state, "TYPE", "gdst")
	assert.Equal(t, "zset", string(*typ.(*proto.SimpleString)))
	card := zsetExec(t, h, state, "ZCARD", "gdst")
	assert.Equal(t, int64(1), int64(*card.(*proto.Integer)))
	pos := zsetExec(t, h, state, "GEOPOS", "gdst", "Palermo")
	posArr, ok := pos.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(posArr.Elems))
	_, isNested := posArr.Elems[0].(*proto.NestedArray)
	assert.True(t, isNested)
}

func TestScanCharClassMatch(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "SET", "cat", "1")
	zsetExec(t, h, state, "SET", "cxt", "1")
	zsetExec(t, h, state, "ZADD", "zs", "1", "cat", "2", "cxt")

	keys := zsetExec(t, h, state, "KEYS", "c[ab]t")
	karr, ok := keys.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 1, len(karr.Args))
	assert.Equal(t, "cat", string(karr.Args[0]))

	zscan := zsetExec(t, h, state, "ZSCAN", "zs", "0", "MATCH", "c[^a]t")
	na, ok := zscan.(*proto.NestedArray)
	assert.True(t, ok)
	members, ok := na.Elems[1].(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(members.Args))
	assert.Equal(t, "cxt", string(members.Args[0]))
}

func TestGeoZSetExpiryCommands(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "GEOADD", "gx", "13.361389", "38.115556", "Palermo")
	zsetExec(t, h, state, "PEXPIRE", "gx", "1")
	// PEXPIRE 1ms: wait until the key is expired.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ex := zsetExec(t, h, state, "EXISTS", "gx")
		if int64(*ex.(*proto.Integer)) == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	card := zsetExec(t, h, state, "ZCARD", "gx")
	assert.Equal(t, int64(0), int64(*card.(*proto.Integer)))
	geoCard := zsetExec(t, h, state, "GEOPOS", "gx", "Palermo")
	posArr, ok := geoCard.(*proto.NestedArray)
	assert.True(t, ok)
	// GEO-07：缺失成员 RESP2 回空数组
	empty, isEmpty := posArr.Elems[0].(*proto.NestedArray)
	assert.True(t, isEmpty)
	assert.Equal(t, 0, len(empty.Elems))

	// ZADD after expiry must not resurrect the old member.
	zsetExec(t, h, state, "ZADD", "gx", "1", "fresh")
	card = zsetExec(t, h, state, "ZCARD", "gx")
	assert.Equal(t, int64(1), int64(*card.(*proto.Integer)))
	pos := zsetExec(t, h, state, "GEOPOS", "gx", "Palermo")
	posArr, ok = pos.(*proto.NestedArray)
	assert.True(t, ok)
	// GEO-07：缺失成员 RESP2 回空数组
	emptyPos, isPosEmpty := posArr.Elems[0].(*proto.NestedArray)
	assert.True(t, isPosEmpty)
	assert.Equal(t, 0, len(emptyPos.Elems))
}
