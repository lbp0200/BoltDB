package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func zsetExec(t *testing.T, h *Handler, state *connState, args ...string) proto.RESP {
	t.Helper()
	argv := make([][]byte, len(args))
	for i, a := range args {
		argv[i] = []byte(a)
	}
	return h.executeCommand(state, strings.ToUpper(args[0]), argv[1:], "127.0.0.1:12345")
}

func TestZSetRegression_ZAddOddArgs(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := zsetExec(t, h, state, "ZADD", "zo", "1", "a", "2")
	_, isErr := resp.(*proto.Error)
	assert.True(t, isErr)
	exists, err := h.Db.Exists("zo")
	assert.NoError(t, err)
	assert.False(t, exists)
}

func TestZSetRegression_ZIncrByWrongType(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "SET", "ws", "v")
	resp := zsetExec(t, h, state, "ZINCRBY", "ws", "1", "m")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "WRONGTYPE"))
	typResp := zsetExec(t, h, state, "TYPE", "ws")
	simple, ok := typResp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "string", string(*simple))
}

func TestZSetRegression_ZMSCoreMissingKey(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := zsetExec(t, h, state, "ZMSCORE", "nokey", "a", "b")
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))
	assert.True(t, arr.Args[0] == nil)
	assert.True(t, arr.Args[1] == nil)
}

func TestZSetRegression_ZRankWithScore(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "ZADD", "z", "1", "a", "2", "b")
	resp := zsetExec(t, h, state, "ZRANK", "z", "b", "WITHSCORE")
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Elems))
	rank, ok := arr.Elems[0].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*rank))
	score, ok := arr.Elems[1].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "2", string(*score))

	// Missing member: RESP2 nil array (-1), RESP3 null.
	miss := zsetExec(t, h, state, "ZRANK", "z", "nope", "WITHSCORE")
	_, ok = miss.(*proto.NilArray)
	assert.True(t, ok)

	// Unknown trailing token → syntax error.
	bad := zsetExec(t, h, state, "ZRANK", "z", "a", "FOO")
	errResp, ok := bad.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))
}

func TestZSetRegression_ZPopMinValidation(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "ZADD", "p", "1", "a")
	for _, args := range [][]string{
		{"ZPOPMIN", "p", "-1"},
		{"ZPOPMIN", "p", "abc"},
		{"ZPOPMAX", "p", "1", "extra"},
	} {
		resp := zsetExec(t, h, state, args...)
		_, isErr := resp.(*proto.Error)
		assert.True(t, isErr)
	}
}

func TestZSetRegression_ZMPopNestedReply(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "ZADD", "z", "1", "a", "2", "b")
	resp := zsetExec(t, h, state, "ZMPOP", "1", "z", "MIN", "COUNT", "2")
	outer, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(outer.Elems))
	key, ok := outer.Elems[0].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "z", string(*key))
	pairs, ok := outer.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(pairs.Elems))
	first, ok := pairs.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	member, ok := first.Elems[0].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "a", string(*member))
}

func TestZSetRegression_ZScanCursorBulkString(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "ZADD", "zs", "1", "a")
	resp := zsetExec(t, h, state, "ZSCAN", "zs", "0")
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	cur, ok := arr.Elems[0].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "0", string(*cur))

	// Malformed cursor message matches Redis: ERR invalid cursor.
	bad := zsetExec(t, h, state, "ZSCAN", "zs", "abc")
	errResp, ok := bad.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "invalid cursor"))
}

func TestZSetRegression_ZRangeStoreRevRank(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "ZADD", "s", "1", "a", "2", "b", "3", "c")
	// REV rank range 0..2 takes all three (highest first); 2..0 is empty.
	n := zsetExec(t, h, state, "ZRANGESTORE", "d", "s", "0", "2", "REV")
	iv, ok := n.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(3), int64(*iv))
	empty := zsetExec(t, h, state, "ZRANGESTORE", "d2", "s", "2", "0", "REV")
	iv, ok = empty.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*iv))
}

func TestZSetRegression_ZRangeStoreByLexPreservesScores(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "ZADD", "s", "10", "a", "20", "b", "30", "c")
	n := zsetExec(t, h, state, "ZRANGESTORE", "d", "s", "[a", "[b", "BYLEX")
	iv, ok := n.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(2), int64(*iv))
	score := zsetExec(t, h, state, "ZSCORE", "d", "a")
	bulk, ok := score.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "10", string(*bulk))
}

func TestZSetRegression_ZRangeStoreLimitZeroEmpty(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	zsetExec(t, h, state, "ZADD", "s", "1", "a", "2", "b")
	n := zsetExec(t, h, state, "ZRANGESTORE", "d", "s", "-inf", "+inf", "BYSCORE", "LIMIT", "0", "0")
	iv, ok := n.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*iv))
	exists, err := h.Db.Exists("d")
	assert.NoError(t, err)
	assert.False(t, exists)
}
