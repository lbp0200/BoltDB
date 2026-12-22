package server

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

func TestJSONAudit_PathShapesAndConditions(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "JSON.SET", "j", "$", `{"a":[1,2],"b":true}`))
	assert.Equal(t, `[{"a":[1,2],"b":true}]`, shapeBulkString(t, keyAuditExec(t, handler, state, "JSON.GET", "j", "$"), 1))
	assert.Equal(t, `{"a":[1,2],"b":true}`, shapeBulkString(t, keyAuditExec(t, handler, state, "JSON.GET", "j"), 1))
	shapeIsNilBulk(t, keyAuditExec(t, handler, state, "JSON.SET", "j", "$", `{"x":1}`, "NX"))
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "JSON.SET", "j", "$.a", `[3,4]`))
	assert.Equal(t, `[3,4]`, shapeBulkString(t, keyAuditExec(t, handler, state, "JSON.GET", "j", ".a"), 1))

	appendResult, ok := keyAuditExec(t, handler, state, "JSON.ARRAPPEND", "j", "$.a", `5`).(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(appendResult.Elems))
	assert.Equal(t, int64(3), int64(*appendResult.Elems[0].(*proto.Integer)))

	length, ok := keyAuditExec(t, handler, state, "JSON.ARRLEN", "j", "$.a").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, int64(3), int64(*length.Elems[0].(*proto.Integer)))
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "JSON.DEL", "j", "$.a[1]")))
	assert.Equal(t, `[3,5]`, shapeBulkString(t, keyAuditExec(t, handler, state, "JSON.GET", "j", ".a"), 1))
}

func TestJSONAudit_NumbersAndClear(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	keyAuditExec(t, handler, state, "JSON.SET", "n", "$", `0.1`)
	assert.Equal(t, `[0.30000000000000004]`, shapeBulkString(t, keyAuditExec(t, handler, state, "JSON.NUMINCRBY", "n", "$", `0.2`), 1))
	assert.Equal(t, `0.30000000000000004`, shapeBulkString(t, keyAuditExec(t, handler, state, "JSON.GET", "n"), 1))
	keyAuditExec(t, handler, state, "JSON.SET", "big", "$", `9007199254740993`)
	assert.Equal(t, `[9007199254740994]`, shapeBulkString(t, keyAuditExec(t, handler, state, "JSON.NUMINCRBY", "big", "$", `1`), 1))
	keyAuditExec(t, handler, state, "JSON.SET", "n", "$", `[1,2]`)
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "JSON.CLEAR", "n", "$")))
	assert.Equal(t, `[]`, shapeBulkString(t, keyAuditExec(t, handler, state, "JSON.GET", "n"), 1))
}

func TestJSONAudit_RESP3Shapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.respVersion = 3

	keyAuditExec(t, handler, state, "JSON.SET", "j", "$", `{"a":1}`)
	typeResult, ok := keyAuditExec(t, handler, state, "JSON.TYPE", "j", "$").(*proto.NestedArray)
	assert.True(t, ok)
	inner, ok := typeResult.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, "object", string(*inner.Elems[0].(*proto.BulkString)))

	keyAuditExec(t, handler, state, "JSON.SET", "n", "$", `1.5`)
	number, ok := keyAuditExec(t, handler, state, "JSON.NUMINCRBY", "n", "$", `2.5`).(*proto.NestedArray)
	assert.True(t, ok)
	_, ok = number.Elems[0].(*proto.Double)
	assert.True(t, ok)
	missing, ok := keyAuditExec(t, handler, state, "JSON.TYPE", "missing").(*proto.NestedArray)
	assert.True(t, ok)
	_, ok = missing.Elems[0].(*proto.Null)
	assert.True(t, ok)
}

func TestJSONAudit_TTLAndErrors(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	keyAuditExec(t, handler, state, "JSON.SET", "j", "$", `{"a":1}`)
	keyAuditExec(t, handler, state, "PEXPIRE", "j", "100000")
	keyAuditExec(t, handler, state, "JSON.SET", "j", "$.a", `2`)
	pttl := shapeInteger(t, keyAuditExec(t, handler, state, "PTTL", "j"))
	assert.True(t, pttl > 0)
	keyAuditExec(t, handler, state, "SET", "plain", "v")
	assert.Equal(t, "Existing key has wrong Redis type", keyAuditErr(t, keyAuditExec(t, handler, state, "JSON.GET", "plain")))
	assert.Equal(t, "ERR wrong number of arguments for 'json.set' command",
		keyAuditErr(t, keyAuditExec(t, handler, state, "JSON.SET")))
}

func TestJSONAudit_StoreRoundTripAndReplay(t *testing.T) {
	t.Parallel()
	handler, _ := setupTestHandler(t)
	defer handler.Db.Close()
	s := handler.Db
	_, _, err := s.JSONSet(store.JSONSetOptions{Key: "j", Path: "$", Value: `{"a":[1,2],"n":9007199254740993}`})
	assert.NoError(t, err)
	payload, err := s.Dump("j")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("copy", payload, 0, false))
	values, err := s.JSONGet("copy")
	assert.NoError(t, err)
	assert.Equal(t, `{"a":[1,2],"n":9007199254740993}`, values[0])
	assert.NoError(t, store.WriteCommand(t.Context(), s, [][]byte{
		[]byte("JSON.NUMINCRBY"), []byte("copy"), []byte("$.n"), []byte("1"),
	}))
	values, err = s.JSONGet("copy", ".n")
	assert.NoError(t, err)
	assert.Equal(t, `9007199254740994`, values[0])
}
