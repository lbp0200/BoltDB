package server

// string_audit_fixes_test.go — string 审核修复的 server 层回归（RESP 形态/
// 错误文案/arity），与 store 层 string_audit_fixes_test.go 配套。

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func stringAuditExec(t *testing.T, handler *Handler, state *connState, cmd string, args ...string) proto.RESP {
	t.Helper()
	raw := make([][]byte, len(args))
	for i, a := range args {
		raw[i] = []byte(a)
	}
	return handler.executeCommand(state, cmd, raw, "127.0.0.1:12345")
}

// TestStringAudit_Server_SETOptionsAndTypes 守卫 ST-02/ST-03。
func TestStringAudit_Server_SETOptionsAndTypes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "HSET", "h", "f", "v")

	// SET h x GET → WRONGTYPE 且不覆盖
	resp := stringAuditExec(t, handler, state, "SET", "h", "x", "GET")
	_, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "hash", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "h")))

	// SET h x NX → nil 不改
	resp = stringAuditExec(t, handler, state, "SET", "h", "x", "NX")
	shapeIsNilBulk(t, resp)
	assert.Equal(t, "hash", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "h")))

	// SET h x XX → 覆盖为 string
	resp = stringAuditExec(t, handler, state, "SET", "h", "x", "XX")
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "OK", string(*ss))
	assert.Equal(t, "string", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "h")))

	// NX GET 命中已有 string → 返回旧值，不写
	stringAuditExec(t, handler, state, "SET", "k", "old")
	resp = stringAuditExec(t, handler, state, "SET", "k", "new", "NX", "GET")
	assert.Equal(t, "old", shapeBulkString(t, resp, 1))
	assert.Equal(t, "old", shapeBulkString(t, stringAuditExec(t, handler, state, "GET", "k"), 1))

	// 选项冲突 → syntax error
	for _, opts := range [][]string{
		{"EX", "1", "PX", "1000"},
		{"EX", "1", "KEEPTTL"},
		{"NX", "XX"},
	} {
		args := append([]string{"k", "v"}, opts...)
		resp = stringAuditExec(t, handler, state, "SET", args...)
		errResp, isErr := resp.(*proto.Error)
		assert.True(t, isErr)
		assert.Equal(t, "ERR syntax error", string(*errResp))
	}
	// EXAT 0 → invalid expire time
	resp = stringAuditExec(t, handler, state, "SET", "k", "v", "EXAT", "0")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR invalid expire time in 'set' command", string(*errResp))

	// PX 500：存在（不立即删除）
	resp = stringAuditExec(t, handler, state, "SET", "pk", "v", "PX", "500")
	_, ok = resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "pk")))

	// PX 1500：向上取整到整秒，PTTL 不低于请求值（不少于 1s）
	stringAuditExec(t, handler, state, "SET", "pk15", "v", "PX", "1500")
	assert.True(t, shapeInteger(t, stringAuditExec(t, handler, state, "PTTL", "pk15")) > 1000)

	// EX 溢出（秒→毫秒超过 int64）→ invalid expire time
	resp = stringAuditExec(t, handler, state, "SET", "k", "v", "EX", "9223372036854775807")
	errResp, isErr := resp.(*proto.Error)
	assert.True(t, isErr)
	assert.Equal(t, "ERR invalid expire time in 'set' command", string(*errResp))

	// EXAT 过去 → OK 且键不存在
	resp = stringAuditExec(t, handler, state, "SET", "past", "v", "EXAT", "1")
	_, ok = resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "past")))
}

// TestStringAudit_Server_MGETShapes 守卫 ST-06。
func TestStringAudit_Server_MGETShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SET", "e", "")
	stringAuditExec(t, handler, state, "SET", "s", "v")
	stringAuditExec(t, handler, state, "HSET", "h", "f", "v")

	resp := stringAuditExec(t, handler, state, "MGET", "e", "s", "h", "missing")
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 4, len(arr.Args))
	// 空串 → 空 bulk（非 nil）
	assert.True(t, arr.Args[0] != nil && len(arr.Args[0]) == 0)
	assert.Equal(t, "v", string(arr.Args[1]))
	// hash 成员与缺失 → nil
	assert.Nil(t, arr.Args[2])
	assert.Nil(t, arr.Args[3])
}

// TestStringAudit_Server_WrongTypeCommands 守卫 ST-02/ST-05。
func TestStringAudit_Server_WrongTypeCommands(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "HSET", "h", "f", "v")
	cmds := [][]string{
		{"SETRANGE", "h", "0", "x"},
		{"SETBIT", "h", "0", "1"},
		{"GETBIT", "h", "0"},
		{"BITCOUNT", "h"},
		{"BITPOS", "h", "1"},
		{"BITFIELD", "h", "GET", "u8", "0"},
		{"BITFIELD_RO", "h", "GET", "u8", "0"},
		{"INCRBYFLOAT", "h", "1"},
		{"GETSET", "h", "x"},
		{"GETDEL", "h"},
		{"GETEX", "h"},
		{"STRLEN", "h"},
		{"GETRANGE", "h", "0", "1"},
	}
	for _, c := range cmds {
		resp := stringAuditExec(t, handler, state, c[0], c[1:]...)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value", string(*errResp))
	}
	assert.Equal(t, "hash", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "h")))

	// SETNX / MSETNX 在异类型键上不覆盖
	resp := stringAuditExec(t, handler, state, "SETNX", "h", "x")
	assert.Equal(t, int64(0), shapeInteger(t, resp))
	resp = stringAuditExec(t, handler, state, "MSETNX", "h", "x", "n", "y")
	assert.Equal(t, int64(0), shapeInteger(t, resp))
	assert.Equal(t, "hash", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "h")))
}

// TestStringAudit_Server_BitFieldShapes 守卫 ST-07。
func TestStringAudit_Server_BitFieldShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SET", "k", "foobar")
	// 单操作仍回数组（元素为整数）
	resp := stringAuditExec(t, handler, state, "BITFIELD", "k", "GET", "u8", "1")
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(na.Elems))
	assert.Equal(t, int64(204), int64(*na.Elems[0].(*proto.Integer)))

	// 多操作纯整数数组
	resp = stringAuditExec(t, handler, state, "BITFIELD", "k", "GET", "u8", "0", "GET", "u16", "0")
	na, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))
	assert.Equal(t, int64(102), int64(*na.Elems[0].(*proto.Integer)))
	assert.Equal(t, int64(26223), int64(*na.Elems[1].(*proto.Integer)))

	// 无操作 → 空数组
	resp = stringAuditExec(t, handler, state, "BITFIELD", "k")
	na, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 0, len(na.Elems))

	// OVERFLOW FAIL → nil 元素
	resp = stringAuditExec(t, handler, state, "BITFIELD", "bf", "OVERFLOW", "FAIL",
		"SET", "u8", "0", "250", "INCRBY", "u8", "0", "10")
	na, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))
	assert.Equal(t, int64(0), int64(*na.Elems[0].(*proto.Integer)))
	nilElem, isNil := na.Elems[1].(*proto.BulkString)
	assert.True(t, isNil)
	assert.True(t, *nilElem == nil)

	// 错误文案
	resp = stringAuditExec(t, handler, state, "BITFIELD", "k", "GET", "x8", "0")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.", string(*errResp))
	resp = stringAuditExec(t, handler, state, "BITFIELD", "k", "OVERFLOW", "BOGUS", "GET", "u8", "0")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR Invalid OVERFLOW type specified", string(*errResp))
	resp = stringAuditExec(t, handler, state, "BITFIELD", "k", "GET", "u8", "-1")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR bit offset is not an integer or out of range", string(*errResp))

	// BITFIELD_RO：单操作数组 + 非 GET 拒绝
	resp = stringAuditExec(t, handler, state, "BITFIELD_RO", "k", "GET", "u8", "0")
	na, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, int64(102), int64(*na.Elems[0].(*proto.Integer)))
	resp = stringAuditExec(t, handler, state, "BITFIELD_RO", "k", "SET", "u8", "0", "1")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR BITFIELD_RO only supports the GET subcommand", string(*errResp))
}

// TestStringAudit_Server_BitEdges 守卫 ST-08/ST-09。
func TestStringAudit_Server_BitEdges(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SET", "k", "foobar")
	// BITCOUNT 校验
	resp := stringAuditExec(t, handler, state, "BITCOUNT", "k", "0")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR syntax error", string(*errResp))
	resp = stringAuditExec(t, handler, state, "BITCOUNT", "k", "0", "1", "BYTE", "extra")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR syntax error", string(*errResp))

	// BITPOS 校验
	resp = stringAuditExec(t, handler, state, "BITPOS", "k", "2")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR The bit argument must be 1 or 0.", string(*errResp))
	resp = stringAuditExec(t, handler, state, "BITPOS", "k", "1", "0", "1", "BYTE", "x")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR syntax error", string(*errResp))

	// SETBIT 偏移上限 / 非法 bit
	resp = stringAuditExec(t, handler, state, "SETBIT", "k", "4294967296", "1")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR bit offset is not an integer or out of range", string(*errResp))
	resp = stringAuditExec(t, handler, state, "SETBIT", "k", "0", "2")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR bit is not an integer or out of range", string(*errResp))
	resp = stringAuditExec(t, handler, state, "SETBIT", "k", "1", "1", "extra")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR wrong number of arguments for 'setbit' command", string(*errResp))

	// BITOP 全空源删 dest；NOT 多源文案
	stringAuditExec(t, handler, state, "SET", "dest", "keep")
	resp = stringAuditExec(t, handler, state, "BITOP", "AND", "dest", "m1", "m2")
	assert.Equal(t, int64(0), shapeInteger(t, resp))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "dest")))
	resp = stringAuditExec(t, handler, state, "BITOP", "NOT", "dest", "k", "k")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR BITOP NOT must be called with a single source key.", string(*errResp))
}

// TestStringAudit_Server_LCSShapes 守卫 ST-10。
func TestStringAudit_Server_LCSShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// 缺失键当空串
	resp := stringAuditExec(t, handler, state, "LCS", "n1", "n2")
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, 0, len(*bs))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "LCS", "n1", "n2", "LEN")))

	stringAuditExec(t, handler, state, "SET", "k1", "ohmytext")
	stringAuditExec(t, handler, state, "SET", "k2", "mynewtext")
	assert.Equal(t, "mytext", shapeBulkString(t, stringAuditExec(t, handler, state, "LCS", "k1", "k2"), 1))

	// IDX 形态：["matches", [...], "len", N]；match 元素为 [[sA,eA],[sB,eB]]
	resp = stringAuditExec(t, handler, state, "LCS", "k1", "k2", "IDX")
	top, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 4, len(top.Elems))
	assert.Equal(t, "matches", string(*top.Elems[0].(*proto.BulkString)))
	matches, ok := top.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(matches.Elems))
	first, ok := matches.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(first.Elems))
	pairA, ok := first.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, int64(4), int64(*pairA.Elems[0].(*proto.Integer)))
	assert.Equal(t, int64(7), int64(*pairA.Elems[1].(*proto.Integer)))
	pairB, ok := first.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, int64(5), int64(*pairB.Elems[0].(*proto.Integer)))
	assert.Equal(t, int64(8), int64(*pairB.Elems[1].(*proto.Integer)))
	assert.Equal(t, "len", string(*top.Elems[2].(*proto.BulkString)))
	assert.Equal(t, int64(6), int64(*top.Elems[3].(*proto.Integer)))

	// WITHMATCHLEN 第 3 元素
	resp = stringAuditExec(t, handler, state, "LCS", "k1", "k2", "IDX", "WITHMATCHLEN")
	top, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	matches, ok = top.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	first, ok = matches.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(first.Elems))
	assert.Equal(t, int64(4), int64(*first.Elems[2].(*proto.Integer)))

	// MINMATCHLEN 4 过滤短段；负值合法
	resp = stringAuditExec(t, handler, state, "LCS", "k1", "k2", "IDX", "MINMATCHLEN", "4")
	top, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	matches, ok = top.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(matches.Elems))
	_, ok = stringAuditExec(t, handler, state, "LCS", "k1", "k2", "IDX", "MINMATCHLEN", "-1").(*proto.NestedArray)
	assert.True(t, ok)

	// LEN + IDX 错误
	resp = stringAuditExec(t, handler, state, "LCS", "k1", "k2", "LEN", "IDX")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR If you want both the length and indexes, please just use IDX.", string(*errResp))

	// 异类型错误文案
	stringAuditExec(t, handler, state, "HSET", "h", "f", "v")
	resp = stringAuditExec(t, handler, state, "LCS", "h", "k1")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR The specified keys must contain string values", string(*errResp))

	// 未知选项
	resp = stringAuditExec(t, handler, state, "LCS", "k1", "k2", "BOGUS")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR syntax error", string(*errResp))
}

// TestStringAudit_Server_IncrErrors 守卫 ST-11。
func TestStringAudit_Server_IncrErrors(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SET", "k", "007")
	resp := stringAuditExec(t, handler, state, "INCR", "k")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR value is not an integer or out of range", string(*errResp))

	stringAuditExec(t, handler, state, "SET", "k2", "1")
	resp = stringAuditExec(t, handler, state, "INCRBY", "k2", "+1")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR value is not an integer or out of range", string(*errResp))

	stringAuditExec(t, handler, state, "SET", "k3", "9223372036854775807")
	resp = stringAuditExec(t, handler, state, "INCR", "k3")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR increment or decrement would overflow", string(*errResp))

	resp = stringAuditExec(t, handler, state, "DECRBY", "k2", "-9223372036854775808")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR decrement would overflow", string(*errResp))

	// INCRBYFLOAT：long double 精度 + 文案
	stringAuditExec(t, handler, state, "SET", "f", "12345678901234")
	resp = stringAuditExec(t, handler, state, "INCRBYFLOAT", "f", "1")
	assert.Equal(t, "12345678901235", shapeBulkString(t, resp, 1))
	stringAuditExec(t, handler, state, "SET", "f2", "1")
	resp = stringAuditExec(t, handler, state, "INCRBYFLOAT", "f2", "nan")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR value is not a valid float", string(*errResp))
	resp = stringAuditExec(t, handler, state, "INCRBYFLOAT", "f2", "inf")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR increment would produce NaN or Infinity", string(*errResp))
}

// TestStringAudit_Server_SetRangeAndArity 守卫 ST-12/ST-14。
func TestStringAudit_Server_SetRangeAndArity(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// SETRANGE 空值不创建
	resp := stringAuditExec(t, handler, state, "SETRANGE", "nk", "10", "")
	assert.Equal(t, int64(0), shapeInteger(t, resp))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "nk")))
	// 负偏移
	resp = stringAuditExec(t, handler, state, "SETRANGE", "nk", "-1", "x")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR offset is out of range", string(*errResp))

	// 多余参数 arity 错误
	extraCases := [][]string{
		{"SETEX", "k", "10", "v", "extra"},
		{"PSETEX", "k", "10", "v", "extra"},
		{"SETNX", "k", "v", "extra"},
		{"GETSET", "k", "v", "extra"},
		{"STRLEN", "k", "extra"},
		{"GETRANGE", "k", "0", "1", "extra"},
		{"SETRANGE", "k", "0", "v", "extra"},
		{"INCR", "k", "extra"},
		{"INCRBY", "k", "1", "extra"},
		{"INCRBYFLOAT", "k", "1", "extra"},
		{"APPEND", "k", "v", "extra"},
		{"GETDEL", "k", "extra"},
		{"GET", "k", "extra"},
	}
	for _, c := range extraCases {
		resp := stringAuditExec(t, handler, state, c[0], c[1:]...)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		lower := strings.ToLower(c[0])
		assert.Equal(t, "ERR wrong number of arguments for '"+lower+"' command", string(*errResp))
	}
}

// TestStringAudit_Server_GetExGetDelShapes 守卫 ST-13。
func TestStringAudit_Server_GetExGetDelShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SET", "k", "v")
	// GETEX PX 400：存在且有 TTL
	resp := stringAuditExec(t, handler, state, "GETEX", "k", "PX", "400")
	assert.Equal(t, "v", shapeBulkString(t, resp, 1))
	pttl := shapeInteger(t, stringAuditExec(t, handler, state, "PTTL", "k"))
	assert.True(t, pttl > 0)
	// GETEX PERSIST 清 TTL
	resp = stringAuditExec(t, handler, state, "GETEX", "k", "PERSIST")
	assert.Equal(t, "v", shapeBulkString(t, resp, 1))
	assert.Equal(t, int64(-1), shapeInteger(t, stringAuditExec(t, handler, state, "TTL", "k")))
	// GETEX EXAT 过去 → 返回旧值且键删除
	resp = stringAuditExec(t, handler, state, "GETEX", "k", "EXAT", "1")
	assert.Equal(t, "v", shapeBulkString(t, resp, 1))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "k")))
	// GETEX 多余参数 / 未知选项 → syntax error
	for _, opts := range [][]string{{"PERSIST", "extra"}, {"EX", "5", "extra"}, {"BOGUS"}, {"EX"}} {
		args := append([]string{"k2"}, opts...)
		resp = stringAuditExec(t, handler, state, "GETEX", args...)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.Equal(t, "ERR syntax error", string(*errResp))
	}
	// GETEX k2 EX 1（k2 缺失）→ nil
	resp = stringAuditExec(t, handler, state, "GETEX", "k2", "EX", "1")
	shapeIsNilBulk(t, resp)
	// GETEX missing → nil
	resp = stringAuditExec(t, handler, state, "GETEX", "missing", "EX", "10")
	if bs, ok := resp.(*proto.BulkString); ok {
		assert.True(t, *bs == nil)
	} else {
		t.Fatalf("expected nil bulk, got %T", resp)
	}

	// GETDEL：取值并删除；missing → nil
	stringAuditExec(t, handler, state, "SET", "gd", "x")
	resp = stringAuditExec(t, handler, state, "GETDEL", "gd")
	assert.Equal(t, "x", shapeBulkString(t, resp, 1))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "gd")))
	resp = stringAuditExec(t, handler, state, "GETDEL", "gd")
	shapeIsNilBulk(t, resp)
}

// TestStringAudit_Server_TTLPreserved 守卫 ST-04（server 侧）。
func TestStringAudit_Server_TTLPreserved(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SET", "k", "abc", "EX", "100")
	stringAuditExec(t, handler, state, "APPEND", "k", "d")
	ttl := shapeInteger(t, stringAuditExec(t, handler, state, "TTL", "k"))
	assert.True(t, ttl > 50)

	stringAuditExec(t, handler, state, "SET", "n", "5", "EX", "100")
	stringAuditExec(t, handler, state, "INCR", "n")
	ttl = shapeInteger(t, stringAuditExec(t, handler, state, "TTL", "n"))
	assert.True(t, ttl > 50)
}

// TestStringAudit_Server_ExpiredNonStringReads 守卫 ST-05（过期 hash 读）。
func TestStringAudit_Server_ExpiredNonStringReads(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "HSET", "h", "f", "v")
	stringAuditExec(t, handler, state, "PEXPIREAT", "h", "1")
	// PEXPIREAT 过去时间立即删键
	selfExpired := shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "h"))
	assert.Equal(t, int64(0), selfExpired)
	// 过期后 APPEND 正常建 string
	resp := stringAuditExec(t, handler, state, "APPEND", "h", "x")
	assert.Equal(t, int64(1), shapeInteger(t, resp))
	assert.Equal(t, "string", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "h")))
}
