package server

// hash_audit_fixes_test.go — hash 审核修复的 server 层回归（dispatch/
// RESP 形状/错误文案），与 store 层 hash_audit_fixes_test.go 配套。

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func hashAuditExec(t *testing.T, handler *Handler, state *connState, cmd string, args ...string) proto.RESP {
	t.Helper()
	raw := make([][]byte, len(args))
	for i, a := range args {
		raw[i] = []byte(a)
	}
	return handler.executeCommand(state, cmd, raw, "127.0.0.1:12345")
}

// TestHashAudit_Server_HSETArityAndReturn 守卫 HA-16/HA-07：
// 奇数个参数报 arity 错误；返回新增字段数。
func TestHashAudit_Server_HSETArityAndReturn(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// HSET key f1 v1 f2 → wrong number of arguments（Redis 不静默忽略尾参）
	resp := hashAuditExec(t, handler, state, "HSET", "h", "f1", "v1", "f2")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "wrong number of arguments"))

	// 正常多字段：返回新增数
	resp = hashAuditExec(t, handler, state, "HSET", "h", "a", "1", "b", "2")
	assert.Equal(t, int64(2), shapeInteger(t, resp))
	// 覆盖：返回 0
	resp = hashAuditExec(t, handler, state, "HSET", "h", "a", "9")
	assert.Equal(t, int64(0), shapeInteger(t, resp))
}

// TestHashAudit_Server_HINCRBYFLOATErrors 守卫 HA-14：
// inf/nan 参数与溢出的错误文案（8.2.1 实测逐字对齐）。
func TestHashAudit_Server_HINCRBYFLOATErrors(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := hashAuditExec(t, handler, state, "HINCRBYFLOAT", "h", "f", "inf")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR value is NaN or Infinity", string(*errResp))

	resp = hashAuditExec(t, handler, state, "HINCRBYFLOAT", "h", "f", "nan")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR value is not a valid float", string(*errResp))

	// float64 溢出（Redis long double 可表 → 长定点串，不报错）
	resp = hashAuditExec(t, handler, state, "HINCRBYFLOAT", "big", "f", "1e308")
	_, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	resp = hashAuditExec(t, handler, state, "HINCRBYFLOAT", "big", "f", "1e308")
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, len(*bs) > 300)
}

// TestHashAudit_Server_HINCRBYFLOATPrecision 守卫 HA-10：
// 0.1+0.2 → "0.3"（long double 算术），存储 = 响应。
func TestHashAudit_Server_HINCRBYFLOATPrecision(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "HINCRBYFLOAT", "h", "f", "0.1")
	resp := hashAuditExec(t, handler, state, "HINCRBYFLOAT", "h", "f", "0.2")
	assert.Equal(t, "0.3", shapeBulkString(t, resp, 3))
	hget := hashAuditExec(t, handler, state, "HGET", "h", "f")
	assert.Equal(t, "0.3", shapeBulkString(t, hget, 3))
}

// TestHashAudit_Server_HRANDMEMBERRemoved 守卫 HA-19：
// HRANDMEMBER 是非 Redis 命令——必须 unknown command。
func TestHashAudit_Server_HRANDMEMBERRemoved(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "HSET", "h", "f", "v")
	resp := hashAuditExec(t, handler, state, "HRANDMEMBER", "h")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "unknown command"))
}

// TestHashAudit_Server_HRANDFIELDShapes 守卫 HA-13：
// 无 count → bulk；count 0 → 空数组；缺失键无 count → nil bulk。
func TestHashAudit_Server_HRANDFIELDShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "HSET", "h", "f1", "v1", "f2", "v2")

	// 无 count → bulk string
	resp := hashAuditExec(t, handler, state, "HRANDFIELD", "h")
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, string(*bs) == "f1" || string(*bs) == "f2")

	// count 0 → 空数组
	resp = hashAuditExec(t, handler, state, "HRANDFIELD", "h", "0")
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))

	// WITHVALUES 在 count 位（非整数 → 报错，Redis 语义）
	resp = hashAuditExec(t, handler, state, "HRANDFIELD", "h", "WITHVALUES")
	_, ok = resp.(*proto.Error)
	assert.True(t, ok)

	// 缺失键 + 无 count → nil bulk
	resp = hashAuditExec(t, handler, state, "HRANDFIELD", "nosuch")
	shapeIsNilBulk(t, resp)
}

// TestHashAudit_Server_FieldTTLShapes 守卫 HA-15 的 RESP 形状：
// HEXPIRE 家族返回整数数组；HGETDEL/HGETEX 返回值数组；HSETEX 返回整数。
func TestHashAudit_Server_FieldTTLShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "HSET", "h", "a", "1", "b", "2")

	// HEXPIRE → 整数数组（RESP integer 元素，非 bulk string）
	resp := hashAuditExec(t, handler, state, "HEXPIRE", "h", "100", "FIELDS", "2", "a", "b")
	na := shapeNestedArray(t, resp, 2)
	assert.Equal(t, 2, len(na.Elems))
	iv, ok := na.Elems[0].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*iv))

	// HTTL → 整数数组
	resp = hashAuditExec(t, handler, state, "HTTL", "h", "FIELDS", "2", "a", "zzz")
	na = shapeNestedArray(t, resp, 2)
	iv, ok = na.Elems[1].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(-2), int64(*iv))

	// HPTTL/HEXPIRETIME/HPEXPIRETIME
	resp = hashAuditExec(t, handler, state, "HPTTL", "h", "FIELDS", "1", "a")
	shapeNestedArray(t, resp, 1)
	resp = hashAuditExec(t, handler, state, "HEXPIRETIME", "h", "FIELDS", "1", "a")
	shapeNestedArray(t, resp, 1)
	resp = hashAuditExec(t, handler, state, "HPEXPIRETIME", "h", "FIELDS", "1", "a")
	shapeNestedArray(t, resp, 1)

	// HPERSIST → 整数数组
	resp = hashAuditExec(t, handler, state, "HPERSIST", "h", "FIELDS", "1", "a")
	shapeNestedArray(t, resp, 1)

	// HGETDEL → 值数组（RESP2 平数组；缺失为 nil bulk）
	resp = hashAuditExec(t, handler, state, "HGETDEL", "h", "FIELDS", "2", "a", "zzz")
	gdArr := shapeArray(t, resp, 2)
	assert.Equal(t, 2, len(gdArr.Args))
	assert.Equal(t, []byte("1"), gdArr.Args[0])
	assert.Nil(t, gdArr.Args[1])

	// HSETEX → 整数 1
	resp = hashAuditExec(t, handler, state, "HSETEX", "h", "EX", "100", "FIELDS", "1", "c", "3")
	assert.Equal(t, int64(1), shapeInteger(t, resp))

	// HGETEX → 值数组（RESP2 平数组）
	resp = hashAuditExec(t, handler, state, "HGETEX", "h", "FIELDS", "1", "b")
	shapeArray(t, resp, 1)

	// HPEXPIRE/HEXPIREAT/HPEXPIREAT
	resp = hashAuditExec(t, handler, state, "HPEXPIRE", "h", "10000", "FIELDS", "1", "b")
	shapeNestedArray(t, resp, 1)
	resp = hashAuditExec(t, handler, state, "HEXPIREAT", "h", "4102444800", "FIELDS", "1", "b")
	shapeNestedArray(t, resp, 1)
	resp = hashAuditExec(t, handler, state, "HPEXPIREAT", "h", "4102444800000", "FIELDS", "1", "b")
	shapeNestedArray(t, resp, 1)
}

// TestHashAudit_Server_FieldTTLErrors 守卫 HA-15 错误路径：
// numfields 不匹配 / wrong type / 非法 TTL。
func TestHashAudit_Server_FieldTTLErrors(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "HSET", "h", "a", "1")

	resp := hashAuditExec(t, handler, state, "HEXPIRE", "h", "10", "FIELDS", "2", "a")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "numfields"))

	resp = hashAuditExec(t, handler, state, "HEXPIRE", "h", "-5", "FIELDS", "1", "a")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "invalid expire time"))

	hashAuditExec(t, handler, state, "SET", "s", "v")
	resp = hashAuditExec(t, handler, state, "HTTL", "s", "FIELDS", "1", "a")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "WRONGTYPE"))
}

// TestHashAudit_Server_HSCANNoValues 守卫 HA-15：HSCAN NOVALUES 只返回字段名。
func TestHashAudit_Server_HSCANNoValues(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "HSET", "h", "a", "1", "b", "2")

	resp := hashAuditExec(t, handler, state, "HSCAN", "h", "0", "NOVALUES")
	na := shapeNestedArray(t, resp, 2)
	inner, ok := na.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(inner.Elems))
	for _, e := range inner.Elems {
		bs, ok := e.(*proto.BulkString)
		assert.True(t, ok)
		assert.True(t, string(*bs) == "a" || string(*bs) == "b")
	}

	// 带值形态（默认）
	resp = hashAuditExec(t, handler, state, "HSCAN", "h", "0")
	na = shapeNestedArray(t, resp, 2)
	inner, ok = na.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 4, len(inner.Elems))
}

// TestHashAudit_Server_HSCANCursorError 守卫 HA-20：
// 非法游标 → invalid cursor。
func TestHashAudit_Server_HSCANCursorError(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := hashAuditExec(t, handler, state, "HSCAN", "h", "xyz")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "invalid cursor"))
}

// TestHashAudit_Server_HDelLastFieldRemovesKey 守卫 HA-08（server 集成路径）。
func TestHashAudit_Server_HDelLastFieldRemovesKey(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "HSET", "h", "f", "v")
	resp := hashAuditExec(t, handler, state, "HDEL", "h", "f")
	assert.Equal(t, int64(1), shapeInteger(t, resp))

	resp = hashAuditExec(t, handler, state, "EXISTS", "h")
	assert.Equal(t, int64(0), shapeInteger(t, resp))
	resp = hashAuditExec(t, handler, state, "TYPE", "h")
	ss, ssOK := resp.(*proto.SimpleString)
	assert.True(t, ssOK)
	assert.Equal(t, "none", string(*ss))
}

// TestHashAudit_Server_HSETNXWrongType 守卫 HA-02（server 集成路径）：
// HSETNX 对 string 键报 WRONGTYPE 且不改写类型。
func TestHashAudit_Server_HSETNXWrongType(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "SET", "s", "v")
	resp := hashAuditExec(t, handler, state, "HSETNX", "s", "f", "x")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "WRONGTYPE"))
	resp = hashAuditExec(t, handler, state, "TYPE", "s")
	ss, ssOK := resp.(*proto.SimpleString)
	assert.True(t, ssOK)
	assert.Equal(t, "string", string(*ss))
	resp = hashAuditExec(t, handler, state, "GET", "s")
	assert.Equal(t, "v", shapeBulkString(t, resp, 1))
}

// TestHashAudit_Server_ColonFieldAndNestedKeys 守卫 HA-05（server 集成路径）。
func TestHashAudit_Server_ColonFieldAndNestedKeys(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	hashAuditExec(t, handler, state, "HSET", "h", "a:b", "1", "a", "2")
	resp := hashAuditExec(t, handler, state, "HGET", "h", "a:b")
	assert.Equal(t, "1", shapeBulkString(t, resp, 1))

	// HGETALL 返回全部 2 个字段
	resp = hashAuditExec(t, handler, state, "HGETALL", "h")
	arr := shapeArray(t, resp, 4)
	assert.Equal(t, 4, len(arr.Args))

	// 嵌套键隔离 + DEL 不连带
	hashAuditExec(t, handler, state, "HSET", "user", "f1", "v1")
	hashAuditExec(t, handler, state, "HSET", "user:1", "f2", "v2")
	hashAuditExec(t, handler, state, "DEL", "user")
	resp = hashAuditExec(t, handler, state, "HGET", "user:1", "f2")
	assert.Equal(t, "v2", shapeBulkString(t, resp, 2))
}
