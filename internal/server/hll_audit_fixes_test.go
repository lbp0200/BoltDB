package server

// hll_audit_fixes_test.go — HLL 审核报告（server 层）回归守卫。

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// TestHLLAudit_Server_ArityLowercase 守卫 arity 文案小写 + PFMERGE 单参数。
func TestHLLAudit_Server_ArityLowercase(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, "ERR wrong number of arguments for 'pfadd' command",
		hllErr(t, stringAuditExec(t, handler, state, "PFADD")))
	assert.Equal(t, "ERR wrong number of arguments for 'pfcount' command",
		hllErr(t, stringAuditExec(t, handler, state, "PFCOUNT")))
	assert.Equal(t, "ERR wrong number of arguments for 'pfmerge' command",
		hllErr(t, stringAuditExec(t, handler, state, "PFMERGE")))
	// PFMERGE 仅 dest：Redis 合法（创建/保留空 HLL）。
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "PFMERGE", "d"))
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "d")))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "PFCOUNT", "d")))
}

// TestHLLAudit_Server_WrongType 守卫 PF* 对 string/list 的 Redis 错误文案。
func TestHLLAudit_Server_WrongType(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SET", "plain", "hello")
	const notValid = "WRONGTYPE Key is not a valid HyperLogLog string value."
	assert.Equal(t, notValid, hllErr(t, stringAuditExec(t, handler, state, "PFADD", "plain", "a")))
	assert.Equal(t, notValid, hllErr(t, stringAuditExec(t, handler, state, "PFCOUNT", "plain")))
	assert.Equal(t, notValid, hllErr(t, stringAuditExec(t, handler, state, "PFMERGE", "dst", "plain")))

	stringAuditExec(t, handler, state, "RPUSH", "l", "x")
	const generic = "WRONGTYPE Operation against a key holding the wrong kind of value"
	assert.Equal(t, generic, hllErr(t, stringAuditExec(t, handler, state, "PFADD", "l", "a")))
	assert.Equal(t, generic, hllErr(t, stringAuditExec(t, handler, state, "PFCOUNT", "l")))
	assert.Equal(t, generic, hllErr(t, stringAuditExec(t, handler, state, "PFMERGE", "dl", "l")))
}

// TestHLLAudit_Server_StringInterop 守卫 HLL 即字符串：TYPE/GET/STRLEN 可用。
func TestHLLAudit_Server_StringInterop(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "PFADD", "h", "a", "b", "c")
	ty := stringAuditExec(t, handler, state, "TYPE", "h")
	ss, ok := ty.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "string", string(*ss))
	// GET 返回 HYLL blob
	blob := shapeBulkString(t, stringAuditExec(t, handler, state, "GET", "h"), 16)
	assert.Equal(t, "HYLL", blob[:4])
	// PFCOUNT 精确
	assert.Equal(t, int64(3), shapeInteger(t, stringAuditExec(t, handler, state, "PFCOUNT", "h")))
	// SETRANGE 破坏 HYLL 魔数 → not valid HLL
	stringAuditExec(t, handler, state, "PFADD", "h2", "x")
	stringAuditExec(t, handler, state, "SETRANGE", "h2", "0", "XY")
	assert.Equal(t, "WRONGTYPE Key is not a valid HyperLogLog string value.",
		hllErr(t, stringAuditExec(t, handler, state, "PFCOUNT", "h2")))
	// APPEND 改变长度但保留 HYLL 密集头 → INVALIDOBJ
	stringAuditExec(t, handler, state, "PFADD", "h3", "x")
	stringAuditExec(t, handler, state, "APPEND", "h3", "zz")
	assert.Equal(t, "INVALIDOBJ Corrupted HLL object detected",
		hllErr(t, stringAuditExec(t, handler, state, "PFCOUNT", "h3")))
}

// TestHLLAudit_Server_PfMerge 守卫 PFMERGE 基本与 TTL 清理。
func TestHLLAudit_Server_PfMerge(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "PFADD", "p1", "a", "b")
	stringAuditExec(t, handler, state, "PFADD", "p2", "b", "c")
	// 普通字符串目标 → 报错
	stringAuditExec(t, handler, state, "SET", "bad", "str")
	assert.Equal(t, "WRONGTYPE Key is not a valid HyperLogLog string value.",
		hllErr(t, stringAuditExec(t, handler, state, "PFMERGE", "bad", "p1")))
	// 合并并集
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "PFMERGE", "pd", "p1", "p2"))
	assert.Equal(t, int64(3), shapeInteger(t, stringAuditExec(t, handler, state, "PFCOUNT", "pd")))
	// HLL 目标带 TTL：合并后保留
	stringAuditExec(t, handler, state, "EXPIRE", "pd", "100")
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "PFMERGE", "pd", "p2"))
	ttl := shapeInteger(t, stringAuditExec(t, handler, state, "TTL", "pd"))
	assert.True(t, ttl > 50)
}

func hllErr(t *testing.T, resp proto.RESP) string {
	t.Helper()
	e, ok := resp.(*proto.Error)
	assert.True(t, ok)
	return string(*e)
}
