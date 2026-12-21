package server

// set_audit_fixes_test.go — set 审核报告（docs/audits/set-code-audit-2026-12-21.md）
// 修复项的 server 层回归（错误文案/arity/RESP 形态/跨族 SCAN TYPE）。

import (
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func setAuditErr(t *testing.T, resp proto.RESP) string {
	t.Helper()
	e, ok := resp.(*proto.Error)
	assert.True(t, ok)
	return string(*e)
}

// TestSetAudit_Server_ArityAndSyntax 守卫 SET-11/12/14/15/16/17。
func TestSetAudit_Server_ArityAndSyntax(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	cases := []struct {
		cmd  string
		args []string
		want string
	}{
		{"SADD", []string{"s"}, "ERR wrong number of arguments for 'sadd' command"},
		{"SREM", []string{"s"}, "ERR wrong number of arguments for 'srem' command"},
		{"SCARD", nil, "ERR wrong number of arguments for 'scard' command"},
		{"SISMEMBER", []string{"s"}, "ERR wrong number of arguments for 'sismember' command"},
		{"SMEMBERS", nil, "ERR wrong number of arguments for 'smembers' command"},
		{"SPOP", nil, "ERR wrong number of arguments for 'spop' command"},
		{"SRANDMEMBER", nil, "ERR wrong number of arguments for 'srandmember' command"},
		{"SMOVE", []string{"s", "d"}, "ERR wrong number of arguments for 'smove' command"},
		{"SINTER", nil, "ERR wrong number of arguments for 'sinter' command"},
		{"SUNION", nil, "ERR wrong number of arguments for 'sunion' command"},
		{"SDIFF", nil, "ERR wrong number of arguments for 'sdiff' command"},
		{"SINTERSTORE", []string{"d"}, "ERR wrong number of arguments for 'sinterstore' command"},
		{"SUNIONSTORE", []string{"d"}, "ERR wrong number of arguments for 'sunionstore' command"},
		{"SDIFFSTORE", []string{"d"}, "ERR wrong number of arguments for 'sdiffstore' command"},
		{"SMISMEMBER", []string{"s"}, "ERR wrong number of arguments for 'smismember' command"},
		{"SINTERCARD", []string{"1"}, "ERR wrong number of arguments for 'sintercard' command"},
		{"SSCAN", []string{"s"}, "ERR wrong number of arguments for 'sscan' command"},
		{"SCARD", []string{"s", "extra"}, "ERR wrong number of arguments for 'scard' command"},
		{"SMEMBERS", []string{"s", "extra"}, "ERR wrong number of arguments for 'smembers' command"},
		{"SISMEMBER", []string{"s", "m", "extra"}, "ERR wrong number of arguments for 'sismember' command"},
		{"SMOVE", []string{"s", "d", "m", "extra"}, "ERR wrong number of arguments for 'smove' command"},
		{"SPOP", []string{"s", "1", "extra"}, "ERR syntax error"},
		{"SRANDMEMBER", []string{"s", "1", "extra"}, "ERR syntax error"},
		// SET-11：SPOP count 非整数/负数/溢出统一文案
		{"SPOP", []string{"s", "-1"}, "ERR value is out of range, must be positive"},
		{"SPOP", []string{"s", "abc"}, "ERR value is out of range, must be positive"},
		{"SPOP", []string{"s", "99999999999999999999999999"}, "ERR value is out of range, must be positive"},
		// SET-10/11：SRANDMEMBER count 文案
		{"SRANDMEMBER", []string{"s", "abc"}, "ERR value is not an integer or out of range"},
		{"SRANDMEMBER", []string{"s", "99999999999999999999999999"}, "ERR value is not an integer or out of range"},
		// SET-16：SINTERCARD 参数校验
		{"SINTERCARD", []string{"0", "a"}, "ERR numkeys should be greater than 0"},
		{"SINTERCARD", []string{"-1", "a"}, "ERR numkeys should be greater than 0"},
		{"SINTERCARD", []string{"x", "a"}, "ERR numkeys should be greater than 0"},
		{"SINTERCARD", []string{"3", "a"}, "ERR Number of keys can't be greater than number of args"},
		{"SINTERCARD", []string{"1", "a", "LIMIT", "-1"}, "ERR LIMIT can't be negative"},
		{"SINTERCARD", []string{"1", "a", "LIMIT", "x"}, "ERR LIMIT can't be negative"},
		{"SINTERCARD", []string{"1", "a", "LIMIT"}, "ERR syntax error"},
		{"SINTERCARD", []string{"1", "a", "extra"}, "ERR syntax error"},
		// SET-17：SSCAN 参数校验
		{"SSCAN", []string{"s", "abc"}, "ERR invalid cursor"},
		{"SSCAN", []string{"s", "-1"}, "ERR invalid cursor"},
		{"SSCAN", []string{"s", "18446744073709551616"}, "ERR invalid cursor"},
		{"SSCAN", []string{"s", "0", "COUNT", "x"}, "ERR value is not an integer or out of range"},
		{"SSCAN", []string{"s", "0", "COUNT", "0"}, "ERR syntax error"},
		{"SSCAN", []string{"s", "0", "COUNT", "-1"}, "ERR syntax error"},
		{"SSCAN", []string{"s", "0", "FOO", "bar"}, "ERR syntax error"},
		{"SSCAN", []string{"s", "0", "MATCH"}, "ERR syntax error"},
		{"SSCAN", []string{"s", "0", "COUNT"}, "ERR syntax error"},
		// 跨族：SCAN 参数校验（TYPE/MATCH/COUNT/无效游标）
		{"SCAN", nil, "ERR wrong number of arguments for 'scan' command"},
		{"SCAN", []string{"abc"}, "ERR invalid cursor"},
		{"SCAN", []string{"0", "COUNT", "0"}, "ERR syntax error"},
		{"SCAN", []string{"0", "COUNT", "x"}, "ERR value is not an integer or out of range"},
		{"SCAN", []string{"0", "FOO", "x"}, "ERR syntax error"},
		{"SCAN", []string{"0", "TYPE"}, "ERR syntax error"},
		{"SCAN", []string{"0", "MATCH"}, "ERR syntax error"},
	}
	for _, c := range cases {
		resp := stringAuditExec(t, handler, state, c.cmd, c.args...)
		got := setAuditErr(t, resp)
		if got != c.want {
			t.Errorf("%s %v: got %q, want %q", c.cmd, c.args, got, c.want)
		}
	}

	// SRANDMEMBER MinInt64 专用文案
	resp := stringAuditExec(t, handler, state, "SRANDMEMBER", "s", "-9223372036854775808")
	assert.Equal(
		t,
		"ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807",
		setAuditErr(t, resp),
	)
	// SRANDMEMBER 负 count 超实现上限
	resp = stringAuditExec(t, handler, state, "SRANDMEMBER", "s", "-1000001")
	assert.Equal(t, "ERR value is out of range", setAuditErr(t, resp))
}

// TestSetAudit_Server_WrongTypeAndExpiry 守卫 SET-02/03：异类型 WRONGTYPE、
// 自然过期（锚键过期、TYPE_ 残留）后判活为不存在。
func TestSetAudit_Server_WrongTypeAndExpiry(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SET", "str", "v")
	for _, c := range []struct {
		cmd  string
		args []string
	}{
		{"SPOP", []string{"str"}},
		{"SPOP", []string{"str", "1"}},
		{"SRANDMEMBER", []string{"str"}},
		{"SRANDMEMBER", []string{"str", "1"}},
		{"SMOVE", []string{"str", "dst", "m"}},
		{"SINTER", []string{"str"}},
		{"SUNION", []string{"str"}},
		{"SDIFF", []string{"str"}},
		{"SMISMEMBER", []string{"str", "m"}},
		{"SINTERCARD", []string{"1", "str"}},
		{"SINTERSTORE", []string{"d", "str"}},
		{"SUNIONSTORE", []string{"d", "str"}},
		{"SDIFFSTORE", []string{"d", "str"}},
	} {
		resp := stringAuditExec(t, handler, state, c.cmd, c.args...)
		assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value",
			setAuditErr(t, resp))
	}
	// SMOVE 目标异类型（源有成员）→ WRONGTYPE 且不覆盖目标
	stringAuditExec(t, handler, state, "SADD", "s", "a")
	resp := stringAuditExec(t, handler, state, "SMOVE", "s", "str", "a")
	assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value",
		setAuditErr(t, resp))
	assert.Equal(t, "v", shapeBulkString(t, stringAuditExec(t, handler, state, "GET", "str"), 1))
	assert.Equal(t, "string", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "str")))

	// 自然过期（EXPIRE 1 + 等待）→ 各命令表现为不存在
	stringAuditExec(t, handler, state, "SADD", "exp", "a", "b")
	stringAuditExec(t, handler, state, "EXPIRE", "exp", "1")
	time.Sleep(2200 * time.Millisecond)
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "exp")))
	assert.Equal(t, "none", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "exp")))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "SCARD", "exp")))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "SISMEMBER", "exp", "a")))
	shapeIsNilBulk(t, stringAuditExec(t, handler, state, "SPOP", "exp"))
	shapeIsNilBulk(t, stringAuditExec(t, handler, state, "SRANDMEMBER", "exp"))
	arr, ok := stringAuditExec(t, handler, state, "SMEMBERS", "exp").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))
	spopArr, ok := stringAuditExec(t, handler, state, "SPOP", "exp", "2").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(spopArr.Args))
	srandArr, ok := stringAuditExec(t, handler, state, "SRANDMEMBER", "exp", "2").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(srandArr.Args))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "SINTERCARD", "1", "exp")))
	// SADD 重建仅含新成员
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "SADD", "exp", "new")))
	sm, ok := stringAuditExec(t, handler, state, "SMEMBERS", "exp").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 1, len(sm.Args))
	assert.Equal(t, "new", string(sm.Args[0]))
}

// TestSetAudit_Server_StoreSemantics 守卫 SET-04/05/06/07/08/09。
func TestSetAudit_Server_StoreSemantics(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// 弹空删键
	stringAuditExec(t, handler, state, "SADD", "k", "a")
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "SREM", "k", "a")))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "k")))
	assert.Equal(t, "none", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "k")))

	// SMOVE 同键：返回 1 且成员保留
	stringAuditExec(t, handler, state, "SADD", "s", "a", "b")
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "SMOVE", "s", "s", "a")))
	assert.Equal(t, int64(2), shapeInteger(t, stringAuditExec(t, handler, state, "SCARD", "s")))

	// STORE 空结果删 dest（清 TTL）
	stringAuditExec(t, handler, state, "SADD", "a", "1")
	stringAuditExec(t, handler, state, "SADD", "b", "2")
	stringAuditExec(t, handler, state, "SADD", "d", "old")
	stringAuditExec(t, handler, state, "EXPIRE", "d", "200")
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "SINTERSTORE", "d", "a", "b")))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "d")))
	assert.Equal(t, "none", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "d")))

	// STORE 覆盖异类型 dest + 清 TTL
	stringAuditExec(t, handler, state, "SET", "dst", "v")
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "SUNIONSTORE", "dst", "a")))
	assert.Equal(t, "set", listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "dst")))
	assert.Equal(t, int64(-1), shapeInteger(t, stringAuditExec(t, handler, state, "TTL", "dst")))
	stringAuditExec(t, handler, state, "SADD", "out", "x")
	stringAuditExec(t, handler, state, "EXPIRE", "out", "300")
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "SINTERSTORE", "out", "a")))
	assert.Equal(t, int64(-1), shapeInteger(t, stringAuditExec(t, handler, state, "TTL", "out")))

	// 空串成员：SPOP/SRANDMEMBER 返回空 bulk 而非 nil
	stringAuditExec(t, handler, state, "SADD", "e", "")
	resp := stringAuditExec(t, handler, state, "SPOP", "e")
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, 0, len(*bs))
	stringAuditExec(t, handler, state, "SADD", "e2", "")
	bs, ok = stringAuditExec(t, handler, state, "SRANDMEMBER", "e2").(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, 0, len(*bs))

	// SPOPN 超基数删键
	stringAuditExec(t, handler, state, "SADD", "sp", "a", "b")
	arr, ok := stringAuditExec(t, handler, state, "SPOP", "sp", "5").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "sp")))

	// SRANDMEMBER 正 count 不重复、超基数返回全部
	stringAuditExec(t, handler, state, "SADD", "rm", "a", "b")
	arr, ok = stringAuditExec(t, handler, state, "SRANDMEMBER", "rm", "10").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))
	seen := map[string]bool{}
	for _, v := range arr.Args {
		seen[string(v)] = true
	}
	assert.Equal(t, 2, len(seen))
}

// TestSetAudit_Server_RESP3Shapes 守卫 SET-19：RESP3 集合类回复用 Set（~），
// SRANDMEMBER count 保持 Array；空集也返回 Set。
func TestSetAudit_Server_RESP3Shapes(t *testing.T) {
	t.Parallel()
	handler, state := setupRESP3(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SADD", "s", "a", "b")
	for _, c := range []struct {
		cmd  string
		args []string
	}{
		{"SMEMBERS", []string{"s"}},
		{"SINTER", []string{"s"}},
		{"SUNION", []string{"s"}},
		{"SDIFF", []string{"s"}},
		{"SPOP", []string{"s", "1"}},
		{"SPOP", []string{"s", "0"}},
	} {
		resp := stringAuditExec(t, handler, state, c.cmd, c.args...)
		set, ok := resp.(*proto.Set)
		if !ok {
			t.Errorf("%s %v: got %T, want *proto.Set", c.cmd, c.args, resp)
			continue
		}
		assert.True(t, len(set.Elems) <= 2)
	}
	// 空集：~0
	for _, c := range []struct {
		cmd  string
		args []string
	}{
		{"SMEMBERS", []string{"nope"}},
		{"SINTER", []string{"nope"}},
		{"SPOP", []string{"nope", "2"}},
	} {
		resp := stringAuditExec(t, handler, state, c.cmd, c.args...)
		set, ok := resp.(*proto.Set)
		if !ok {
			t.Errorf("%s %v: got %T, want *proto.Set", c.cmd, c.args, resp)
			continue
		}
		assert.Equal(t, 0, len(set.Elems))
	}
	// SRANDMEMBER count 恒为 Array（RESP3）
	stringAuditExec(t, handler, state, "SADD", "r", "a", "b")
	arr, ok := stringAuditExec(t, handler, state, "SRANDMEMBER", "r", "2").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))
	// SMISMEMBER → 整数数组
	na, ok := stringAuditExec(t, handler, state, "SMISMEMBER", "r", "a", "x").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))
}

// TestSetAudit_Server_ScanTypeAndRandomKey 守卫 SET-18/26（跨族）。
func TestSetAudit_Server_ScanTypeAndRandomKey(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stringAuditExec(t, handler, state, "SADD", "setk", "a")
	stringAuditExec(t, handler, state, "SET", "strk", "v")
	stringAuditExec(t, handler, state, "HSET", "hashk", "f", "v")

	resp := stringAuditExec(t, handler, state, "SCAN", "0", "TYPE", "set")
	raw, ok := resp.(proto.RawString)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(raw), "$4\r\nsetk\r\n"))
	assert.False(t, strings.Contains(string(raw), "strk"))
	assert.False(t, strings.Contains(string(raw), "hashk"))

	// 未知 TYPE → 空
	resp = stringAuditExec(t, handler, state, "SCAN", "0", "TYPE", "nosuchtype")
	raw, ok = resp.(proto.RawString)
	assert.True(t, ok)
	assert.False(t, strings.Contains(string(raw), "setk"))
}
