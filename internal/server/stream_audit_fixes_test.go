package server

// stream_audit_fixes_test.go — stream 审核报告（docs/audits/stream-code-audit-2026-12-21.md）
// 修复项的 server 层回归（错误文案/arity/RESP 形态/语义）。

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func streamAuditErr(t *testing.T, resp proto.RESP) string {
	t.Helper()
	e, ok := resp.(*proto.Error)
	assert.True(t, ok)
	return string(*e)
}

func streamAuditSetup(t *testing.T) (*Handler, *connState) {
	t.Helper()
	handler, state := setupTestHandler(t)
	for i := 1; i <= 5; i++ {
		resp := handler.executeCommand(state, "XADD", [][]byte{
			[]byte("k"), []byte("100-" + string(rune('0'+i))), []byte("f"), []byte("v"),
		}, "127.0.0.1:12345")
		_, ok := resp.(*proto.BulkString)
		assert.True(t, ok)
	}
	return handler, state
}

// TestStreamAudit_Server_XADD 守卫 ST-01/03/04/09/10/11。
func TestStreamAudit_Server_XADD(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	cases := []struct {
		args []string
		want string
	}{
		{[]string{"k"}, "ERR wrong number of arguments for 'xadd' command"},
		{[]string{"k", "100-1", "f"}, "ERR wrong number of arguments for 'xadd' command"},
		{[]string{"k", "abc", "f", "v"}, "ERR Invalid stream ID specified as stream command argument"},
		{[]string{"k", "1-2-3", "f", "v"}, "ERR Invalid stream ID specified as stream command argument"},
		{[]string{"k", "0-0", "f", "v"}, "ERR The ID specified in XADD must be greater than 0-0"},
	}
	for _, c := range cases {
		resp := stringAuditExec(t, handler, state, "XADD", c.args...)
		got := streamAuditErr(t, resp)
		if got != c.want {
			t.Errorf("XADD %v: got %q, want %q", c.args, got, c.want)
		}
	}

	// 等于/小于 last：Redis 文案
	stringAuditExec(t, handler, state, "XADD", "k", "100-5", "f", "v")
	resp := stringAuditExec(t, handler, state, "XADD", "k", "100-5", "f", "v")
	assert.Equal(t, "ERR The ID specified in XADD is equal or smaller than the target stream top item",
		streamAuditErr(t, resp))

	// 部分完整化 + MAXLEN ~ + MAXLEN 负数
	id := shapeBulkString(t, stringAuditExec(t, handler, state, "XADD", "k", "101", "f", "v"), 1)
	assert.Equal(t, "101-0", id)
	id = shapeBulkString(t, stringAuditExec(t, handler, state, "XADD", "k", "MAXLEN", "~", "3", "101-*", "f", "v"), 1)
	assert.Equal(t, "101-1", id)
	resp = stringAuditExec(t, handler, state, "XADD", "k", "MAXLEN", "-1", "102-0", "f", "v")
	assert.Equal(t, "ERR The MAXLEN argument must be >= 0.", streamAuditErr(t, resp))

	// NOMKSTREAM：stream 不存在 → nil
	handler2, state2 := setupTestHandler(t)
	defer handler2.Db.Close()
	resp = stringAuditExec(t, handler2, state2, "XADD", "nk", "NOMKSTREAM", "100-1", "f", "v")
	shapeIsNilBulk(t, resp)

	// 重复字段保留 + 顺序（MAXLEN ~3 后 last=101-1，用 101-2）
	resp = stringAuditExec(t, handler, state, "XADD", "k", "101-2", "z", "1", "a", "2", "z", "3")
	outer, ok := stringAuditExec(t, handler, state, "XRANGE", "k", "101-2", "101-2").(*proto.NestedArray)
	assert.True(t, ok)
	entry, ok := outer.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	fields, ok := entry.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 6, len(fields.Elems)) // z,1,a,2,z,3
	assert.Equal(t, "z", string(*(fields.Elems[0].(*proto.BulkString))))
	assert.Equal(t, "1", string(*(fields.Elems[1].(*proto.BulkString))))
	assert.Equal(t, "3", string(*(fields.Elems[5].(*proto.BulkString))))
}

// TestStreamAudit_Server_XRange 守卫 ST-11/12/13/15/16。
func TestStreamAudit_Server_XRange(t *testing.T) {
	t.Parallel()
	handler, state := streamAuditSetup(t)
	defer handler.Db.Close()

	// arity 小写 + extra arg
	resp := stringAuditExec(t, handler, state, "XRANGE", "k", "-")
	assert.Equal(t, "ERR wrong number of arguments for 'xrange' command", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XRANGE", "k", "-", "+", "COUNT", "2", "FOO")
	assert.Equal(t, "ERR syntax error", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XRANGE", "k", "-", "+", "COUNT", "-1")
	assert.Equal(t, "ERR value is not an integer or out of range", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XRANGE", "k", "abc", "+")
	assert.Equal(t, "ERR Invalid stream ID specified as stream command argument", streamAuditErr(t, resp))

	// 存在的流 + COUNT 0 → nil array；缺失流仍为空数组。
	arr := stringAuditExec(t, handler, state, "XRANGE", "k", "-", "+", "COUNT", "0")
	_, ok := arr.(proto.NilArray)
	assert.True(t, ok)
	arr = stringAuditExec(t, handler, state, "XREVRANGE", "k", "+", "-", "COUNT", "0")
	_, ok = arr.(proto.NilArray)
	assert.True(t, ok)
	missing := stringAuditExec(t, handler, state, "XRANGE", "missing", "-", "+", "COUNT", "0")
	a, ok := missing.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(a.Args))

	outer, ok := stringAuditExec(t, handler, state, "XRANGE", "k", "(100-2", "(100-5").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(outer.Elems))

	outer, ok = stringAuditExec(t, handler, state, "XRANGE", "k", "100", "100").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 5, len(outer.Elems))

	rev, ok := stringAuditExec(t, handler, state, "XREVRANGE", "k", "+", "-", "COUNT", "2").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(rev.Elems))
	first, ok := rev.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, "100-5", string(*(first.Elems[0].(*proto.BulkString))))
}

// TestStreamAudit_Server_XRead 守卫 ST-17/18。
func TestStreamAudit_Server_XRead(t *testing.T) {
	t.Parallel()
	handler, state := streamAuditSetup(t)
	defer handler.Db.Close()

	// 无 STREAMS → arity；奇数 → Unbalanced
	resp := stringAuditExec(t, handler, state, "XREAD", "k", "0")
	assert.Equal(t, "ERR wrong number of arguments for 'xread' command", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XREAD", "STREAMS", "k", "k", "0")
	assert.Equal(t, "ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.",
		streamAuditErr(t, resp))

	// 两块语法：STREAMS k1 k2 id1 id2（非交错对）
	stringAuditExec(t, handler, state, "XADD", "k2", "100-1", "f", "v")
	outer, ok := stringAuditExec(t, handler, state, "XREAD", "STREAMS", "k", "k2", "100-4", "0").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(outer.Elems))

	// 空结果 → Redis 回 nil 数组（RESP2 *-1），非空数组。
	resp = stringAuditExec(t, handler, state, "XREAD", "STREAMS", "k", "100-5")
	assert.True(t, resp == proto.NilArray{})
}

// TestStreamAudit_Server_XGROUP 守卫 ST-19/20/21/22/23。
func TestStreamAudit_Server_XGROUP(t *testing.T) {
	t.Parallel()
	handler, state := streamAuditSetup(t)
	defer handler.Db.Close()

	// nokey → 错误
	resp := stringAuditExec(t, handler, state, "XGROUP", "CREATE", "nokey", "g", "$")
	assert.Equal(t,
		"ERR The XGROUP subcommand requires the key to exist. "+
			"Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.",
		streamAuditErr(t, resp))

	// MKSTREAM 建空流
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "XGROUP", "CREATE", "nk", "g", "$", "MKSTREAM"))

	// BUSYGROUP
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "XGROUP", "CREATE", "k", "g", "0"))
	resp = stringAuditExec(t, handler, state, "XGROUP", "CREATE", "k", "g", "0")
	assert.Equal(t, "BUSYGROUP Consumer Group name already exists", streamAuditErr(t, resp))

	// "$" → last-delivered-id = 100-5
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "XGROUP", "CREATE", "k", "g2", "$"))
	groups, ok := stringAuditExec(t, handler, state, "XINFO", "GROUPS", "k").(*proto.NestedArray)
	assert.True(t, ok)
	g2, ok := groups.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, "100-5", string(*(g2.Elems[7].(*proto.BulkString))))

	// 缺组 NOGROUP（各子命令）
	resp = stringAuditExec(t, handler, state, "XGROUP", "SETID", "k", "nog", "0")
	assert.Equal(t, "NOGROUP No such consumer group 'nog' for key name 'k'", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XGROUP", "DELCONSUMER", "k", "nog", "c")
	assert.Equal(t, "NOGROUP No such consumer group 'nog' for key name 'k'", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XGROUP", "CREATECONSUMER", "k", "nog", "c")
	assert.Equal(t, "NOGROUP No such consumer group 'nog' for key name 'k'", streamAuditErr(t, resp))

	// DESTROY：1 → 0
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "XGROUP", "DESTROY", "k", "g2")))
	assert.Equal(t, int64(0), shapeInteger(t, stringAuditExec(t, handler, state, "XGROUP", "DESTROY", "k", "g2")))

	// 未知子命令
	resp = stringAuditExec(t, handler, state, "XGROUP", "FOO", "k", "g")
	assert.Equal(t, "ERR unknown subcommand 'FOO'. Try XGROUP HELP.", streamAuditErr(t, resp))

	// XGROUP HELP 合法
	help, ok := stringAuditExec(t, handler, state, "XGROUP", "HELP").(*proto.Array)
	assert.True(t, ok)
	assert.True(t, len(help.Args) > 0)
}

// TestStreamAudit_Server_XReadGroupAndPending 守卫 ST-26/27/31/32/34/35。
func TestStreamAudit_Server_XReadGroupAndPending(t *testing.T) {
	t.Parallel()
	handler, state := streamAuditSetup(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "XGROUP", "CREATE", "k", "g", "0"))

	// NOGROUP 文案（XREADGROUP 后缀）
	resp := stringAuditExec(t, handler, state, "XREADGROUP", "GROUP", "nog", "c", "STREAMS", "k", ">")
	assert.Equal(t, "NOGROUP No such key 'k' or consumer group 'nog' in XREADGROUP with GROUP option",
		streamAuditErr(t, resp))

	// ">" 全量投递后：空回复 = 空数组
	outer, ok := stringAuditExec(t, handler, state, "XREADGROUP", "GROUP", "g", "c1", "STREAMS", "k", ">").(*proto.NestedArray)
	assert.True(t, ok)
	streamPair, ok := outer.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 5, len(streamPair.Elems[1].(*proto.NestedArray).Elems))

	resp = stringAuditExec(t, handler, state, "XREADGROUP", "GROUP", "g", "c1", "STREAMS", "k", ">")
	// `>` 无新消息 → Redis 回 nil 数组（RESP2 *-1），非空数组。
	assert.True(t, resp == proto.NilArray{})

	// PEL 读（"0"）：c1 的 pending（5 条）
	outer, ok = stringAuditExec(t, handler, state, "XREADGROUP", "GROUP", "g", "c1", "STREAMS", "k", "0").(*proto.NestedArray)
	assert.True(t, ok)
	streamPair, ok = outer.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 5, len(streamPair.Elems[1].(*proto.NestedArray).Elems))

	// XPENDING：NOGROUP + summary 形态 + 有序 extended
	resp = stringAuditExec(t, handler, state, "XPENDING", "k", "nog")
	assert.Equal(t, "NOGROUP No such key 'k' or consumer group 'nog'", streamAuditErr(t, resp))

	summary, ok := stringAuditExec(t, handler, state, "XPENDING", "k", "g").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 4, len(summary.Elems))
	count, ok := summary.Elems[0].(proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(5), int64(count))
	// [consumer, count]：count 为 bulk（ST-31）
	consEntry, ok := summary.Elems[3].(*proto.NestedArray)
	assert.True(t, ok)
	consPair, ok := consEntry.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	cntBulk, ok := consPair.Elems[1].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "5", string(*cntBulk))

	// extended 有序 + limit 0 → 空
	ext, ok := stringAuditExec(t, handler, state, "XPENDING", "k", "g", "-", "+", "1").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(ext.Elems))
	row, ok := ext.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, "100-1", string(*(row.Elems[0].(*proto.BulkString))))

	ext, ok = stringAuditExec(t, handler, state, "XPENDING", "k", "g", "-", "+", "0").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 0, len(ext.Elems))
}

// TestStreamAudit_Server_XClaim 守卫 ST-37/38/39/42。
func TestStreamAudit_Server_XClaim(t *testing.T) {
	t.Parallel()
	handler, state := streamAuditSetup(t)
	defer handler.Db.Close()
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "XGROUP", "CREATE", "k", "g", "0"))
	stringAuditExec(t, handler, state, "XREADGROUP", "GROUP", "g", "c1", "STREAMS", "k", ">")

	// invalid min-idle-time
	resp := stringAuditExec(t, handler, state, "XCLAIM", "k", "g", "c2", "abc", "100-1")
	assert.Equal(t, "ERR Invalid min-idle-time argument for XCLAIM", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XCLAIM", "k", "g", "c2", "-1", "100-1")
	assert.Equal(t, "ERR Invalid min-idle-time argument for XCLAIM", streamAuditErr(t, resp))

	// WRONGTYPE 优先于 NOGROUP
	assert.Equal(t, "OK", listAuditSimple(t, stringAuditExec(t, handler, state, "SET", "str", "v")))
	resp = stringAuditExec(t, handler, state, "XCLAIM", "str", "g", "c2", "0", "100-1")
	assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value", streamAuditErr(t, resp))

	// FORCE：不存在的 ID 被忽略
	outer, ok := stringAuditExec(t, handler, state, "XCLAIM", "k", "g", "c2", "0", "100-1", "999-9", "FORCE").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(outer.Elems)) // 999-9 未出现在回复

	// JUSTID
	justIDs, ok := stringAuditExec(t, handler, state, "XCLAIM", "k", "g", "c2", "0", "100-1", "JUSTID").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 1, len(justIDs.Args))
	assert.Equal(t, "100-1", string(justIDs.Args[0]))
}

// TestStreamAudit_Server_XAutoClaim 守卫 ST-43/44/45/46/48/49。
func TestStreamAudit_Server_XAutoClaim(t *testing.T) {
	t.Parallel()
	handler, state := streamAuditSetup(t)
	defer handler.Db.Close()
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "XGROUP", "CREATE", "k", "g", "0"))
	stringAuditExec(t, handler, state, "XREADGROUP", "GROUP", "g", "c1", "STREAMS", "k", ">")

	// arity 小写
	resp := stringAuditExec(t, handler, state, "XAUTOCLAIM", "k", "g", "c", "0")
	assert.Equal(t, "ERR wrong number of arguments for 'xautoclaim' command", streamAuditErr(t, resp))

	// FORCE 不支持（Redis 8.2）
	resp = stringAuditExec(t, handler, state, "XAUTOCLAIM", "k", "g", "c", "0", "0-0", "FORCE")
	assert.Equal(t, "ERR syntax error", streamAuditErr(t, resp))

	// 三元素回复 + start 包含 + 游标
	outer, ok := stringAuditExec(t, handler, state, "XAUTOCLAIM", "k", "g", "c2", "0", "100-1", "COUNT", "2").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(outer.Elems))
	nextID := string(*(outer.Elems[0].(*proto.BulkString)))
	assert.Equal(t, "100-3", nextID)
	entries, ok := outer.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(entries.Elems))
	deleted, ok := outer.Elems[2].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 0, len(deleted.Elems))

	// XDEL 后：deleted 清单 + PEL 清理
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "XDEL", "k", "100-3")))
	outer, ok = stringAuditExec(t, handler, state, "XAUTOCLAIM", "k", "g", "c2", "0", "0-0").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(outer.Elems))
	deleted, ok = outer.Elems[2].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(deleted.Elems))
	assert.Equal(t, "100-3", string(*(deleted.Elems[0].(*proto.BulkString))))
}

// TestStreamAudit_Server_XTrim 守卫 ST-51/53/55/56/57。
func TestStreamAudit_Server_XTrim(t *testing.T) {
	t.Parallel()
	handler, state := streamAuditSetup(t)
	defer handler.Db.Close()

	resp := stringAuditExec(t, handler, state, "XTRIM", "k")
	assert.Equal(t, "ERR wrong number of arguments for 'xtrim' command", streamAuditErr(t, resp))

	// MAXLEN 负数
	resp = stringAuditExec(t, handler, state, "XTRIM", "k", "MAXLEN", "-1")
	assert.Equal(t, "ERR The MAXLEN argument must be >= 0.", streamAuditErr(t, resp))

	// MAXLEN+MINID 互斥
	resp = stringAuditExec(t, handler, state, "XTRIM", "k", "MAXLEN", "4", "MINID", "100-2")
	assert.Equal(t, "ERR syntax error, MAXLEN and MINID options at the same time are not compatible",
		streamAuditErr(t, resp))

	// LIMIT 无 ~
	resp = stringAuditExec(t, handler, state, "XTRIM", "k", "MINID", "100-1", "LIMIT", "2")
	assert.Equal(t, "ERR syntax error, LIMIT cannot be used without the special ~ option",
		streamAuditErr(t, resp))

	// MAXLEN 0 → 全删
	assert.Equal(t, int64(5), shapeInteger(t, stringAuditExec(t, handler, state, "XTRIM", "k", "MAXLEN", "0")))
	n := shapeInteger(t, stringAuditExec(t, handler, state, "XLEN", "k"))
	assert.Equal(t, int64(0), n)

	// ~ + LIMIT：接受（新 key——MAXLEN 0 后 LastID 阻止重建同 ID）
	for i := 1; i <= 5; i++ {
		stringAuditExec(t, handler, state, "XADD", "k3", "100-"+string(rune('0'+i)), "f", "v")
	}
	assert.Equal(t, int64(2), shapeInteger(t, stringAuditExec(t, handler, state,
		"XTRIM", "k3", "MAXLEN", "~", "3", "LIMIT", "2")))
}

// TestStreamAudit_Server_XInfo 守卫 ST-59/62/63/64/65/66。
func TestStreamAudit_Server_XInfo(t *testing.T) {
	t.Parallel()
	handler, state := streamAuditSetup(t)
	defer handler.Db.Close()

	// no such key
	resp := stringAuditExec(t, handler, state, "XINFO", "STREAM", "nokey")
	assert.Equal(t, "ERR no such key", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XINFO", "GROUPS", "nokey")
	assert.Equal(t, "ERR no such key", streamAuditErr(t, resp))

	// 未知子命令 + arity
	resp = stringAuditExec(t, handler, state, "XINFO", "FOO")
	assert.Equal(t, "ERR unknown subcommand 'FOO'. Try XINFO HELP.", streamAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "XINFO", "STREAM")
	assert.Equal(t, "ERR wrong number of arguments for 'xinfo|stream' command", streamAuditErr(t, resp))

	// XINFO STREAM：Integer 数值 + entries-added 不随 XDEL 减
	info, ok := stringAuditExec(t, handler, state, "XINFO", "STREAM", "k").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 20, len(info.Elems))
	if _, isInt := info.Elems[1].(proto.Integer); !isInt {
		t.Fatalf("length should be Integer, got %T", info.Elems[1])
	}
	ea, ok := info.Elems[11].(proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(5), int64(ea))

	// XDEL 后 entries-added 不减
	assert.Equal(t, int64(1), shapeInteger(t, stringAuditExec(t, handler, state, "XDEL", "k", "100-1")))
	info2, _ := stringAuditExec(t, handler, state, "XINFO", "STREAM", "k").(*proto.NestedArray)
	ea2, _ := info2.Elems[11].(proto.Integer)
	assert.Equal(t, int64(5), int64(ea2))
	lenVal, _ := info2.Elems[1].(proto.Integer)
	assert.Equal(t, int64(4), int64(lenVal))

	// XINFO GROUPS：consumers/pending Integer + entries-read/lag
	assert.Equal(t, proto.OK, stringAuditExec(t, handler, state, "XGROUP", "CREATE", "k", "g", "0"))
	stringAuditExec(t, handler, state, "XREADGROUP", "GROUP", "g", "c1", "STREAMS", "k", ">")
	groups, ok := stringAuditExec(t, handler, state, "XINFO", "GROUPS", "k").(*proto.NestedArray)
	assert.True(t, ok)
	g, ok := groups.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 12, len(g.Elems))
	if _, isInt := g.Elems[3].(proto.Integer); !isInt {
		t.Fatalf("consumers should be Integer, got %T", g.Elems[3])
	}
	lag, ok := g.Elems[11].(proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(lag))

	// XINFO CONSUMERS：pending + inactive 字段
	cons, ok := stringAuditExec(t, handler, state, "XINFO", "CONSUMERS", "k", "g").(*proto.NestedArray)
	assert.True(t, ok)
	c, ok := cons.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 8, len(c.Elems))
	pendingN, ok := c.Elems[3].(proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(4), int64(pendingN))
}
