package server

// transaction_audit_fixes_test.go — 事务/队列命令审核报告
// （docs/audits/tx-code-audit-2026-12-21.md）修复项的回归守卫。

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func txExec(t *testing.T, handler *Handler, state *connState, cmd string, args ...string) proto.RESP {
	t.Helper()
	return stringAuditExec(t, handler, state, cmd, args...)
}

func txQueued(t *testing.T, resp proto.RESP) {
	t.Helper()
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "QUEUED", string(*ss))
}

func txErr(t *testing.T, resp proto.RESP) string {
	t.Helper()
	e, ok := resp.(*proto.Error)
	assert.True(t, ok)
	return string(*e)
}

// TestTxAudit_ArityLowercase 守卫 T-07/T-08：MULTI/EXEC/DISCARD/WATCH/UNWATCH arity 与文案。
func TestTxAudit_ArityLowercase(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, "ERR wrong number of arguments for 'multi' command", txErr(t, txExec(t, handler, state, "MULTI", "x")))
	assert.Equal(t, "ERR EXEC without MULTI", txErr(t, txExec(t, handler, state, "EXEC")))
	assert.Equal(t, "ERR DISCARD without MULTI", txErr(t, txExec(t, handler, state, "DISCARD")))
	assert.Equal(t, "ERR wrong number of arguments for 'watch' command", txErr(t, txExec(t, handler, state, "WATCH")))
	assert.Equal(t, "ERR wrong number of arguments for 'unwatch' command", txErr(t, txExec(t, handler, state, "UNWATCH", "x")))

	// 事务内 DISCARD 带参 → arity；EXEC 带参 → EXECABORT。
	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	assert.Equal(t, "ERR wrong number of arguments for 'discard' command", txErr(t, txExec(t, handler, state, "DISCARD", "x")))
	// 上一个 DISCARD arity 错误不退出事务（Redis 中文错误在入队前拦截），这里仍 inTransaction。
	assert.Equal(t, "EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command",
		txErr(t, txExec(t, handler, state, "EXEC", "x")))
	// EXECABORT 已退出事务。
	assert.Equal(t, "ERR EXEC without MULTI", txErr(t, txExec(t, handler, state, "EXEC")))
}

// TestTxAudit_ArbitraryCommands 守卫 T-01：事务内支持所有命令（不再是 mini-dispatcher）。
func TestTxAudit_ArbitraryCommands(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "XADD", "xs", "1-1", "f", "v"))
	txQueued(t, txExec(t, handler, state, "ZADD", "zs", "1", "a", "2", "b"))
	txQueued(t, txExec(t, handler, state, "ZRANGE", "zs", "0", "-1", "WITHSCORES"))
	txQueued(t, txExec(t, handler, state, "HSET", "h", "f1", "v1", "f2", "v2"))
	txQueued(t, txExec(t, handler, state, "GETDEL", "gk"))
	txQueued(t, txExec(t, handler, state, "INCRBYFLOAT", "fl", "1.5"))
	txQueued(t, txExec(t, handler, state, "SMISMEMBER", "st", "a"))
	txQueued(t, txExec(t, handler, state, "PFADD", "hll", "a", "b"))
	txQueued(t, txExec(t, handler, state, "OBJECT", "ENCODING", "xs"))
	resp := txExec(t, handler, state, "EXEC")
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 9, len(arr.Elems))
	// 无 "not supported in transaction" 错误
	for i, e := range arr.Elems {
		if er, isErr := e.(*proto.Error); isErr {
			t.Fatalf("elem %d unexpected error: %s", i, string(*er))
		}
	}
	// XADD 返回 id
	id, ok := arr.Elems[0].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "1-1", string(*id))
	// INCRBYFLOAT 返回 1.5
	fl, ok := arr.Elems[5].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "1.5", string(*fl))
}

// TestTxAudit_QueueArityErrorAborts 守卫 T-02：入队 arity 错误 → EXECABORT，事务整体丢弃。
func TestTxAudit_QueueArityErrorAborts(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	// SET 缺参数 → 入队即报错，不 QUEUED。
	assert.Equal(t, "ERR wrong number of arguments for 'set' command", txErr(t, txExec(t, handler, state, "SET", "k")))
	// 后续合法命令仍入队。
	txQueued(t, txExec(t, handler, state, "SET", "k", "v"))
	// EXEC → EXECABORT，事务整体丢弃（SET k v 不得执行）。
	assert.Equal(t, "EXECABORT Transaction discarded because of previous errors.", txErr(t, txExec(t, handler, state, "EXEC")))
	// 确认 SET k v 未执行。
	getResp := txExec(t, handler, state, "GET", "k")
	bs, ok := getResp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, bs == nil || *bs == nil)
}

// TestTxAudit_QueueUnknownCommandAborts 守卫 T-02/T-03：未知命令入队报错 + EXECABORT。
func TestTxAudit_QueueUnknownCommandAborts(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	errMsg := txErr(t, txExec(t, handler, state, "FOOCMD", "a", "b"))
	assert.True(t, strings.HasPrefix(errMsg, "ERR unknown command 'FOOCMD', with args beginning with: 'a' 'b' "))
	assert.Equal(t, "EXECABORT Transaction discarded because of previous errors.", txErr(t, txExec(t, handler, state, "EXEC")))
	// EXECABORT 后事务已退出。
	assert.Equal(t, "ERR EXEC without MULTI", txErr(t, txExec(t, handler, state, "EXEC")))
}

// TestTxAudit_WatchInsideMultiForbidden 守卫 T-04：MULTI 内禁止 WATCH。
func TestTxAudit_WatchInsideMultiForbidden(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	assert.Equal(t, "ERR WATCH inside MULTI is not allowed", txErr(t, txExec(t, handler, state, "WATCH", "k")))
	assert.Equal(t, proto.OK, txExec(t, handler, state, "DISCARD"))

	// 先入队再 WATCH 同样禁止。
	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "GET", "k"))
	assert.Equal(t, "ERR WATCH inside MULTI is not allowed", txErr(t, txExec(t, handler, state, "WATCH", "k")))
	assert.Equal(t, proto.OK, txExec(t, handler, state, "DISCARD"))
}

// TestTxAudit_UnwatchAndPingQueued 守卫 T-05/T-06：UNWATCH/PING 在事务内入队而非立即执行。
func TestTxAudit_UnwatchAndPingQueued(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "PING"))
	txQueued(t, txExec(t, handler, state, "UNWATCH"))
	txQueued(t, txExec(t, handler, state, "GET", "nokey"))
	resp := txExec(t, handler, state, "EXEC")
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(arr.Elems))
	// PING → PONG
	pong, ok := arr.Elems[0].(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "PONG", string(*pong))
	// UNWATCH → OK
	unw, ok := arr.Elems[1].(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "OK", string(*unw))
}

// TestTxAudit_NestedMulti 守卫 T-07：嵌套 MULTI 报错。
func TestTxAudit_NestedMulti(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	assert.Equal(t, "ERR MULTI calls can not be nested", txErr(t, txExec(t, handler, state, "MULTI")))
	assert.Equal(t, proto.OK, txExec(t, handler, state, "DISCARD"))
}

// TestTxAudit_ExecClearsWatch 守卫 T-03：EXEC 后清除 WATCH/dirty，后续事务不受残留影响。
func TestTxAudit_ExecClearsWatch(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// 本连接 WATCH + 另一连接写入使 dirty。
	txExec(t, handler, state, "SET", "wk", "0")
	assert.Equal(t, proto.OK, txExec(t, handler, state, "WATCH", "wk"))
	// 另一连接（同一 handler 的第二个 connState）SET wk → 对所有 watcher 标脏。
	state2 := &connState{respVersion: 2}
	txExec(t, handler, state2, "SET", "wk", "1")

	// 第一次 EXEC abort（wk 脏）。
	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "GET", "wk"))
	abortResp := txExec(t, handler, state, "EXEC")
	assert.True(t, abortResp == proto.NilArray{})

	// 第二次 EXEC 应正常（abort 已清 dirty/watch）。
	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "GET", "wk"))
	okResp := txExec(t, handler, state, "EXEC")
	arr, ok := okResp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))
}

// TestTxAudit_BlockingNonBlockingInExec 守卫 T-12：事务内 BLPOP 非阻塞。
func TestTxAudit_BlockingNonBlockingInExec(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.ctx = t.Context()

	// 空 list BLPOP → 立即回空，不阻塞。
	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "BLPOP", "nokey", "0"))
	resp := txExec(t, handler, state, "EXEC")
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))
	assert.True(t, arr.Elems[0] == proto.NilArray{})

	// 同事务先 RPUSH 再 BLPOP → 能取到（同事务写入可见）。
	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "RPUSH", "bl", "z"))
	txQueued(t, txExec(t, handler, state, "BLPOP", "bl", "0"))
	resp2 := txExec(t, handler, state, "EXEC")
	arr2, ok := resp2.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr2.Elems))
	popRes, ok := arr2.Elems[1].(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(popRes.Args))
	assert.Equal(t, "z", string(popRes.Args[1]))
}

// TestTxAudit_XReadBlockNonBlockingInExec 守卫 T-12：事务内 XREAD BLOCK 非阻塞。
func TestTxAudit_XReadBlockNonBlockingInExec(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.ctx = t.Context()

	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "XREAD", "BLOCK", "0", "STREAMS", "nokey", "$"))
	resp := txExec(t, handler, state, "EXEC")
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))
	// 无数据 → nil 数组（不阻塞）
	assert.True(t, arr.Elems[0] == proto.NilArray{})
}

// TestTxAudit_DELNoopNotDirty 守卫 T-14：DEL 不存在的键不使其他连接 WATCH abort。
func TestTxAudit_DELNoopNotDirty(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.OK, txExec(t, handler, state, "WATCH", "ghost"))
	// 另一连接 DEL 不存在的 ghost（no-op）。
	state2 := &connState{respVersion: 2}
	txExec(t, handler, state2, "DEL", "ghost")

	assert.Equal(t, proto.OK, txExec(t, handler, state, "MULTI"))
	txQueued(t, txExec(t, handler, state, "GET", "ghost"))
	resp := txExec(t, handler, state, "EXEC")
	_, ok := resp.(*proto.NestedArray)
	assert.True(t, ok) // 未 abort
}
