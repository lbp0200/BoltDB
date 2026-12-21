package server

// pubsub_audit_fixes_test.go — Pub/Sub 审核报告（server 层）回归守卫。

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

func psSetup(t *testing.T) (*Handler, *connState) {
	t.Helper()
	handler, state := setupTestHandler(t)
	handler.PubSub = store.NewPubSubManager()
	return handler, state
}

// psFrame 展开一帧订阅/退订确认，返回 (kind, name, count)。nameNil 表示 nil bulk。
func psFrame(t *testing.T, resp proto.RESP, idx int) (string, string, bool, int64) {
	t.Helper()
	mr, ok := resp.(*MultiResponse)
	assert.True(t, ok)
	assert.True(t, idx < len(mr.Responses))
	na, ok := mr.Responses[idx].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(na.Elems))
	kind := string(*na.Elems[0].(*proto.BulkString))
	var name string
	nameNil := false
	switch nb := na.Elems[1].(type) {
	case *proto.BulkString:
		if nb == nil || *nb == nil {
			nameNil = true
		} else {
			name = string(*nb)
		}
	case nil:
		nameNil = true
	}
	count := int64(*na.Elems[2].(*proto.Integer))
	return kind, name, nameNil, count
}

// TestPubSubAudit_ArityLowercase 守卫 P-05：PUBLISH/SPUBLISH/SUBSCRIBE 等 arity 小写，
// 且 PUBLISH/SPUBLISH 精确 2 个参数（多余参数报错）。
func TestPubSubAudit_ArityLowercase(t *testing.T) {
	t.Parallel()
	handler, state := psSetup(t)
	defer handler.Db.Close()

	for _, c := range []struct {
		cmd  string
		args []string
		want string
	}{
		{"PUBLISH", nil, "publish"},
		{"PUBLISH", []string{"c"}, "publish"},
		{"PUBLISH", []string{"c", "m", "x"}, "publish"},
		{"SPUBLISH", []string{"c", "m", "x"}, "spublish"},
		{"SUBSCRIBE", nil, "subscribe"},
		{"PSUBSCRIBE", nil, "psubscribe"},
		{"SSUBSCRIBE", nil, "ssubscribe"},
		{"PUBSUB", nil, "pubsub"},
	} {
		args := make([][]byte, len(c.args))
		for i, a := range c.args {
			args[i] = []byte(a)
		}
		resp := handler.executeCommand(state, c.cmd, args, "127.0.0.1:1")
		assert.Equal(t, "ERR wrong number of arguments for '"+c.want+"' command", hllErr(t, resp))
	}
}

// TestPubSubAudit_PubsubSubcommands 守卫 P-06：PUBSUB 子命令 arity/类型/错误文案。
func TestPubSubAudit_PubsubSubcommands(t *testing.T) {
	t.Parallel()
	handler, state := psSetup(t)
	defer handler.Db.Close()

	// NUMSUB 无参数 → 空数组（非 arity 错误）。
	resp := stringAuditExec(t, handler, state, "PUBSUB", "NUMSUB")
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 0, len(na.Elems))

	// NUMSUB 计数是 Integer 而非 BulkString。
	sub := ensureSubscriber(state, "127.0.0.1:1")
	handler.PubSub.SubscribeCounted(sub, "a")
	resp = stringAuditExec(t, handler, state, "PUBSUB", "NUMSUB", "a", "none")
	na = resp.(*proto.NestedArray)
	assert.Equal(t, 4, len(na.Elems))
	assert.Equal(t, int64(1), int64(*na.Elems[1].(*proto.Integer)))
	assert.Equal(t, int64(0), int64(*na.Elems[3].(*proto.Integer)))

	// SHARDNUMSUB 独立计数。
	handler.PubSub.SSubscribeCounted(sub, "a")
	resp = stringAuditExec(t, handler, state, "PUBSUB", "SHARDNUMSUB", "a")
	na = resp.(*proto.NestedArray)
	assert.Equal(t, int64(1), int64(*na.Elems[1].(*proto.Integer)))
	// 普通 NUMSUB 不受分片订阅影响（仍是 1，不是 2）。
	resp = stringAuditExec(t, handler, state, "PUBSUB", "NUMSUB", "a")
	na = resp.(*proto.NestedArray)
	assert.Equal(t, int64(1), int64(*na.Elems[1].(*proto.Integer)))

	// NUMPAT 多参数 → pubsub|numpat arity。
	assert.Equal(t, "ERR wrong number of arguments for 'pubsub|numpat' command",
		hllErr(t, stringAuditExec(t, handler, state, "PUBSUB", "NUMPAT", "x")))
	// CHANNELS 多参数 → unknown subcommand or wrong arity 文案。
	assert.Equal(t, "ERR unknown subcommand or wrong number of arguments for 'CHANNELS'. Try PUBSUB HELP.",
		hllErr(t, stringAuditExec(t, handler, state, "PUBSUB", "CHANNELS", "a", "b")))
	// 未知子命令 → Try PUBSUB HELP 文案。
	assert.Equal(t, "ERR unknown subcommand 'NOPE'. Try PUBSUB HELP.",
		hllErr(t, stringAuditExec(t, handler, state, "PUBSUB", "NOPE")))
}

// TestPubSubAudit_ChannelsEmptyPattern 守卫 P-07：PUBSUB CHANNELS "" 不匹配任何频道。
func TestPubSubAudit_ChannelsEmptyPattern(t *testing.T) {
	t.Parallel()
	handler, state := psSetup(t)
	defer handler.Db.Close()
	sub := ensureSubscriber(state, "127.0.0.1:1")
	handler.PubSub.SubscribeCounted(sub, "a", "b")

	arr, ok := stringAuditExec(t, handler, state, "PUBSUB", "CHANNELS", "").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))
	// 默认 "*" 返回全部。
	arr = stringAuditExec(t, handler, state, "PUBSUB", "CHANNELS").(*proto.Array)
	assert.Equal(t, 2, len(arr.Args))
}

// TestPubSubAudit_ConfirmCounts 守卫 P-01/P-02：确认帧逐参数计数与双计数器。
func TestPubSubAudit_ConfirmCounts(t *testing.T) {
	t.Parallel()
	handler, state := psSetup(t)
	defer handler.Db.Close()
	state.respVersion = 2

	resp := stringAuditExec(t, handler, state, "SUBSCRIBE", "a", "b")
	_, _, _, c0 := psFrame(t, resp, 0)
	_, _, _, c1 := psFrame(t, resp, 1)
	assert.Equal(t, int64(1), c0)
	assert.Equal(t, int64(2), c1)

	resp = stringAuditExec(t, handler, state, "PSUBSCRIBE", "x*")
	_, _, _, c := psFrame(t, resp, 0)
	assert.Equal(t, int64(3), c) // 频道2 + 模式1

	// 分片确认帧计数独立（从 1 开始）。
	resp = stringAuditExec(t, handler, state, "SSUBSCRIBE", "s")
	_, _, _, c = psFrame(t, resp, 0)
	assert.Equal(t, int64(1), c)

	// 普通退订计数 = 频道+模式（不含分片）。
	resp = stringAuditExec(t, handler, state, "UNSUBSCRIBE", "a")
	_, _, _, c = psFrame(t, resp, 0)
	assert.Equal(t, int64(2), c) // b + x*
}

// TestPubSubAudit_RESP2Restricted 守卫 P-08：RESP2 活跃订阅受限模式的命令与文案。
func TestPubSubAudit_RESP2Restricted(t *testing.T) {
	t.Parallel()
	handler, state := psSetup(t)
	defer handler.Db.Close()
	state.respVersion = 2
	sub := ensureSubscriber(state, "127.0.0.1:1")
	handler.PubSub.SubscribeCounted(sub, "a")

	get := &proto.Array{Args: [][]byte{[]byte("GET"), []byte("x")}}
	assert.Equal(t,
		"ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
		hllErr(t, handler.processPubSubCommand(state, get, "127.0.0.1:1")))

	// PING → 数组 [pong, ""] / [pong, msg]。
	ping := &proto.Array{Args: [][]byte{[]byte("PING")}}
	na, ok := handler.processPubSubCommand(state, ping, "127.0.0.1:1").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))
	assert.Equal(t, "pong", string(*na.Elems[0].(*proto.BulkString)))

	// 未知命令 → 标准 unknown command（非受限文案）。
	nope := &proto.Array{Args: [][]byte{[]byte("NOPE")}}
	assert.Equal(t, "ERR unknown command 'NOPE', with args beginning with: ",
		hllErr(t, handler.processPubSubCommand(state, nope, "127.0.0.1:1")))
}

// TestPubSubAudit_UnsubExitMode 守卫 P-09：RESP2 退订到 0 后恢复普通命令处理。
func TestPubSubAudit_UnsubExitMode(t *testing.T) {
	t.Parallel()
	handler, state := psSetup(t)
	defer handler.Db.Close()
	state.respVersion = 2
	sub := ensureSubscriber(state, "127.0.0.1:1")
	handler.PubSub.SubscribeCounted(sub, "only")

	// 活跃订阅时受限。
	get := &proto.Array{Args: [][]byte{[]byte("GET"), []byte("x")}}
	_, isErr := handler.processPubSubCommand(state, get, "127.0.0.1:1").(*proto.Error)
	assert.True(t, isErr)

	// 退订到 0。
	unsub := &proto.Array{Args: [][]byte{[]byte("UNSUBSCRIBE"), []byte("only")}}
	resp := handler.processPubSubCommand(state, unsub, "127.0.0.1:1")
	_, _, _, c := psFrame(t, resp, 0)
	assert.Equal(t, int64(0), c)

	// 退订到 0 后 GET 走完整分发（返回 nil bulk 而非受限错误）。
	getResp := handler.processPubSubCommand(state, get, "127.0.0.1:1")
	_, isBulk := getResp.(*proto.BulkString)
	assert.True(t, isBulk)
}

// TestPubSubAudit_NormalPing 守卫 P-10：普通（非受限）PING 形态与 arity。
func TestPubSubAudit_NormalPing(t *testing.T) {
	t.Parallel()
	handler, state := psSetup(t)
	defer handler.Db.Close()

	assert.Equal(t, proto.SimpleString("PONG"), *stringAuditExec(t, handler, state, "PING").(*proto.SimpleString))
	bs := stringAuditExec(t, handler, state, "PING", "hello").(*proto.BulkString)
	assert.Equal(t, "hello", string(*bs))
	assert.Equal(t, "ERR wrong number of arguments for 'ping' command",
		hllErr(t, stringAuditExec(t, handler, state, "PING", "a", "b")))
}

// TestPubSubAudit_ClientListFlagsAfterUnsub 守卫：subscriber 虽保留在连接上，
// 但退订到 0 后 CLIENT LIST 不再标记 Pub/Sub 模式（flags=N，且不计入 pubsub 客户端数）。
func TestPubSubAudit_ClientListFlagsAfterUnsub(t *testing.T) {
	t.Parallel()
	sub := store.NewSubscriber("s")
	state := &connState{subscriber: sub}
	handler := setupHandlerWithConns(t, []*connState{state})
	defer handler.Db.Close()

	// 活跃订阅 → flags=P 且计入。
	sub.Channels["c"] = true
	bs := handler.clientListRESP(nil).(*proto.BulkString)
	assert.True(t, strings.Contains(string(*bs), "flags=P"))
	assert.Equal(t, 1, handler.PubSubClientCount())

	// 退订到 0（subscriber 仍保留）→ flags=N 且不计入。
	delete(sub.Channels, "c")
	bs = handler.clientListRESP(nil).(*proto.BulkString)
	assert.True(t, strings.Contains(string(*bs), "flags=N"))
	assert.Equal(t, 0, handler.PubSubClientCount())
}
