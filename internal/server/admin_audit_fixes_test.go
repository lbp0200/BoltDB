package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// adminExec 执行一条管理族命令并返回响应。
func adminExec(t *testing.T, h *Handler, state *connState, args ...string) proto.RESP {
	t.Helper()
	bargs := make([][]byte, len(args))
	for i, a := range args {
		bargs[i] = []byte(a)
	}
	return h.executeCommand(state, strings.ToUpper(args[0]), bargs[1:], "127.0.0.1:1")
}

func adminErr(t *testing.T, resp proto.RESP, want string) {
	t.Helper()
	err, ok := resp.(*proto.Error)
	if !ok {
		t.Fatalf("expected *proto.Error, got %#v", resp)
	}
	if !strings.Contains(string(*err), want) {
		t.Fatalf("want substring %q in %q", want, string(*err))
	}
}

// TestAdminAudit_CapLoweredArity 校验管理族 arity 文案统一为小写命令名
// （P-05 同族：Redis 用 'client'/'config'/'slowlog' 等小写）。
func TestAdminAudit_CapLoweredArity(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	for _, tc := range []struct {
		cmd  string
		args []string
		want string
	}{
		{"CLIENT", nil, "wrong number of arguments for 'client' command"},
		{"CONFIG", nil, "wrong number of arguments for 'config' command"},
		{"SLOWLOG", nil, "wrong number of arguments for 'slowlog' command"},
		{"MEMORY", nil, "wrong number of arguments for 'memory' command"},
		{"LATENCY", nil, "wrong number of arguments for 'latency' command"},
		{"MODULE", nil, "wrong number of arguments for 'module' command"},
		{"ECHO", nil, "wrong number of arguments for 'echo' command"},
		{"SELECT", nil, "wrong number of arguments for 'select' command"},
		{"DBSIZE", []string{"x"}, "wrong number of arguments for 'dbsize' command"},
		{"TIME", []string{"x"}, "wrong number of arguments for 'time' command"},
		{"WAIT", []string{"0"}, "wrong number of arguments for 'wait' command"},
		{"WAITAOF", []string{"0", "0"}, "wrong number of arguments for 'waitaof' command"},
	} {
		args := tc.args
		resp := adminExec(t, h, state, append([]string{tc.cmd}, args...)...)
		adminErr(t, resp, tc.want)
	}
}

// TestAdminAudit_UnknownSubcommandText 校验未知子命令统一为
// "ERR unknown subcommand '<x>'. Try <CONTAINER> HELP."（Redis 文案）。
func TestAdminAudit_UnknownSubcommandText(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	for _, tc := range []struct {
		cmd       string
		sub       string
		container string
	}{
		{"CLIENT", "bogus", "CLIENT"},
		{"CONFIG", "bogus", "CONFIG"},
		{"SLOWLOG", "bogus", "SLOWLOG"},
		{"MEMORY", "bogus", "MEMORY"},
		{"LATENCY", "bogus", "LATENCY"},
	} {
		resp := adminExec(t, h, state, tc.cmd, tc.sub)
		adminErr(t, resp, "unknown subcommand '"+tc.sub+"'. Try "+tc.container+" HELP.")
	}
}

// TestAdminAudit_ClientContainerArity 校验 CLIENT 子命令使用 client|<sub> 形式 arity。
func TestAdminAudit_ClientContainerArity(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	adminErr(t, adminExec(t, h, state, "CLIENT", "ID", "x"), "wrong number of arguments for 'client|id' command")
	adminErr(t, adminExec(t, h, state, "CLIENT", "SETNAME"), "wrong number of arguments for 'client|setname' command")
	adminErr(t, adminExec(t, h, state, "CLIENT", "PAUSE"), "wrong number of arguments for 'client|pause' command")
	adminErr(t, adminExec(t, h, state, "CLIENT", "NO-EVICT"), "wrong number of arguments for 'client|no-evict' command")
	adminErr(t, adminExec(t, h, state, "CLIENT", "SETINFO"), "wrong number of arguments for 'client|setinfo' command")
	adminErr(t, adminExec(t, h, state, "CLIENT", "UNBLOCK"), "wrong number of arguments for 'client|unblock' command")
	adminErr(t, adminExec(t, h, state, "CLIENT", "REPLY"), "wrong number of arguments for 'client|reply' command")
}

// TestAdminAudit_SetnameRules 校验 CLIENT SETNAME：无 128 长度上限，
// 但空格/换行/控制字符被拒。
func TestAdminAudit_SetnameRules(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	long := strings.Repeat("b", 200)
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CLIENT", "SETNAME", long))
	adminErr(t, adminExec(t, h, state, "CLIENT", "SETNAME", "has space"), "spaces, newlines or special characters")
	adminErr(t, adminExec(t, h, state, "CLIENT", "SETNAME", "has\nnewline"), "spaces, newlines or special characters")
}

// TestAdminAudit_PauseErrorSplit 校验 CLIENT PAUSE 区分负数与非法整数。
func TestAdminAudit_PauseErrorSplit(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	adminErr(t, adminExec(t, h, state, "CLIENT", "PAUSE", "-5"), "timeout is negative")
	adminErr(t, adminExec(t, h, state, "CLIENT", "PAUSE", "x"), "timeout is not an integer or out of range")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CLIENT", "PAUSE", "1000", "WRITE"))
	adminErr(t, adminExec(t, h, state, "CLIENT", "PAUSE", "1000", "BAD"), "syntax error")
}

// TestAdminAudit_UnblockNoClient 校验 CLIENT UNBLOCK 不存在客户端返回 0。
func TestAdminAudit_UnblockNoClient(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := adminExec(t, h, state, "CLIENT", "UNBLOCK", "999999")
	i, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*i))
}

// TestAdminAudit_KillNoClient 校验 CLIENT KILL 无匹配地址报 No such client。
func TestAdminAudit_KillNoClient(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	adminErr(t, adminExec(t, h, state, "CLIENT", "KILL", "1.2.3.4:5678"), "No such client")
	adminErr(t, adminExec(t, h, state, "CLIENT", "KILL", "ID", "999999"), "No such client")
}

// TestAdminAudit_CachingRequiresTracking 校验 CLIENT CACHING 需 OPTIN/OPTOUT 模式。
func TestAdminAudit_CachingRequiresTracking(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	adminErr(t, adminExec(t, h, state, "CLIENT", "CACHING", "YES"),
		"only when the client is in tracking mode with OPTIN or OPTOUT")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CLIENT", "TRACKING", "ON", "OPTIN"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CLIENT", "CACHING", "YES"))
}

// TestAdminAudit_GetredirSemantics 校验 GETREDIR 未开启 TRACKING 返回 -1。
func TestAdminAudit_GetredirSemantics(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := adminExec(t, h, state, "CLIENT", "GETREDIR")
	i, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(-1), int64(*i))
}

// TestAdminAudit_ConfigGetGlob 校验 CONFIG GET 使用 glob 匹配且区分大小写不敏感。
func TestAdminAudit_ConfigGetGlob(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := adminExec(t, h, state, "CONFIG", "GET", "maxmemory*")
	arr, ok := resp.(*proto.Array)
	if !ok {
		t.Fatalf("expected *proto.Array for CONFIG GET, got %#v", resp)
	}
	// maxmemory / maxmemory-resident / maxmemory-strict / maxmemory-clients /
	// maxmemory-policy / maxmemory-samples 均匹配（6 对 = 12 元素）。
	assert.Equal(t, 12, len(arr.Args))
	// 无匹配 → 空数组。
	resp = adminExec(t, h, state, "CONFIG", "GET", "nonexistent-param-xyz")
	arr2, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr2.Args))
}

// TestAdminAudit_ConfigSetValidations 校验 CONFIG SET 内存值/整数/未知参数文案。
func TestAdminAudit_ConfigSetValidations(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "x"),
		"argument must be a memory value")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "100mb"))
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "slowlog-max-len", "x"),
		"argument couldn't be parsed into an integer")
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "foo", "bar"),
		"Unknown option or number of arguments for CONFIG SET - 'foo'")
}

// TestAdminAudit_ConfigResetstatRewrite 校验 CONFIG RESETSTAT/REWRITE/HELP。
func TestAdminAudit_ConfigResetstatRewrite(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "RESETSTAT"))
	adminErr(t, adminExec(t, h, state, "CONFIG", "REWRITE"), "server is running without a config file")
	arr, ok := adminExec(t, h, state, "CONFIG", "HELP").(*proto.Array)
	assert.True(t, ok)
	assert.True(t, len(arr.Args) > 0)
}

// TestAdminAudit_SlowlogGetBound 校验 SLOWLOG GET count < -1 报特定文案。
func TestAdminAudit_SlowlogGetBound(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	adminErr(t, adminExec(t, h, state, "SLOWLOG", "GET", "-5"), "count should be greater than or equal to -1")
	// -1（全部）合法。
	arr, ok := adminExec(t, h, state, "SLOWLOG", "GET", "-1").(*proto.NestedArray)
	assert.True(t, ok)
	_ = arr
}

// TestAdminAudit_MemoryUsageArity 校验 MEMORY USAGE arity 用小写容器形式。
func TestAdminAudit_MemoryUsageArity(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	adminErr(t, adminExec(t, h, state, "MEMORY", "USAGE"), "wrong number of arguments for 'memory|usage' command")
}

// TestAdminAudit_TextReportsVerbatim 校验 INFO / CLIENT INFO / MEMORY DOCTOR 等
// 文本报告在 RESP3 为 verbatim string（=txt），RESP2 为 bulk string。
func TestAdminAudit_TextReportsVerbatim(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	// RESP2 bulk.
	state.respVersion = 2
	if _, ok := adminExec(t, h, state, "INFO").(*proto.BulkString); !ok {
		t.Fatal("INFO RESP2 should be BulkString")
	}
	if _, ok := adminExec(t, h, state, "MEMORY", "DOCTOR").(*proto.BulkString); !ok {
		t.Fatal("MEMORY DOCTOR RESP2 should be BulkString")
	}
	// RESP3 verbatim.
	state.respVersion = 3
	vs, ok := adminExec(t, h, state, "INFO").(*proto.VerbatimString)
	if !ok {
		t.Fatal("INFO RESP3 should be VerbatimString")
	}
	assert.Equal(t, "txt", vs.Encoding)
	vs2, ok := adminExec(t, h, state, "CLIENT", "INFO").(*proto.VerbatimString)
	if !ok {
		t.Fatal("CLIENT INFO RESP3 should be VerbatimString")
	}
	assert.Equal(t, "txt", vs2.Encoding)
	state.respVersion = 2
}

// TestAdminAudit_BGREWRITEAOFStarted 校验 BGREWRITEAOF 与 Redis 一致返回 started。
func TestAdminAudit_BGREWRITEAOFStarted(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	ss, ok := adminExec(t, h, state, "BGREWRITEAOF").(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "Background append only file rewriting started", string(*ss))
}

// TestAdminAudit_CommandInfoAll 校验 COMMAND INFO（无参）返回全部命令、
// COMMAND COUNT 带参报 command|count arity。
func TestAdminAudit_CommandInfoAll(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	na, ok := adminExec(t, h, state, "COMMAND", "INFO").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, len(commandRegistry), len(na.Elems))

	adminErr(t, adminExec(t, h, state, "COMMAND", "COUNT", "x"),
		"wrong number of arguments for 'command|count' command")
	adminErr(t, adminExec(t, h, state, "COMMAND", "BOGUS"),
		"unknown subcommand 'BOGUS'. Try COMMAND HELP.")
}

// TestAdminAudit_AclSubcommands 校验新增 ACL 只读子命令的形状。
func TestAdminAudit_AclSubcommands(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	// GENPASS 默认 64 hex 字符（256 位）。
	bs, ok := adminExec(t, h, state, "ACL", "GENPASS").(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, 64, len(*bs))
	// GENPASS 32 → 8 个 hex 字符。
	bs2, ok := adminExec(t, h, state, "ACL", "GENPASS", "32").(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, 8, len(*bs2))
	adminErr(t, adminExec(t, h, state, "ACL", "GENPASS", "x"), "value is not an integer or out of range")

	// GETUSER default → 平铺 field/value；不存在用户 → nil bulk。
	gu, ok := adminExec(t, h, state, "ACL", "GETUSER", "default").(*proto.NestedArray)
	assert.True(t, ok)
	assert.True(t, len(gu.Elems) > 0)
	shapeIsNilBulk(t, adminExec(t, h, state, "ACL", "GETUSER", "noexist"))

	// CAT 无参 → 类别列表；未知类别 → 报错。
	cat, ok := adminExec(t, h, state, "ACL", "CAT").(*proto.Array)
	assert.True(t, ok)
	assert.True(t, len(cat.Args) > 0)
	adminErr(t, adminExec(t, h, state, "ACL", "CAT", "badcat"), "Unknown category 'badcat'")

	// LOG 空 / RESET。
	logArr, ok := adminExec(t, h, state, "ACL", "LOG").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(logArr.Args))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "ACL", "LOG", "RESET"))

	// SAVE/LOAD → not-configured 错误。
	adminErr(t, adminExec(t, h, state, "ACL", "SAVE"), "not configured to use an ACL file")
	// WHOAMI 带参 → acl|whoami arity。
	adminErr(t, adminExec(t, h, state, "ACL", "WHOAMI", "x"), "wrong number of arguments for 'acl|whoami' command")
}

// TestAdminAudit_SelectRange 校验 SELECT 越界与非法整数文案。
func TestAdminAudit_SelectRange(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "SELECT", "0"))
	adminErr(t, adminExec(t, h, state, "SELECT", "100"), "DB index is out of range")
	adminErr(t, adminExec(t, h, state, "SELECT", "x"), "value is not an integer or out of range")
}
