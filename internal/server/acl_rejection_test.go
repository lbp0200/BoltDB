package server

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
)

func aclTestSimple(t *testing.T, resp proto.RESP, want string) {
	t.Helper()
	ss, ok := resp.(*proto.SimpleString)
	if !ok || string(*ss) != want {
		t.Fatalf("want simple string %q, got %#v", want, resp)
	}
}

// TestACLSyntaxPrecedenceBeforeAuthAndACL 验证 Redis processCommand 早期阶段：
// 未知命令与 arity（含容器子命令 leaf）校验先于认证（NOAUTH）与 ACL（NOPERM）。
func TestACLSyntaxPrecedenceBeforeAuthAndACL(t *testing.T) {
	t.Parallel()
	h := newACLTestHandler(t, "", []string{
		"user default off",
		"user admin on >adminpw +@all ~* &*",
		"user ro on >pw +get ~a:*",
	})
	defer h.Db.Close()
	admin := aclTestAuth(t, h, "admin", "adminpw")

	// 未认证连接：语法错误先于 NOAUTH。
	unauth := &connState{clientInfo: &ClientInfo{ID: 1, Addr: "127.0.0.1:1"}}
	aclTestErrContains(t, aclTestExec(t, h, unauth, "BOGUSCMD", "x"), "ERR unknown command 'BOGUSCMD'")
	aclTestErrContains(t, aclTestExec(t, h, unauth, "DEL"), "ERR wrong number of arguments for 'del' command")
	aclTestErrContains(t, aclTestExec(t, h, unauth, "ACL", "SETUSER"), "wrong number of arguments for 'acl|setuser'")
	aclTestErrContains(t, aclTestExec(t, h, unauth, "CLUSTER", "MYID", "x"), "wrong number of arguments for 'cluster|myid'")
	// 参数合法的命令才暴露 NOAUTH。
	aclTestErrContains(t, aclTestExec(t, h, unauth, "GET", "k"), "NOAUTH")

	// 已认证但无权限用户：语法错误先于 NOPERM。
	ro := aclTestAuth(t, h, "ro", "pw")
	aclTestErrContains(t, aclTestExec(t, h, ro, "DEL"), "ERR wrong number of arguments for 'del' command")
	aclTestErrContains(t, aclTestExec(t, h, ro, "ACL", "SETUSER"), "wrong number of arguments for 'acl|setuser'")
	aclTestErrContains(t, aclTestExec(t, h, ro, "CONFIG", "GET"), "wrong number of arguments for 'config|get'")
	// 语法合法才暴露 NOPERM。
	aclTestErrContains(t, aclTestExec(t, h, ro, "SET", "k", "v"), "NOPERM")

	// 未知子命令仍由 handler 报告（不被语法门禁改写）。
	aclTestErrContains(t, aclTestExec(t, h, admin, "ACL", "BOGUS"), "unknown subcommand 'BOGUS'")
}

// TestACLTransactionRejectionSemantics 对齐 Redis rejectCommand/execCommandAbort：
// 事务期间任何预执行拒绝都置 dirty exec；EXEC 被拒绝时丢弃事务并返回
// EXECABORT "because of: <原错误>"。
func TestACLTransactionRejectionSemantics(t *testing.T) {
	t.Parallel()
	h := newACLTestHandler(t, "", []string{
		"user default off",
		"user admin on >adminpw +@all ~* &*",
		"user ro on >pw +get +multi +exec +watch ~a:*",
		"user nodisc on >pw +get +multi +exec +watch ~a:*",
		"user noexec on >pw +get +multi +watch ~a:*",
	})
	defer h.Db.Close()
	_ = aclTestAuth(t, h, "admin", "adminpw")

	// MULTI 中 WATCH 越权 key（NOPERM）→ 置 dirty → EXEC 返回 EXECABORT。
	ro := aclTestAuth(t, h, "ro", "pw")
	aclTestOK(aclTestExec(t, h, ro, "MULTI"))
	aclTestErrContains(t, aclTestExec(t, h, ro, "WATCH", "other"), "NOPERM No permissions to access a key")
	aclTestSimple(t, aclTestExec(t, h, ro, "GET", "a:1"), "QUEUED")
	aclTestErrContains(t, aclTestExec(t, h, ro, "EXEC"), "EXECABORT Transaction discarded because of previous errors.")

	// MULTI 中 DISCARD 无权限（NOPERM）→ 置 dirty → EXEC 返回 EXECABORT。
	nodisc := aclTestAuth(t, h, "nodisc", "pw")
	aclTestOK(aclTestExec(t, h, nodisc, "MULTI"))
	aclTestErrContains(t, aclTestExec(t, h, nodisc, "DISCARD"), "no permissions to run the 'discard' command")
	aclTestErrContains(t, aclTestExec(t, h, nodisc, "EXEC"), "EXECABORT Transaction discarded because of previous errors.")

	// MULTI 中 WATCH 合法 key 但报 "WATCH inside MULTI"（非 ACL 拒绝）→ 不置 dirty。
	aclTestOK(aclTestExec(t, h, nodisc, "MULTI"))
	aclTestErrContains(t, aclTestExec(t, h, nodisc, "WATCH", "a:1"), "WATCH inside MULTI is not allowed")
	aclTestSimple(t, aclTestExec(t, h, nodisc, "GET", "a:1"), "QUEUED")
	if _, ok := aclTestExec(t, h, nodisc, "EXEC").(*proto.NestedArray); !ok {
		t.Fatalf("EXEC after allowed-key WATCH error should execute")
	}

	// EXEC 被 ACL 拒绝：丢弃事务 + EXECABORT "because of: NOPERM ... 'exec'"。
	noexec := aclTestAuth(t, h, "noexec", "pw")
	aclTestOK(aclTestExec(t, h, noexec, "MULTI"))
	aclTestSimple(t, aclTestExec(t, h, noexec, "GET", "a:1"), "QUEUED")
	aclTestErrContains(
		t,
		aclTestExec(t, h, noexec, "EXEC"),
		"EXECABORT Transaction discarded because of: NOPERM User noexec has no permissions to run the 'exec' command",
	)
	// 事务已被丢弃：下一个 MULTI 不应报嵌套错误。
	aclTestOK(aclTestExec(t, h, noexec, "MULTI"))
	aclTestOK(aclTestExec(t, h, noexec, "DISCARD"))

	// EXEC 在 MULTI 外被 ACL 拒绝：同样 EXECABORT "because of: NOPERM..."（Redis 行为）。
	aclTestErrContains(
		t,
		aclTestExec(t, h, noexec, "EXEC"),
		"EXECABORT Transaction discarded because of: NOPERM User noexec has no permissions to run the 'exec' command",
	)

	// EXEC 带多余参数：无论是否在 MULTI 中都回 EXECABORT "because of: arity"。
	aclTestErrContains(
		t,
		aclTestExec(t, h, ro, "EXEC", "x"),
		"EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command",
	)

	// 嵌套 MULTI 错误不置 dirty。
	aclTestOK(aclTestExec(t, h, ro, "MULTI"))
	aclTestErrContains(t, aclTestExec(t, h, ro, "MULTI"), "MULTI calls can not be nested")
	aclTestSimple(t, aclTestExec(t, h, ro, "GET", "a:1"), "QUEUED")
	if _, ok := aclTestExec(t, h, ro, "EXEC").(*proto.NestedArray); !ok {
		t.Fatalf("EXEC after nested MULTI error should execute")
	}
}
