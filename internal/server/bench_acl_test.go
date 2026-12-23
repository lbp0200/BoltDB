package server

import (
	"testing"
)

// BenchmarkACLGate_DefaultUser 衡量默认（全放行）用户每命令的 ACL 门禁开销：
// checkAuthentication 的 principal 解析 + authorizeCommand 的 Unrestricted 快路径。
// 与 BenchmarkExecuteCommand_SET/GET（旧提交即存在，可跨提交对比）相除即得
// 门禁占整命令开销的比例。
func BenchmarkACLGate_DefaultUser(b *testing.B) {
	handler, state := setupBenchmarkHandler(b)
	defer handler.Db.Close()
	args := [][]byte{[]byte("key"), []byte("value")}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if resp := handler.authorizeCommand(state, "SET", args); resp != nil {
			b.Fatalf("default user denied: %v", resp)
		}
	}
}

// BenchmarkACLGate_CheckAuth 衡量认证检查（currentUser/自动登录解析）单独开销。
func BenchmarkACLGate_CheckAuth(b *testing.B) {
	handler, state := setupBenchmarkHandler(b)
	defer handler.Db.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if resp := handler.checkAuthentication(state, "SET"); resp != nil {
			b.Fatalf("checkAuthentication denied: %v", resp)
		}
	}
}

// BenchmarkACLGate_RestrictedUser 衡量受限用户的门禁开销（key 提取 + 模式匹配，
// 非 Unrestricted 快路径）。
func BenchmarkACLGate_RestrictedUser(b *testing.B) {
	handler, state := setupBenchmarkHandler(b)
	defer handler.Db.Close()
	if err := handler.ensureACL().SetUser("bench", []string{"on", ">pw", "+set", "~app:*"}); err != nil {
		b.Fatalf("SetUser: %v", err)
	}
	state.mu.Lock()
	state.principal = "bench"
	state.mu.Unlock()
	args := [][]byte{[]byte("app:1"), []byte("value")}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if resp := handler.authorizeCommand(state, "SET", args); resp != nil {
			b.Fatalf("restricted user denied: %v", resp)
		}
	}
}
