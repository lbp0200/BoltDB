package server

import (
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
)

// TestLuaRedisAPI 覆盖 redis.sha1hex/error_reply/status_reply/log/LOG_*。
func TestLuaRedisAPI(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	if b, ok := luaExec(t, h, state, "EVAL", `return redis.sha1hex("foo")`, "0").(*proto.BulkString); !ok ||
		string(*b) != "0beec7b5ea3f0fdbc95d0dd47f3c5bc275da8a33" {
		t.Fatal("redis.sha1hex(foo) mismatch")
	}
	luaErrContains(t, h, state, "my error", "EVAL", `return redis.error_reply("my error")`, "0")
	if s, ok := luaExec(t, h, state, "EVAL", `return redis.status_reply("my ok")`, "0").(*proto.SimpleString); !ok || string(*s) != "my ok" {
		t.Fatal("redis.status_reply should be SimpleString")
	}
	// error_reply 的 .err 自动加 ERR 前缀；status_reply 的 .ok 原样。
	if b, ok := luaExec(t, h, state, "EVAL", `local r=redis.error_reply("x"); return r.err`, "0").(*proto.BulkString); !ok || string(*b) != "ERR x" {
		t.Fatal("error_reply.err should be 'ERR x'")
	}
	if b, ok := luaExec(t, h, state, "EVAL", `local r=redis.status_reply("x"); return r.ok`, "0").(*proto.BulkString); !ok || string(*b) != "x" {
		t.Fatal("status_reply.ok should be 'x'")
	}
	elems := vecArray(t, luaExec(t, h, state, "EVAL",
		`return {redis.LOG_DEBUG,redis.LOG_VERBOSE,redis.LOG_NOTICE,redis.LOG_WARNING}`, "0"))
	if len(elems) != 4 || vecBulk(elems[0]) != "0" || vecBulk(elems[3]) != "3" {
		t.Fatalf("LOG_* constants: %#v", elems)
	}
	if n, ok := luaExec(t, h, state, "EVAL", `redis.log(redis.LOG_WARNING, "test") return 1`, "0").(*proto.Integer); !ok || int64(*n) != 1 {
		t.Fatal("redis.log should work")
	}
}

// TestLuaFunction 覆盖 FUNCTION LOAD/LIST/DELETE/FLUSH + FCALL/FCALL_RO。
func TestLuaFunction(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	lib := "#!lua name=mylib\nredis.register_function(\"myfunc\", function(keys,args) return 42 end)"
	if s, ok := luaExec(t, h, state, "FUNCTION", "LOAD", lib).(*proto.SimpleString); !ok || string(*s) != "mylib" {
		t.Fatal("FUNCTION LOAD should return lib name")
	}
	if n, ok := luaExec(t, h, state, "FCALL", "myfunc", "0").(*proto.Integer); !ok || int64(*n) != 42 {
		t.Fatal("FCALL myfunc should return 42")
	}
	// 重复 LOAD 同名库报错；REPLACE 覆盖。
	luaErrContains(t, h, state, "already exists", "FUNCTION", "LOAD", lib)
	luaExec(t, h, state, "FUNCTION", "LOAD", "REPLACE", lib)
	// FCALL keys/args 传递。
	lib2 := "#!lua name=lib2\nredis.register_function(\"echo\", function(keys,args) return {keys[1],args[1]} end)"
	luaExec(t, h, state, "FUNCTION", "LOAD", lib2)
	elems := vecArray(t, luaExec(t, h, state, "FCALL", "echo", "1", "k1", "a1"))
	if len(elems) != 2 || vecBulk(elems[0]) != "k1" || vecBulk(elems[1]) != "a1" {
		t.Fatalf("FCALL echo keys/args: %#v", elems)
	}
	// FUNCTION LIST 含库名。
	list := luaExec(t, h, state, "FUNCTION", "LIST")
	if !strings.Contains(list.String(), "mylib") || !strings.Contains(list.String(), "myfunc") {
		t.Fatalf("FUNCTION LIST missing lib: %s", list.String())
	}
	// 无 metadata / 不存在函数。
	luaErrContains(t, h, state, "Missing library metadata", "FUNCTION", "LOAD", "redis.register_function(\"x\", function() return 1 end)")
	luaErrContains(t, h, state, "Function not found", "FCALL", "nofunc", "0")
	// FCALL_RO 写函数拒绝、只读函数允许。
	wlib := "#!lua name=wlib\nredis.register_function(\"wf\", function(keys,args) return redis.call(\"SET\",keys[1],\"x\") end)"
	luaExec(t, h, state, "FUNCTION", "LOAD", wlib)
	luaErrContains(t, h, state, "write flag using *_ro", "FCALL_RO", "wf", "1", "wk")
	luaExec(t, h, state, "FCALL", "wf", "1", "wk")
	rlib := "#!lua name=rlib\nredis.register_function(\"rf\", function(keys,args) return redis.call(\"GET\",keys[1]) end)"
	luaExec(t, h, state, "FUNCTION", "LOAD", rlib)
	if b, ok := luaExec(t, h, state, "FCALL_RO", "rf", "1", "wk").(*proto.BulkString); !ok || string(*b) != "x" {
		t.Fatal("FCALL_RO read function should work")
	}
	// DELETE + FLUSH。
	luaExec(t, h, state, "FUNCTION", "DELETE", "mylib")
	luaErrContains(t, h, state, "Function not found", "FCALL", "myfunc", "0")
	luaExec(t, h, state, "FUNCTION", "FLUSH")
	luaErrContains(t, h, state, "Function not found", "FCALL", "echo", "0")
}

// TestLuaScriptKill 覆盖 SCRIPT KILL 的 NOTBUSY / 无写可杀 / 有写 UNKILLABLE。
func TestLuaScriptKill(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	// 无运行：NOTBUSY。
	luaErrContains(t, h, state, "NOTBUSY", "SCRIPT", "KILL")

	newState := func() *connState {
		return &connState{ctx: state.ctx, principal: state.principal, respVersion: state.respVersion, clientInfo: state.clientInfo}
	}

	// 无写长脚本：SCRIPT KILL 可杀（返回 OK + Script killed 错误）。
	done := make(chan proto.RESP, 1)
	go func() {
		done <- aclTestExec(t, h, newState(), "EVAL", "local i=0 while true do i=i+1 end", "0")
	}()
	waitScriptRunning(t, h, true)
	if s, ok := luaExec(t, h, state, "SCRIPT", "KILL").(*proto.SimpleString); !ok || string(*s) != "OK" {
		t.Fatal("SCRIPT KILL read-only script should return OK")
	}
	if resp := <-done; !strings.Contains(resp.String(), "Script killed by user") {
		t.Fatalf("killed script should return Script killed error: %s", resp.String())
	}

	// 有写长脚本：SCRIPT KILL 拒绝 UNKILLABLE。
	done2 := make(chan proto.RESP, 1)
	go func() {
		done2 <- aclTestExec(t, h, newState(), "EVAL",
			`redis.call("SET",KEYS[1],"w") local i=0 while true do i=i+1 end`, "1", "wk")
	}()
	waitScriptRunning(t, h, true)
	luaErrContains(t, h, state, "UNKILLABLE", "SCRIPT", "KILL")
	// 清理：有写脚本无法 KILL，直接 cancel runningScript 释放。
	h.scriptRunMu.Lock()
	if h.runningScript != nil {
		h.runningScript.cancel()
	}
	h.scriptRunMu.Unlock()
	<-done2
}

// TestLuaScriptTimeoutBusy 覆盖超时 BUSY（缩短 lua-time-limit 加速）。
func TestLuaScriptTimeoutBusy(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	old := luaTimeLimitMs.Load()
	luaTimeLimitMs.Store(100)
	defer luaTimeLimitMs.Store(old)

	done := make(chan proto.RESP, 1)
	go func() {
		done <- aclTestExec(t, h, &connState{ctx: state.ctx, principal: state.principal},
			"EVAL", "local i=0 while true do i=i+1 end", "0")
	}()
	waitScriptRunning(t, h, true)
	time.Sleep(200 * time.Millisecond) // 超过 100ms 限制

	luaErrContains(t, h, state, "BUSY Redis is busy running a script", "GET", "foo")
	// SCRIPT KILL 放行（白名单），杀死脚本。
	if s, ok := luaExec(t, h, state, "SCRIPT", "KILL").(*proto.SimpleString); !ok || string(*s) != "OK" {
		t.Fatal("SCRIPT KILL should be allowed during BUSY")
	}
	<-done
	// kill 后恢复正常。
	if resp := luaExec(t, h, state, "GET", "foo"); strings.Contains(resp.String(), "BUSY") {
		t.Fatal("after KILL should not be BUSY")
	}
}

// waitScriptRunning 轮询直到 runningScript 出现/消失。
func waitScriptRunning(t *testing.T, h *Handler, want bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		h.scriptRunMu.Lock()
		running := h.runningScript != nil
		h.scriptRunMu.Unlock()
		if running == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("script running state != %v after timeout", want)
}
