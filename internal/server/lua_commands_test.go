package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
)

func luaExec(t *testing.T, h *Handler, state *connState, args ...string) proto.RESP {
	t.Helper()
	return aclTestExec(t, h, state, args...)
}

func luaErrContains(t *testing.T, h *Handler, state *connState, want string, args ...string) {
	t.Helper()
	resp := aclTestExec(t, h, state, args...)
	err, ok := resp.(*proto.Error)
	if !ok {
		t.Fatalf("%v: want error containing %q, got %#v", args, want, resp)
	}
	if !strings.Contains(string(*err), want) {
		t.Fatalf("%v: error %q not contain %q", args, string(*err), want)
	}
}

// TestLuaEvalTypes 覆盖脚本 return 值的 RESP 类型转换。
func TestLuaEvalTypes(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	if n, ok := luaExec(t, h, state, "EVAL", "return 1", "0").(*proto.Integer); !ok || int64(*n) != 1 {
		t.Fatalf("return 1: %#v", luaExec(t, h, state, "EVAL", "return 1", "0"))
	}
	elems := vecArray(t, luaExec(t, h, state, "EVAL", `return {1,2,"x"}`, "0"))
	if len(elems) != 3 || vecBulk(elems[2]) != "x" {
		t.Fatalf("return {1,2,x}: %#v", elems)
	}
	if s, ok := luaExec(t, h, state, "EVAL", `return {ok="OK"}`, "0").(*proto.SimpleString); !ok || string(*s) != "OK" {
		t.Fatal("return {ok=OK} should be SimpleString OK")
	}
	luaErrContains(t, h, state, "ERR custom", "EVAL", `return {err="ERR custom"}`, "0")
	if n, ok := luaExec(t, h, state, "EVAL", "return true", "0").(*proto.Integer); !ok || int64(*n) != 1 {
		t.Fatal("return true should be Integer 1")
	}
	// 默认 state 为 RESP2：nil/false 编码为 nil bulk（RESP3 Null 见 lua_resp2_test.go）。
	for _, script := range []string{"return false", "return nil"} {
		bs, ok := luaExec(t, h, state, "EVAL", script, "0").(*proto.BulkString)
		if !ok || (bs != nil && len(*bs) != 0) {
			t.Fatal(script + " should be RESP2 nil bulk")
		}
	}
	if d, ok := luaExec(t, h, state, "EVAL", "return 1.5", "0").(*proto.Double); !ok || d.Value != 1.5 {
		t.Fatal("return 1.5 should be Double 1.5")
	}
}

// TestLuaEvalKeysArgv 覆盖 KEYS/ARGV 注入。
func TestLuaEvalKeysArgv(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	elems := vecArray(t, luaExec(t, h, state, "EVAL", "return {KEYS[1],ARGV[1]}", "1", "mykey", "myarg"))
	if len(elems) != 2 || vecBulk(elems[0]) != "mykey" || vecBulk(elems[1]) != "myarg" {
		t.Fatalf("KEYS/ARGV: %#v", elems)
	}
}

// TestLuaRedisCall 覆盖 redis.call 真实命令执行与数组/表转换。
func TestLuaRedisCall(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	if s, ok := luaExec(t, h, state, "EVAL", `return redis.call("SET",KEYS[1],ARGV[1])`, "1", "k1", "v1").(*proto.SimpleString); !ok || string(*s) != "OK" {
		t.Fatal("redis.call SET should return OK")
	}
	if b, ok := luaExec(t, h, state, "EVAL", `return redis.call("GET",KEYS[1])`, "1", "k1").(*proto.BulkString); !ok || string(*b) != "v1" {
		t.Fatal("redis.call GET should return v1")
	}
	// for 循环 RPUSH + LRANGE（*proto.Array → table → NestedArray）
	elems := vecArray(t, luaExec(t, h, state, "EVAL",
		`for i=1,5 do redis.call("RPUSH",KEYS[1],i) end return redis.call("LRANGE",KEYS[1],0,-1)`, "1", "mylist"))
	if len(elems) != 5 || vecBulk(elems[0]) != "1" || vecBulk(elems[4]) != "5" {
		t.Fatalf("for RPUSH + LRANGE: %#v", elems)
	}
	// HGETALL（map/array）
	helems := vecArray(t, luaExec(t, h, state, "EVAL",
		`redis.call("HSET",KEYS[1],"f1","v1","f2","v2") return redis.call("HGETALL",KEYS[1])`, "1", "myhash"))
	if len(helems) != 4 {
		t.Fatalf("HGETALL: %#v", helems)
	}
	// GET 不存在 → Lua false（v==false 分支）
	if n, ok := luaExec(t, h, state, "EVAL",
		`local v=redis.call("GET",KEYS[1]); if v==false then return 99 end return 0`, "1", "noexist").(*proto.Integer); !ok || int64(*n) != 99 {
		t.Fatal("GET nonexistent should be Lua false")
	}
	// redis.pcall 错误不中断
	elems2 := vecArray(t, luaExec(t, h, state, "EVAL",
		`redis.call("SET",KEYS[1],"abc") local r=redis.pcall("INCR",KEYS[1]) return {1,r.err and 1 or 0}`, "1", "nk"))
	if len(elems2) != 2 {
		t.Fatalf("redis.pcall: %#v", elems2)
	}
}

// TestLuaScriptCache 覆盖 SCRIPT LOAD/EXISTS/FLUSH 与 EVALSHA。
func TestLuaScriptCache(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	sha := vecBulk(luaExec(t, h, state, "SCRIPT", "LOAD", "return 1"))
	if len(sha) != 40 {
		t.Fatalf("SCRIPT LOAD sha len = %d", len(sha))
	}
	if n, ok := luaExec(t, h, state, "EVALSHA", sha, "0").(*proto.Integer); !ok || int64(*n) != 1 {
		t.Fatal("EVALSHA should return 1")
	}
	elems := vecArray(t, luaExec(t, h, state, "SCRIPT", "EXISTS", sha, "0000000000000000000000000000000000000000"))
	if vecBulk(elems[0]) != "1" || vecBulk(elems[1]) != "0" {
		t.Fatalf("SCRIPT EXISTS: %#v", elems)
	}
	luaErrContains(t, h, state, "NOSCRIPT", "EVALSHA", "0000000000000000000000000000000000000000", "0")
	// EVAL 也写入缓存
	luaExec(t, h, state, "EVAL", "return 42", "0")
	if n, ok := luaExec(t, h, state, "EVALSHA", luaSHA1("return 42"), "0").(*proto.Integer); !ok || int64(*n) != 42 {
		t.Fatal("EVAL should populate script cache for EVALSHA")
	}
	// FLUSH 后 NOSCRIPT
	luaExec(t, h, state, "SCRIPT", "FLUSH")
	luaErrContains(t, h, state, "NOSCRIPT", "EVALSHA", sha, "0")
}

// TestLuaEvalReadOnly 覆盖 EVAL_RO 拒绝写、允许读。
func TestLuaEvalReadOnly(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	luaExec(t, h, state, "EVAL", `return redis.call("SET",KEYS[1],"v")`, "1", "rk")
	luaErrContains(t, h, state, "Write commands are not allowed from read-only scripts",
		"EVAL_RO", `return redis.call("SET",KEYS[1],"x")`, "1", "rk")
	if b, ok := luaExec(t, h, state, "EVAL_RO", `return redis.call("GET",KEYS[1])`, "1", "rk").(*proto.BulkString); !ok || string(*b) != "v" {
		t.Fatal("EVAL_RO GET should work")
	}
}

// TestLuaErrors 覆盖错误格式（对齐 Redis）。
func TestLuaErrors(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	luaErrContains(t, h, state, "user_script:1: custom error script:", "EVAL", `error("custom error")`, "0")
	luaExec(t, h, state, "EVAL", `return redis.call("SET",KEYS[1],"abc")`, "1", "nk")
	luaErrContains(t, h, state, "value is not an integer or out of range script:",
		"EVAL", `return redis.call("INCR",KEYS[1])`, "1", "nk")
	// 编译错误
	luaErrContains(t, h, state, "Error compiling script", "EVAL", "return ((", "0")
	// 未知命令
	luaErrContains(t, h, state, "ERR", "EVAL", `return redis.call("BOGUSCMD")`, "0")
}
