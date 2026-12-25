package server

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
)

// TestLuaNilRESP2RESP3 对齐 Redis 8.2.1：脚本返回 false/nil 或 redis.call 缺失键，
// RESP2 客户端必须收到 nil bulk ($-1)，只有 RESP3 才用 Null (_)。
// 修复前 luaToRESP 无条件返回 *proto.Null，RESP2 驱动（redis-py）报协议错误。
func TestLuaNilRESP2RESP3(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	adminExec(t, h, state, "SET", "lua:empty", "v")

	for _, tc := range []struct {
		name   string
		script string
	}{
		{"return false", "return false"},
		{"return nil", "return nil"},
		{"redis.call GET missing", `return redis.call("GET","lua:missing")`},
	} {
		t.Run(tc.name+"/RESP2", func(t *testing.T) {
			s2 := &connState{respVersion: 2}
			resp := luaExec(t, h, s2, "EVAL", tc.script, "0")
			bs, ok := resp.(*proto.BulkString)
			if !ok {
				t.Fatalf("RESP2 wants *proto.BulkString(nil), got %#v", resp)
			}
			if bs != nil && len(*bs) != 0 {
				t.Fatalf("RESP2 wants nil bulk, got %q", string(*bs))
			}
		})
		t.Run(tc.name+"/RESP3", func(t *testing.T) {
			s3 := &connState{respVersion: 3}
			resp := luaExec(t, h, s3, "EVAL", tc.script, "0")
			if _, ok := resp.(*proto.Null); !ok {
				t.Fatalf("RESP3 wants *proto.Null, got %#v", resp)
			}
		})
	}

	// 数组内 false 元素：RESP2 元素为 nil bulk，RESP3 为 Null。
	s2 := &connState{respVersion: 2}
	arr2, ok := luaExec(t, h, s2, "EVAL", "return {1,false,3}", "0").(*proto.NestedArray)
	if !ok || len(arr2.Elems) != 3 {
		t.Fatalf("RESP2 array shape: %#v", arr2)
	}
	bs, ok := arr2.Elems[1].(*proto.BulkString)
	if !ok || (bs != nil && len(*bs) != 0) {
		t.Fatalf("RESP2 array false element wants nil bulk, got %#v", arr2.Elems[1])
	}

	s3 := &connState{respVersion: 3}
	arr3, ok := luaExec(t, h, s3, "EVAL", "return {1,false,3}", "0").(*proto.NestedArray)
	if !ok || len(arr3.Elems) != 3 {
		t.Fatalf("RESP3 array shape: %#v", arr3)
	}
	if _, ok := arr3.Elems[1].(*proto.Null); !ok {
		t.Fatalf("RESP3 array false element wants *proto.Null, got %#v", arr3.Elems[1])
	}
}
