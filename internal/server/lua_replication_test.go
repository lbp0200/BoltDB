package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
)

func TestLuaReplicationAPI(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := luaExec(t, h, state, "EVAL",
		"return {redis.REPL_ALL,redis.REPL_AOF,redis.REPL_REPLICA,redis.REPL_NONE}", "0")
	arr, ok := resp.(*proto.NestedArray)
	if !ok || len(arr.Elems) != 4 {
		t.Fatalf("REPL constants response = %#v", resp)
	}
	for i, want := range []int64{3, 1, 2, 0} {
		value, ok := arr.Elems[i].(*proto.Integer)
		if !ok || int64(*value) != want {
			t.Fatalf("REPL constant %d = %#v, want %d", i, arr.Elems[i], want)
		}
	}

	resp = luaExec(t, h, state, "EVAL", "return redis.set_repl(redis.REPL_ALL)", "0")
	if resp.String() != "$-1\r\n" {
		t.Fatalf("set_repl return = %#v, want RESP2 nil", resp)
	}
	for _, mode := range []string{"REPL_NONE", "REPL_AOF"} {
		resp = luaExec(t, h, state, "EVAL", "return redis.set_repl(redis."+mode+")", "0")
		if !strings.Contains(resp.String(), "ERR REPL_NONE and REPL_AOF are not supported by BoltDB") {
			t.Fatalf("%s response = %#v, want explicit unsupported error", mode, resp)
		}
	}
	resp = luaExec(t, h, state, "EVAL", "return redis.replicate_commands()", "0")
	if value, ok := resp.(*proto.Integer); !ok || int64(*value) != 1 {
		t.Fatalf("replicate_commands return = %#v, want :1", resp)
	}
	resp = luaExec(t, h, state, "EVAL", "return redis.set_repl(99)", "0")
	if !strings.Contains(resp.String(), "ERR Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.") {
		t.Fatalf("invalid replication flags = %#v", resp)
	}
}

func TestLuaReplicationModesControlPropagation(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	h.Replication = replication.NewReplicationManager(h.Db)
	h.Replication.SetRole(replication.RoleMaster)

	cases := []struct {
		name          string
		mode          string
		wantLogGrowth int
		unsupported   bool
	}{
		{"none", "REPL_NONE", 0, true},
		{"aof", "REPL_AOF", 0, true},
		{"replica", "REPL_REPLICA", 1, false},
		{"all", "REPL_ALL", 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before, err := h.Db.ReplLogEntries()
			if err != nil {
				t.Fatal(err)
			}
			key := "lua:repl:" + tc.name
			script := "redis.set_repl(redis." + tc.mode + "); return redis.call(\"SET\",\"" + key + "\",\"v\")"
			resp := luaExec(t, h, state, "EVAL", script, "0")
			if tc.unsupported {
				if !strings.Contains(resp.String(), "ERR REPL_NONE and REPL_AOF are not supported by BoltDB") {
					t.Fatalf("%s response = %#v, want unsupported error", tc.mode, resp)
				}
			} else {
				if resp.String() != proto.OK.String() {
					t.Fatalf("%s SET = %#v, want OK", tc.mode, resp)
				}
				if got, err := h.Db.Get(key); err != nil || got != "v" {
					t.Fatalf("%s local value = %q, %v", tc.mode, got, err)
				}
			}
			after, err := h.Db.ReplLogEntries()
			if err != nil {
				t.Fatal(err)
			}
			if got := len(after) - len(before); got != tc.wantLogGrowth {
				t.Fatalf("%s REPLLOG growth = %d, want %d", tc.mode, got, tc.wantLogGrowth)
			}
			if tc.wantLogGrowth > 0 && !strings.Contains(string(after[len(after)-1].Value), "SET") {
				t.Fatalf("%s replicated frame = %q, want SET", tc.mode, after[len(after)-1].Value)
			}
		})
	}
}

func TestLuaReplicateCommandsRestoresEffects(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	h.Replication = replication.NewReplicationManager(h.Db)
	h.Replication.SetRole(replication.RoleMaster)
	before, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	resp := luaExec(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_REPLICA); redis.replicate_commands(); return redis.call("SET","lua:repl:restore","v")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("replicate_commands SET = %#v", resp)
	}
	after, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after)-len(before) != 1 {
		t.Fatalf("replicate_commands REPLLOG growth = %d, want 1", len(after)-len(before))
	}
}
