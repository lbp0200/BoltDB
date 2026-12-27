package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
)

func TestLuaScriptManagementCommandRestrictions(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	calls := []string{
		`"CONFIG","GET","maxmemory"`,
		`"CLIENT","ID"`,
		`"REPLICAOF","NO","ONE"`,
		`"SLAVEOF","NO","ONE"`,
		`"SCRIPT","LOAD","return 1"`,
		`"FUNCTION","LIST"`,
		`"SHUTDOWN","NOSAVE"`,
		`"ACL","WHOAMI"`,
		`"SAVE"`,
		`"BGSAVE"`,
		`"MONITOR"`,
		`"SUBSCRIBE","lua:channel"`,
		`"MULTI"`,
		`"WATCH","lua:key"`,
		`"DEBUG","SLEEP","0"`,
		`"MODULE","LIST"`,
		`"AUTH","default",""`,
		`"HELLO","3"`,
	}
	for _, call := range calls {
		t.Run(call, func(t *testing.T) {
			resp := luaExec(t, h, state, "EVAL", "local r=redis.pcall("+call+"); return r.err", "0")
			bulk, ok := resp.(*proto.BulkString)
			if !ok || string(*bulk) != "ERR This Redis command is not allowed from script" {
				t.Fatalf("script call %s = %#v, want script restriction", call, resp)
			}
		})
	}
}

func TestLuaScriptNestedExecutionRejected(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	for _, call := range []string{
		`"EVAL","return 1","0"`,
		`"EVALSHA","0000000000000000000000000000000000000000","0"`,
		`"FCALL","missing","0"`,
	} {
		resp := luaExec(t, h, state, "EVAL", "local r=redis.pcall("+call+"); return r.err", "0")
		bulk, ok := resp.(*proto.BulkString)
		if !ok || string(*bulk) != "ERR This Redis command is not allowed from script" {
			t.Fatalf("nested script call %s = %#v, want rejection", call, resp)
		}
	}
}

func TestLuaScriptAllowedCommandsRemainAvailable(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandlerWithPubSub(t)
	defer h.Db.Close()

	if resp := luaExec(t, h, state, "EVAL", `return redis.call("PUBLISH","lua:allowed","x")`, "0"); resp.String() != ":0\r\n" {
		t.Fatalf("PUBLISH in script = %#v, want :0", resp)
	}
	if resp := luaExec(t, h, state, "EVAL", `return redis.call("SET","lua:allowed","value")`, "0"); resp.String() != proto.OK.String() {
		t.Fatalf("SET in script = %#v, want OK", resp)
	}
	if resp := luaExec(t, h, state, "EVAL", `return redis.call("FLUSHDB")`, "0"); resp.String() != proto.OK.String() {
		t.Fatalf("FLUSHDB in script = %#v, want OK", resp)
	}
}

func newLuaSecurityHandler(t *testing.T) (*Handler, *connState) {
	t.Helper()
	h := newACLTestHandler(t, "", []string{
		"user default on nopass ~* &* +@all",
		"user limited on >pw ~allowed:* &allowed:* +eval +get +set +publish",
		"user scriptonly on >pw ~* &* +eval",
	})
	if err := h.InitACL(); err != nil {
		t.Fatalf("InitACL: %v", err)
	}
	admin := &connState{principal: "default", clientInfo: &ClientInfo{ID: 1, Addr: "127.0.0.1:1"}}
	return h, admin
}

func TestLuaScriptACLKeyAndChannelErrors(t *testing.T) {
	h, admin := newLuaSecurityHandler(t)
	defer h.Db.Close()
	if resp := aclTestExec(t, h, admin, "SET", "allowed:x", "yes"); resp != proto.OK {
		t.Fatalf("seed allowed key: %#v", resp)
	}
	limited := aclTestAuth(t, h, "limited", "pw")

	allowed := []struct {
		name   string
		script string
		want   string
	}{
		{"get", `return redis.call("GET","allowed:x")`, "yes"},
		{"set", `return redis.call("SET","allowed:y","yes").ok`, "OK"},
		{"publish", `return redis.call("PUBLISH","allowed:ch","x")`, "0"},
	}
	for _, tc := range allowed {
		t.Run("allowed_"+tc.name, func(t *testing.T) {
			resp := luaExec(t, h, limited, "EVAL", tc.script, "0")
			if !strings.Contains(resp.String(), tc.want) {
				t.Fatalf("allowed script response = %#v, want %q", resp, tc.want)
			}
		})
	}

	denied := []struct {
		name   string
		script string
		want   string
	}{
		{"key_get", `local r=redis.pcall("GET","denied:x"); return r.err`, "ERR ACL failure in script: No permissions to access a key"},
		{"key_set", `local r=redis.pcall("SET","denied:y","yes"); return r.err`, "ERR ACL failure in script: No permissions to access a key"},
		{"channel", `local r=redis.pcall("PUBLISH","denied:ch","x"); return r.err`, "ERR ACL failure in script: No permissions to access a channel"},
	}
	for _, tc := range denied {
		t.Run(tc.name, func(t *testing.T) {
			resp := luaExec(t, h, limited, "EVAL", tc.script, "0")
			bulk, ok := resp.(*proto.BulkString)
			if !ok || string(*bulk) != tc.want {
				t.Fatalf("denied script response = %#v, want %q", resp, tc.want)
			}
		})
	}
}

func TestLuaScriptACLCommandError(t *testing.T) {
	h, _ := newLuaSecurityHandler(t)
	defer h.Db.Close()
	state := aclTestAuth(t, h, "scriptonly", "pw")
	resp := luaExec(t, h, state, "EVAL", `local r=redis.pcall("SET","x","y"); return r.err`, "0")
	bulk, ok := resp.(*proto.BulkString)
	want := "ERR ACL failure in script: User scriptonly has no permissions to run the 'set' command"
	if !ok || string(*bulk) != want {
		t.Fatalf("script command ACL response = %#v, want %q", resp, want)
	}
}
