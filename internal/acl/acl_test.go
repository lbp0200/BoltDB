package acl

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type fakeCatalog struct {
	commands map[string]bool
	cats     map[string][]string
}

func newFakeCatalog() *fakeCatalog {
	cmds := []string{"get", "set", "del", "select", "acl|whoami", "subscribe", "psubscribe", "publish"}
	c := &fakeCatalog{commands: map[string]bool{}, cats: map[string][]string{}}
	for _, cmd := range cmds {
		c.commands[cmd] = true
	}
	c.cats["read"] = []string{"get", "acl|whoami"}
	c.cats["write"] = []string{"set", "del"}
	c.cats["connection"] = []string{"select", "acl|whoami"}
	c.cats["pubsub"] = []string{"subscribe", "psubscribe", "publish"}
	c.cats["all"] = append([]string(nil), cmds...)
	return c
}

func (f *fakeCatalog) CommandExists(leaf string) bool { return f.commands[leaf] }

func (f *fakeCatalog) ExpandCommand(name string) []string {
	if !f.commands[name] {
		return nil
	}
	out := []string{name}
	for leaf := range f.commands {
		if strings.HasPrefix(leaf, name+"|") {
			out = append(out, leaf)
		}
	}
	return out
}

func (f *fakeCatalog) Categories() []string {
	return []string{"read", "write", "connection", "pubsub"}
}

func (f *fakeCatalog) CategoryExists(category string) bool {
	if category == "all" {
		return true
	}
	_, ok := f.cats[category]
	return ok
}

func (f *fakeCatalog) CategoryCommands(category string) []string {
	return append([]string(nil), f.cats[category]...)
}

func (f *fakeCatalog) AllCommands() []string {
	return append([]string(nil), f.cats["all"]...)
}

func newTestRegistry(t *testing.T) *Registry {
	t.Helper()
	reg, err := NewRegistry(newFakeCatalog(), Options{})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	return reg
}

func TestRegistryDefaultUserAndRules(t *testing.T) {
	reg := newTestRegistry(t)
	def := reg.GetUser("default")
	if def == nil || !def.Enabled || !def.NoPass || !def.Unrestricted() {
		t.Fatalf("unexpected default user: %#v", def)
	}
	if got := def.ListLine(); got != "user default on nopass sanitize-payload ~* &* +@all" {
		t.Fatalf("default ListLine = %q", got)
	}
	if err := reg.SetUser("alice", []string{"on", ">pw", "~foo:*", "+get"}); err != nil {
		t.Fatalf("SetUser: %v", err)
	}
	if outcome := reg.Authenticate("alice", "pw"); !outcome.OK {
		t.Fatalf("alice auth failed: %#v", outcome)
	}
	if outcome := reg.Authenticate("alice", "bad"); outcome.OK {
		t.Fatal("alice auth with bad password succeeded")
	}
	// 非法规则必须整体回滚（不修改已有用户、不创建新用户）。
	if err := reg.SetUser("alice", []string{"+set", "NOT_A_RULE"}); err == nil {
		t.Fatal("SetUser accepted invalid rule")
	}
	alice := reg.GetUser("alice")
	if _, ok := alice.Root.allowed["set"]; ok {
		t.Fatal("failed SETUSER partially applied +set")
	}
	if reg.GetUser("ghost") != nil {
		t.Fatal("failed SETUSER created ghost user")
	}
}

func TestRegistrySelectorsAndKeyPermissions(t *testing.T) {
	reg := newTestRegistry(t)
	rules := []string{"on", ">pw", "+@all", "~app1:*", "(+@read ~app2:*)"}
	if err := reg.SetUser("u", rules); err != nil {
		t.Fatalf("SetUser: %v", err)
	}
	u := reg.GetUser("u")
	allow := func(leaf string, keys ...KeyRequirement) Decision {
		return u.Evaluate(Request{Leaf: leaf, Keys: keys})
	}
	if d := allow("get", KeyRequirement{Key: "app1:x", NeedRead: true}); !d.Allowed {
		t.Fatalf("GET app1 denied: %#v", d)
	}
	if d := allow("get", KeyRequirement{Key: "app2:x", NeedRead: true}); !d.Allowed {
		t.Fatalf("GET app2 via selector denied: %#v", d)
	}
	if d := allow("set", KeyRequirement{Key: "app2:x", NeedWrite: true}); d.Allowed || d.Reason != "key" {
		t.Fatalf("SET app2 should be denied by key: %#v", d)
	}
	if err := reg.SetUser("rw", []string{"on", ">pw", "+get", "~app1:*", "%R~app2:*"}); err != nil {
		t.Fatalf("SetUser rw: %v", err)
	}
	rw := reg.GetUser("rw")
	if d := rw.Evaluate(Request{
		Leaf: "get",
		Keys: []KeyRequirement{{Key: "app2:x", NeedWrite: true}},
	}); d.Allowed {
		t.Fatalf("%%R only must deny write: %#v", d)
	}
	if d := rw.Evaluate(Request{
		Leaf: "get",
		Keys: []KeyRequirement{{Key: "app2:x", NeedRead: true}},
	}); !d.Allowed {
		t.Fatalf("%%R should allow read: %#v", d)
	}
	if err := reg.SetUser("existsuser", []string{"on", ">pw", "+get", "%W~w:*"}); err != nil {
		t.Fatalf("SetUser existsuser: %v", err)
	}
	eu := reg.GetUser("existsuser")
	if d := eu.Evaluate(Request{
		Leaf: "get",
		Keys: []KeyRequirement{{Key: "w:1", Any: true}},
	}); !d.Allowed {
		t.Fatalf("Any key requirement should accept %%W: %#v", d)
	}
}

func TestRegistryFirstArgAndRuleOrder(t *testing.T) {
	reg := newTestRegistry(t)
	if err := reg.SetUser("u", []string{"on", ">pw", "-select", "+select|0"}); err != nil {
		t.Fatalf("SetUser: %v", err)
	}
	u := reg.GetUser("u")
	if d := u.Evaluate(Request{Leaf: "select", FirstArg: "0"}); !d.Allowed {
		t.Fatalf("select 0 denied: %#v", d)
	}
	if d := u.Evaluate(Request{Leaf: "select", FirstArg: "1"}); d.Allowed {
		t.Fatalf("select 1 allowed: %#v", d)
	}
	// 顺序反转：+select|0 后再 -select 应清掉首参白名单。
	if err := reg.SetUser("v", []string{"on", ">pw", "+select|0", "-select"}); err != nil {
		t.Fatalf("SetUser v: %v", err)
	}
	v := reg.GetUser("v")
	if d := v.Evaluate(Request{Leaf: "select", FirstArg: "0"}); d.Allowed {
		t.Fatalf("order reversed select 0 allowed: %#v", d)
	}
}

func TestRegistryChannelsAndSelectors(t *testing.T) {
	reg := newTestRegistry(t)
	if err := reg.SetUser("pub", []string{"on", ">pw", "+publish", "+psubscribe", "&chan:*"}); err != nil {
		t.Fatalf("SetUser: %v", err)
	}
	u := reg.GetUser("pub")
	if d := u.Evaluate(Request{Leaf: "publish", Channels: []ChannelRequirement{{Name: "chan:1"}}}); !d.Allowed {
		t.Fatalf("PUBLISH chan:1 denied: %#v", d)
	}
	if d := u.Evaluate(Request{Leaf: "publish", Channels: []ChannelRequirement{{Name: "other"}}}); d.Allowed || d.Reason != "channel" {
		t.Fatalf("PUBLISH other should be channel denied: %#v", d)
	}
	if d := u.Evaluate(Request{Leaf: "psubscribe", Channels: []ChannelRequirement{{Name: "chan:*", Pattern: true}}}); !d.Allowed {
		t.Fatalf("PSUBSCRIBE chan:* denied: %#v", d)
	}
	if d := u.Evaluate(Request{Leaf: "psubscribe", Channels: []ChannelRequirement{{Name: "*", Pattern: true}}}); d.Allowed {
		t.Fatalf("PSUBSCRIBE * allowed: %#v", d)
	}
}

func TestRegistrySaveLoadAndLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "users.acl")
	if err := os.WriteFile(path, []byte("user default on nopass ~* &* +@all\n"), 0600); err != nil {
		t.Fatal(err)
	}
	reg, err := NewRegistry(newFakeCatalog(), Options{ACLFile: path})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if err := reg.SetUser("alice", []string{"on", ">pw", "~foo:*", "+get", "(+set ~bar:*)"}); err != nil {
		t.Fatalf("SetUser: %v", err)
	}
	if err := reg.Save(); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := NewRegistry(newFakeCatalog(), Options{ACLFile: path})
	if err != nil {
		t.Fatalf("reload NewRegistry: %v", err)
	}
	alice := loaded.GetUser("alice")
	if alice == nil || !alice.Enabled || len(alice.Selectors) != 1 {
		t.Fatalf("reloaded alice = %#v", alice)
	}
	if outcome := loaded.Authenticate("alice", "pw"); !outcome.OK {
		t.Fatal("reloaded alice auth failed")
	}
	if alice.ListLine() != reg.GetUser("alice").ListLine() {
		t.Fatalf("ACL line changed across save/load:\n%s\n%s", alice.ListLine(), reg.GetUser("alice").ListLine())
	}
	if err := loaded.SetUser("bob", []string{"on", ">pw", "+get"}); err != nil {
		t.Fatalf("SetUser bob: %v", err)
	}
	if err := loaded.Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.GetUser("bob") != nil {
		t.Fatal("ACL LOAD did not remove user not present in file")
	}

	log := NewLog()
	log.Add(LogAdd{Reason: "command", Context: "toplevel", Object: "get", Username: "alice", ClientInfo: "id=1"})
	log.Add(LogAdd{Reason: "command", Context: "toplevel", Object: "get", Username: "alice", ClientInfo: "id=2"})
	entries := log.List(10)
	if len(entries) != 1 || entries[0].Count != 2 {
		t.Fatalf("ACL log aggregation failed: %#v", entries)
	}
	log.Reset()
	if len(log.List(10)) != 0 {
		t.Fatal("ACL log reset failed")
	}
}

func TestGlobMatch(t *testing.T) {
	if !GlobMatch("foo:*", "foo:bar") || GlobMatch("foo:*", "bar") {
		t.Fatal("glob basic mismatch")
	}
	if !GlobMatch("*", "") || !GlobMatch("a?c", "abc") || !GlobMatch("[a-c]x", "bx") {
		t.Fatal("glob syntax mismatch")
	}
}

func TestUserAllowsPatternLiteral(t *testing.T) {
	reg := newTestRegistry(t)
	if err := reg.SetUser("p", []string{"on", ">pw", "&chan:*", "+psubscribe"}); err != nil {
		t.Fatalf("SetUser: %v", err)
	}
	u := reg.GetUser("p")
	if !u.AllowsPatternLiteral("chan:*") {
		t.Fatal("literal pattern chan:* should be allowed")
	}
	if u.AllowsPatternLiteral("chan:1") {
		t.Fatal("literal pattern chan:1 should not be allowed")
	}
	if !u.AllowsChannel("chan:1") {
		t.Fatal("channel chan:1 should be allowed via glob")
	}
	// selector 内的 pattern 同样参与字面匹配。
	if err := reg.SetUser("q", []string{"on", ">pw", "(+psubscribe &sel:*)"}); err != nil {
		t.Fatalf("SetUser q: %v", err)
	}
	q := reg.GetUser("q")
	if !q.AllowsPatternLiteral("sel:*") || q.AllowsPatternLiteral("chan:*") {
		t.Fatal("selector pattern literal mismatch")
	}
}
