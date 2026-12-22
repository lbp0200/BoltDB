package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/lbp0200/BoltDB/internal/proto"
)

func TestConfigRewriteInlineACLPreservesComments(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "boltdb.toml")
	content := `# top comment
[server]
addr = ":6337" # listen addr
max-clients = 100

[acl]
# users comment
users = [
  "user default on nopass ~* &* +@all",
]

[memory]
max-input-bytes = "1GB"
`
	if err := os.WriteFile(path, []byte(content), 0640); err != nil {
		t.Fatal(err)
	}
	h := newACLTestHandler(t, "", []string{"user alice on >pw ~foo:* +get"})
	defer h.Db.Close()
	h.ConfigPath = path
	if err := h.InitACL(); err != nil {
		t.Fatalf("InitACL: %v", err)
	}
	admin := &connState{}
	if !aclTestOK(aclTestExec(t, h, admin, "ACL", "SETUSER", "alice", "+set")) {
		t.Fatal("ACL SETUSER alice +set failed")
	}
	if resp := aclTestExec(t, h, admin, "CONFIG", "REWRITE"); !aclTestOK(resp) {
		t.Fatalf("CONFIG REWRITE failed: %#v", resp)
	}
	out, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	for _, want := range []string{
		"# top comment", "# listen addr", "# users comment",
		"max-input-bytes", "user alice", "+set", "~foo:*",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("rewritten config missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, ">pw") {
		t.Fatalf("rewritten config leaked plaintext password:\n%s", text)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0640 {
		t.Fatalf("config mode = %o, want 0640", info.Mode().Perm())
	}
	var parsed struct {
		Server struct {
			Addr string `toml:"addr"`
		} `toml:"server"`
		ACL struct {
			Users []string `toml:"users"`
		} `toml:"acl"`
		Memory struct {
			MaxInputBytes string `toml:"max-input-bytes"`
		} `toml:"memory"`
	}
	if _, err := toml.Decode(text, &parsed); err != nil {
		t.Fatalf("rewritten config is not valid TOML: %v\n%s", err, text)
	}
	if len(parsed.ACL.Users) < 2 || parsed.Server.Addr != ":6337" ||
		parsed.Memory.MaxInputBytes != "1GB" {
		t.Fatalf("rewritten config decoded unexpectedly: %#v", parsed)
	}
}

func TestConfigRewriteAclFileModeDoesNotTouchUsers(t *testing.T) {
	dir := t.TempDir()
	aclPath := filepath.Join(dir, "users.acl")
	aclContent := "user default on nopass sanitize-payload ~* &* +@all\n"
	if err := os.WriteFile(aclPath, []byte(aclContent), 0600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "boltdb.toml")
	config := "[server]\naddr = \":6337\"\n[acl]\nfile = \"" + aclPath + "\"\n"
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	h := newACLTestHandler(t, aclPath, nil)
	defer h.Db.Close()
	h.ConfigPath = configPath
	if err := h.InitACL(); err != nil {
		t.Fatalf("InitACL: %v", err)
	}
	resp := aclTestExec(t, h, &connState{}, "CONFIG", "REWRITE")
	if _, ok := resp.(*proto.SimpleString); !ok {
		t.Fatalf("CONFIG REWRITE failed: %#v", resp)
	}
	out, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "users =") {
		t.Fatalf("aclfile mode CONFIG REWRITE must not write [acl].users:\n%s", out)
	}
	aclOut, err := os.ReadFile(aclPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(aclOut) != aclContent {
		t.Fatalf("aclfile changed by CONFIG REWRITE: %q", aclOut)
	}
}

func TestConfigRewriteMissingConfigPathKeepsError(t *testing.T) {
	h, admin := setupTestHandler(t)
	defer h.Db.Close()
	aclTestErrContains(
		t,
		aclTestExec(t, h, admin, "CONFIG", "REWRITE"),
		"server is running without a config file",
	)
}
