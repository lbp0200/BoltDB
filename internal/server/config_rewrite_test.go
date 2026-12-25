package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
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

func TestConfigRewritePersistsRuntimeConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "boltdb.toml")
	content := `# top comment
[server]
addr = ":6337" # listen addr

[replication]
masteruser = "old"

[acl]
users = ["user default on nopass ~* &* +@all"]
`
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	h := newACLTestHandler(t, "", nil)
	defer h.Db.Close()
	defer h.Shutdown()
	h.ConfigPath = path
	if err := h.InitACL(); err != nil {
		t.Fatal(err)
	}
	admin := &connState{}
	for _, kv := range [][2]string{
		{"slowlog-log-slower-than", "5000"},
		{"slowlog-max-len", "256"},
		{"maxmemory", "104857600"},
		{"maxmemory-clients", "200mb"},
		{"maxmemory-policy", "allkeys-lru"},
		{"maxmemory-samples", "10"},
		{"save", "3600 1"},
		{"appendonly", "yes"},
		{"masteruser", "repluser"},
		{"masterauth", "replsecret"},
	} {
		if resp := aclTestExec(t, h, admin, "CONFIG", "SET", kv[0], kv[1]); !aclTestOK(resp) {
			t.Fatalf("CONFIG SET %s: %#v", kv[0], resp)
		}
	}
	if resp := aclTestExec(t, h, admin, "CONFIG", "REWRITE"); !aclTestOK(resp) {
		t.Fatalf("CONFIG REWRITE: %#v", resp)
	}
	out, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	for _, want := range []string{
		"# top comment", "# listen addr",
		"slowlog-log-slower-than = 5000",
		"slowlog-max-len = 256",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("rewritten config missing %q:\n%s", want, text)
		}
	}
	// 字符串值 pelletier edit 可能用单引号（字面量）或双引号，两者 TOML 等价。
	for _, kv := range [][2]string{
		{"maxmemory", "104857600"},
		{"maxmemory-clients", "209715200"},
		{"maxmemory-policy", "allkeys-lru"},
		{"maxmemory-samples", "10"},
		{"save", "3600 1"},
		{"appendonly", "yes"},
		{"masteruser", "repluser"},
		{"masterauth", "replsecret"},
	} {
		if !strings.Contains(text, kv[0]+" = '"+kv[1]+"'") &&
			!strings.Contains(text, kv[0]+" = \""+kv[1]+"\"") {
			t.Fatalf("rewritten config missing %s = %q:\n%s", kv[0], kv[1], text)
		}
	}

	// 重启恢复：解析回写后的 TOML 并应用到新 Handler，CONFIG GET 还原生效值。
	var cfg struct {
		Server struct {
			SlowlogLogSlowerThan *int64 `toml:"slowlog-log-slower-than"`
			SlowlogMaxLen        *int64 `toml:"slowlog-max-len"`
			MaxMemory            string `toml:"maxmemory"`
			MaxMemoryClients     string `toml:"maxmemory-clients"`
			MaxMemoryPolicy      string `toml:"maxmemory-policy"`
			MaxMemorySamples     string `toml:"maxmemory-samples"`
			Save                 string `toml:"save"`
			AppendOnly           string `toml:"appendonly"`
		} `toml:"server"`
		Replication struct {
			MasterUser string `toml:"masteruser"`
			MasterAuth string `toml:"masterauth"`
		} `toml:"replication"`
	}
	if _, err := toml.Decode(text, &cfg); err != nil {
		t.Fatalf("rewritten config not decodable: %v", err)
	}
	h2 := newACLTestHandler(t, "", nil)
	defer h2.Db.Close()
	defer h2.Shutdown()
	h2.ApplySlowlogConfig(cfg.Server.SlowlogLogSlowerThan, cfg.Server.SlowlogMaxLen)
	h2.InitRuntimeConfig(map[string]string{
		"maxmemory":         cfg.Server.MaxMemory,
		"maxmemory-clients": cfg.Server.MaxMemoryClients,
		"maxmemory-policy":  cfg.Server.MaxMemoryPolicy,
		"maxmemory-samples": cfg.Server.MaxMemorySamples,
		"save":              cfg.Server.Save,
		"appendonly":        cfg.Server.AppendOnly,
	})
	h2.setMasterAuthConfig(cfg.Replication.MasterUser, cfg.Replication.MasterAuth)
	admin2 := &connState{}
	for _, kv := range [][2]string{
		{"slowlog-log-slower-than", "5000"},
		{"slowlog-max-len", "256"},
		{"maxmemory", "104857600"},
		{"maxmemory-clients", "209715200"},
		{"maxmemory-policy", "allkeys-lru"},
		{"maxmemory-samples", "10"},
		{"save", "3600 1"},
		{"appendonly", "yes"},
		{"masteruser", "repluser"},
		{"masterauth", "replsecret"},
	} {
		resp := aclTestExec(t, h2, admin2, "CONFIG", "GET", kv[0])
		arr, ok := resp.(*proto.Array)
		if !ok || len(arr.Args) != 2 || string(arr.Args[1]) != kv[1] {
			t.Fatalf("restart CONFIG GET %s = %#v, want %q", kv[0], resp, kv[1])
		}
	}
}

func TestConfigRewriteRuntimeReplicaOf(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "boltdb.toml")
	if err := os.WriteFile(path, []byte("[server]\naddr = \":6337\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	h := newACLTestHandler(t, "", nil)
	defer h.Db.Close()
	defer h.Shutdown()
	h.ConfigPath = path
	h.Replication = replication.NewReplicationManager(h.Db)
	h.Replication.SetRole(replication.RoleSlave)
	h.Replication.SetMasterAddr("127.0.0.1:7777")
	if resp := aclTestExec(t, h, &connState{}, "CONFIG", "REWRITE"); !aclTestOK(resp) {
		t.Fatalf("CONFIG REWRITE: %#v", resp)
	}
	out, _ := os.ReadFile(path)
	if !strings.Contains(string(out), "replicaof = '127.0.0.1:7777'") &&
		!strings.Contains(string(out), `replicaof = "127.0.0.1:7777"`) {
		t.Fatalf("runtime replicaof not persisted:\n%s", out)
	}
}
