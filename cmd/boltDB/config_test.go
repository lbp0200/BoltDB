package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zeebo/assert"
)

func TestDefaultConfig(t *testing.T) {
	t.Parallel()
	cfg := DefaultConfig()
	assert.Equal(t, ":6337", cfg.Server.Addr)
	assert.Equal(t, 10000, cfg.Server.MaxClients)
	assert.Equal(t, "1GB", cfg.Memory.MaxInputBytes)
	assert.Equal(t, "32MB", cfg.Memory.ClientOutputBufferLimit)
	assert.Equal(t, "64MB", cfg.Memory.ProtoMaxBulkLen)
}

func TestParseBytes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		input   string
		want    int64
		wantErr bool
	}{
		{"raw_bytes", "1024", 1024, false},
		{"spaces", " 1024 ", 1024, false},
		{"bytes", "512B", 512, false},
		{"kilobytes", "2KB", 2 << 10, false},
		{"megabytes", "32MB", 32 << 20, false},
		{"gigabytes", "1GB", 1 << 30, false},
		{"terabytes", "1TB", 1 << 40, false},
		{"lowercase", "16mb", 16 << 20, false},
		{"empty", "", 0, true},
		{"unknown_suffix", "1XB", 0, true},
		{"missing_number", "MB", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := parseBytes(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestLoadConfigFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "boltdb.toml")
	content := []byte(`[server]
addr = ":7000"
dir = "/tmp/boltdb-test"
max-clients = 200
timeout = 30
max-rdb-snapshots = "6"
load-latest-rdb = "on-startup"
maxmemory-resident = "2gb"
maxmemory-strict = "yes"

[memory]
max-input-bytes = "2GB"
client-output-buffer-limit = "64MB"

[replication]
replicaof = "127.0.0.1:6337"

[tls]
cert = "/tmp/cert.pem"
key = "/tmp/key.pem"
require = true
`)
	assert.NoError(t, os.WriteFile(path, content, 0o600))
	cfg, err := loadConfigFile(path)
	assert.NoError(t, err)
	assert.Equal(t, ":7000", cfg.Server.Addr)
	assert.Equal(t, 200, cfg.Server.MaxClients)
	assert.Equal(t, "6", cfg.Server.MaxRDBSnapshots)
	assert.Equal(t, "on-startup", cfg.Server.LoadLatestRDB)
	assert.Equal(t, "2gb", cfg.Server.MaxMemoryResident)
	assert.Equal(t, "yes", cfg.Server.MaxMemoryStrict)
	assert.Equal(t, "2GB", cfg.Memory.MaxInputBytes)
	assert.Equal(t, "127.0.0.1:6337", cfg.Replication.ReplicaOf)
	assert.True(t, cfg.TLS.Require)
}

// TestLoadConfigFile_SavePresence 验证 save 字段区分“未配置”（nil，使用 Redis 默认
// 自动保存规则）与“显式配置空串”（指向 ""，关闭自动保存）。
func TestLoadConfigFile_SavePresence(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	absent := filepath.Join(dir, "absent.toml")
	assert.NoError(t, os.WriteFile(absent, []byte("[server]\naddr = \":6337\"\n"), 0o600))
	cfg, err := loadConfigFile(absent)
	assert.NoError(t, err)
	assert.True(t, cfg.Server.Save == nil)

	explicit := filepath.Join(dir, "explicit.toml")
	assert.NoError(t, os.WriteFile(explicit, []byte("[server]\nsave = \"\"\n"), 0o600))
	cfg, err = loadConfigFile(explicit)
	assert.NoError(t, err)
	assert.True(t, cfg.Server.Save != nil && *cfg.Server.Save == "")

	valued := filepath.Join(dir, "valued.toml")
	assert.NoError(t, os.WriteFile(valued, []byte("[server]\nsave = \"900 1\"\n"), 0o600))
	cfg, err = loadConfigFile(valued)
	assert.NoError(t, err)
	assert.True(t, cfg.Server.Save != nil && *cfg.Server.Save == "900 1")
}

func TestLoadConfigFile_RejectsUnknownKey(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "boltdb.toml")
	assert.NoError(t, os.WriteFile(path, []byte("[server]\nunknown = true\n"), 0o600))
	_, err := loadConfigFile(path)
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "unknown keys"))
}

//nolint:paralleltest // mutates package-level flag vars; intentionally serial
func TestApplyConfigOverlay(t *testing.T) {
	// Restore process-global flags after the test; intentionally not parallel
	// because applyConfigOverlay mutates package-level flag variables.
	cfg := DefaultConfig()
	cfg.Server.Addr = ":7100"
	cfg.Server.Dir = "/tmp/overlay"
	cfg.Server.MaxClients = 300
	cfg.Server.Timeout = 45
	cfg.Memory.MaxInputBytes = "3GB"
	cfg.Memory.ClientOutputBufferLimit = "48MB"
	cfg.Replication.ReplicaOf = "127.0.0.1:7000"
	cfg.TLS.Cert = "/tmp/cert.pem"
	cfg.TLS.Require = true

	oldAddr, oldDir := *addrFlag, *dbPathFlag
	oldMax, oldTimeout := *maxClientsFlag, *idleTimeoutFlag
	oldInput, oldOutput := *maxInputBytesFlag, *clientOutputBufferLimit
	oldReplica, oldCert, oldRequire := *replicaofFlag, *tlsCertFlag, *tlsRequireFlag
	defer func() {
		*addrFlag, *dbPathFlag = oldAddr, oldDir
		*maxClientsFlag, *idleTimeoutFlag = oldMax, oldTimeout
		*maxInputBytesFlag, *clientOutputBufferLimit = oldInput, oldOutput
		*replicaofFlag, *tlsCertFlag, *tlsRequireFlag = oldReplica, oldCert, oldRequire
	}()

	seenFlags := map[string]bool{"addr": true} // CLI wins
	set := applyConfigOverlay(&cfg, seenFlags)
	assert.Equal(t, ":6337", *addrFlag)
	assert.Equal(t, "/tmp/overlay", *dbPathFlag)
	assert.Equal(t, 300, *maxClientsFlag)
	assert.Equal(t, 45, *idleTimeoutFlag)
	assert.Equal(t, int64(3<<30), *maxInputBytesFlag)
	assert.Equal(t, int64(48<<20), *clientOutputBufferLimit)
	assert.Equal(t, "127.0.0.1:7000", *replicaofFlag)
	assert.Equal(t, "/tmp/cert.pem", *tlsCertFlag)
	assert.True(t, *tlsRequireFlag)
	assert.False(t, set["addr"])
	assert.True(t, set["dir"])
}

// TestLoadConfigFile_MaxMemoryResidentFields 覆盖新字段的 TOML 加载：合法值原样
// 传递（规范化与非法回退由 server.InitRuntimeConfig 启动校验负责）。
func TestLoadConfigFile_MaxMemoryResidentFields(t *testing.T) {
	t.Parallel()
	validPath := filepath.Join(t.TempDir(), "valid.toml")
	validContent := `[server]
maxmemory-resident = "512mb"
maxmemory-strict = "YES"
`
	assert.NoError(t, os.WriteFile(validPath, []byte(validContent), 0o600))
	cfg, err := loadConfigFile(validPath)
	assert.NoError(t, err)
	assert.Equal(t, "512mb", cfg.Server.MaxMemoryResident)
	assert.Equal(t, "YES", cfg.Server.MaxMemoryStrict)

	invalidPath := filepath.Join(t.TempDir(), "invalid.toml")
	invalidContent := `[server]
maxmemory-resident = "bogus"
maxmemory-strict = "maybe"
`
	assert.NoError(t, os.WriteFile(invalidPath, []byte(invalidContent), 0o600))
	cfg, err = loadConfigFile(invalidPath)
	assert.NoError(t, err)
	assert.Equal(t, "bogus", cfg.Server.MaxMemoryResident)
	assert.Equal(t, "maybe", cfg.Server.MaxMemoryStrict)
}

func TestDumpConfigTemplateTo(t *testing.T) {
	t.Parallel()
	var buf strings.Builder
	dumpConfigTemplateTo(&buf)
	out := buf.String()
	assert.True(t, strings.Contains(out, "[server]"))
	assert.True(t, strings.Contains(out, "[memory]"))
	assert.True(t, strings.Contains(out, "[replication]"))
	assert.True(t, strings.Contains(out, "[tls]"))
	assert.True(t, strings.Contains(out, "boltDB --dump-config > boltdb.toml"))
	assert.True(t, strings.Contains(out, "maxmemory-resident = \"0\""))
	assert.True(t, strings.Contains(out, "maxmemory-strict = \"no\""))
	assert.False(t, strings.Contains(out, "backlog-size"))

	// The dumped template must load cleanly (no unknown keys, no syntax error).
	path := filepath.Join(t.TempDir(), "boltdb.toml")
	assert.Nil(t, os.WriteFile(path, []byte(out), 0o600))
	cfg, err := loadConfigFile(path)
	assert.Nil(t, err)
	assert.Equal(t, ":6337", cfg.Server.Addr)
	assert.Equal(t, "1GB", cfg.Memory.MaxInputBytes)
	assert.Equal(t, "", cfg.Server.MaxMemoryResident)
	assert.Equal(t, "", cfg.Server.MaxMemoryStrict)
}

func TestCheckNoPositionalArgs(t *testing.T) {
	t.Parallel()
	assert.Nil(t, checkNoPositionalArgs(nil))
	assert.Nil(t, checkNoPositionalArgs([]string{}))
	assert.NotNil(t, checkNoPositionalArgs([]string{"6379"}))
}

func TestDeployBoltDBTomlLoads(t *testing.T) {
	t.Parallel()
	path := filepath.Join("..", "..", "deploy", "boltdb.toml")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("deploy config missing: %v", err)
	}
	cfg, err := loadConfigFile(path)
	assert.Nil(t, err)
	assert.Equal(t, ":6337", cfg.Server.Addr)
	assert.Equal(t, "1GB", cfg.Memory.MaxInputBytes)
}

func TestLoadConfigFile_ACLAndReplicationAuth(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "boltdb.toml")
	content := `[acl]
users = [
  "user default on nopass ~* &* +@all",
  "user app on >secret ~app:* +get",
]

[replication]
replicaof = "127.0.0.1:6337"
masteruser = "replica-user"
masterauth = "replica-pass"
`
	assert.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	cfg, err := loadConfigFile(path)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(cfg.ACL.Users))
	assert.Equal(t, "replica-user", cfg.Replication.MasterUser)
	assert.Equal(t, "replica-pass", cfg.Replication.MasterAuth)
}

func TestLoadConfigFile_RejectsACLFileAndUsersTogether(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "boltdb.toml")
	content := "[acl]\nfile = \"/tmp/users.acl\"\nusers = [\"user default on nopass ~* &* +@all\"]\n"
	assert.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	_, err := loadConfigFile(path)
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "mutually exclusive"))
}
