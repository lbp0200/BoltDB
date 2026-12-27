package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/lbp0200/BoltDB/internal/proto"
)

func TestLoadLatestRDBConfig(t *testing.T) {
	t.Parallel()
	h, state, _ := setupSaveTestHandler(t)
	if got := saveTestConfigValue(t, h, state, "load-latest-rdb"); got != "off" {
		t.Fatalf("default load-latest-rdb = %q, want off", got)
	}
	resp := adminExec(t, h, state, "CONFIG", "SET", "load-latest-rdb", "ON-STARTUP")
	if resp != proto.OK {
		t.Fatalf("CONFIG SET load-latest-rdb = %#v", resp)
	}
	if got := saveTestConfigValue(t, h, state, "load-latest-rdb"); got != "on-startup" {
		t.Fatalf("effective load-latest-rdb = %q, want on-startup", got)
	}
	for _, value := range []string{"yes", "on", "invalid"} {
		resp := adminExec(t, h, state, "CONFIG", "SET", "load-latest-rdb", value)
		if _, ok := resp.(*proto.Error); !ok {
			t.Fatalf("CONFIG SET invalid value %q = %#v, want error", value, resp)
		}
	}
	if got := saveTestConfigValue(t, h, state, "load-latest-rdb"); got != "on-startup" {
		t.Fatalf("invalid SET changed effective value to %q", got)
	}

	h.InitRuntimeConfig(map[string]string{"load-latest-rdb": "invalid"})
	if got := saveTestConfigValue(t, h, state, "load-latest-rdb"); got != "off" {
		t.Fatalf("invalid startup load-latest-rdb = %q, want fallback off", got)
	}
	resp = adminExec(t, h, state, "CONFIG", "SET", "load-latest-rdb", "on-startup")
	if resp != proto.OK {
		t.Fatalf("CONFIG SET load-latest-rdb = %#v", resp)
	}
	configPath := filepath.Join(t.TempDir(), "boltdb.toml")
	if err := os.WriteFile(configPath, []byte("[server]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	h.ConfigPath = configPath
	if resp := adminExec(t, h, state, "CONFIG", "REWRITE"); resp != proto.OK {
		t.Fatalf("CONFIG REWRITE = %#v", resp)
	}
	data, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Server struct {
			LoadLatestRDB string `toml:"load-latest-rdb"`
		} `toml:"server"`
	}
	if _, err := toml.Decode(string(data), &parsed); err != nil {
		t.Fatalf("rewritten config is invalid TOML: %v", err)
	}
	if parsed.Server.LoadLatestRDB != "on-startup" {
		t.Fatalf("rewritten load-latest-rdb = %q, want on-startup", parsed.Server.LoadLatestRDB)
	}
}
