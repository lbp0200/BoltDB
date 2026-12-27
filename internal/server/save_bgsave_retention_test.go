package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/lbp0200/BoltDB/internal/proto"
)

func TestMaxRDBSnapshotsConfigAndSave(t *testing.T) {
	t.Parallel()
	h, state, backupDir := setupSaveTestHandler(t)
	if got := saveTestConfigValue(t, h, state, "max-rdb-snapshots"); got != "0" {
		t.Fatalf("default max-rdb-snapshots = %q, want 0", got)
	}
	if err := os.MkdirAll(backupDir, 0750); err != nil {
		t.Fatal(err)
	}
	oldPath := filepath.Join(backupDir, "dump_20000101_000000.rdb")
	if err := os.WriteFile(oldPath, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}

	resp := adminExec(t, h, state, "CONFIG", "SET", "max-rdb-snapshots", "1")
	if resp != proto.OK {
		t.Fatalf("CONFIG SET max-rdb-snapshots = %#v", resp)
	}
	if got := saveTestConfigValue(t, h, state, "max-rdb-snapshots"); got != "1" {
		t.Fatalf("effective max-rdb-snapshots = %q, want 1", got)
	}
	for _, value := range []string{"-1", "invalid"} {
		resp := adminExec(t, h, state, "CONFIG", "SET", "max-rdb-snapshots", value)
		if _, ok := resp.(*proto.Error); !ok {
			t.Fatalf("CONFIG SET invalid value %q = %#v, want error", value, resp)
		}
	}
	if got := saveTestConfigValue(t, h, state, "max-rdb-snapshots"); got != "1" {
		t.Fatalf("invalid SET changed effective value to %q", got)
	}

	if resp := adminExec(t, h, state, "SAVE"); resp != proto.OK {
		t.Fatalf("SAVE = %#v", resp)
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("old snapshot was not pruned: %v", err)
	}
	files := saveTestRDBFiles(t, backupDir)
	if len(files) != 1 || files[0] == "dump_20000101_000000.rdb" {
		t.Fatalf("remaining RDB files = %v, want only current snapshot", files)
	}
	if got := saveTestInfoField(t, h, state, "persistence", "rdb_snapshots_pruned"); got != "1" {
		t.Fatalf("rdb_snapshots_pruned = %q, want 1", got)
	}
	if got := saveTestInfoField(t, h, state, "persistence", "rdb_snapshot_prune_errors"); got != "0" {
		t.Fatalf("rdb_snapshot_prune_errors = %q, want 0", got)
	}
}

func TestMaxRDBSnapshotsStartupAndRewrite(t *testing.T) {
	t.Parallel()
	h, state, _ := setupSaveTestHandler(t)
	h.InitRuntimeConfig(map[string]string{"max-rdb-snapshots": "3"})
	if got := saveTestConfigValue(t, h, state, "max-rdb-snapshots"); got != "3" {
		t.Fatalf("startup max-rdb-snapshots = %q, want 3", got)
	}
	h.InitRuntimeConfig(map[string]string{"max-rdb-snapshots": "invalid"})
	if got := saveTestConfigValue(t, h, state, "max-rdb-snapshots"); got != "0" {
		t.Fatalf("invalid startup max-rdb-snapshots = %q, want fallback 0", got)
	}

	resp := adminExec(t, h, state, "CONFIG", "SET", "max-rdb-snapshots", "4")
	if resp != proto.OK {
		t.Fatalf("CONFIG SET max-rdb-snapshots = %#v", resp)
	}
	configPath := filepath.Join(t.TempDir(), "boltdb.toml")
	if err := os.WriteFile(configPath, []byte("[server]\naddr = \":6337\"\n"), 0600); err != nil {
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
	if !strings.Contains(string(data), "max-rdb-snapshots") {
		t.Fatalf("rewritten config missing max-rdb-snapshots:\n%s", data)
	}
	var parsed struct {
		Server struct {
			MaxRDBSnapshots string `toml:"max-rdb-snapshots"`
		} `toml:"server"`
	}
	if _, err := toml.Decode(string(data), &parsed); err != nil {
		t.Fatalf("rewritten config is invalid TOML: %v", err)
	}
	if parsed.Server.MaxRDBSnapshots != "4" {
		t.Fatalf("rewritten max-rdb-snapshots = %q, want 4", parsed.Server.MaxRDBSnapshots)
	}
}
