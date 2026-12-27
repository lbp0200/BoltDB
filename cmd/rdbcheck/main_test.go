package main

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/store"
)

func createRDBFixture(t *testing.T) (string, string) {
	t.Helper()
	db, err := store.NewBadgerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Set("rdbcheck:cli", "value"); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path, err := backup.NewRDBBackupManager(db).Backup(dir)
	if err != nil {
		t.Fatalf("Backup: %v", err)
	}
	return dir, path
}

func TestRunListLatestValidate(t *testing.T) {
	dir, path := createRDBFixture(t)

	var out, errOut bytes.Buffer
	if code := run([]string{"list", dir}, &out, &errOut); code != 0 {
		t.Fatalf("list exit=%d stderr=%s", code, errOut.String())
	}
	if !strings.Contains(out.String(), path) {
		t.Fatalf("list output missing %q: %q", path, out.String())
	}

	out.Reset()
	if code := run([]string{"latest", dir}, &out, &errOut); code != 0 {
		t.Fatalf("latest exit=%d stderr=%s", code, errOut.String())
	}
	if strings.TrimSpace(out.String()) != path {
		t.Fatalf("latest output = %q, want %q", out.String(), path)
	}

	out.Reset()
	if code := run([]string{"validate", path}, &out, &errOut); code != 0 {
		t.Fatalf("validate exit=%d stderr=%s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "OK") {
		t.Fatalf("validate output = %q", out.String())
	}

	corrupt := path + ".corrupt"
	if err := os.WriteFile(corrupt, []byte("REDIS0009broken"), 0600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errOut.Reset()
	if code := run([]string{"validate", corrupt}, &out, &errOut); code == 0 {
		t.Fatalf("validate corrupt exit=0 stdout=%q", out.String())
	}
	if !strings.Contains(errOut.String(), "validate") {
		t.Fatalf("validate corrupt stderr = %q", errOut.String())
	}
}

func TestRunUsageAndDefaultBackupDir(t *testing.T) {
	dir, path := createRDBFixture(t)
	t.Setenv("BOLTDB_BACKUP_DIR", dir)

	var out, errOut bytes.Buffer
	if code := run([]string{"latest"}, &out, &errOut); code != 0 {
		t.Fatalf("latest default dir exit=%d stderr=%s", code, errOut.String())
	}
	if strings.TrimSpace(out.String()) != path {
		t.Fatalf("latest default output = %q, want %q", out.String(), path)
	}
	if code := run(nil, &out, &errOut); code == 0 {
		t.Fatal("no-arg usage returned exit 0")
	}
}
