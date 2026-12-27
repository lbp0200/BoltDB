package backup

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
)

type startupRDBRestorer interface {
	RestoreLatestRDBOnStartup(string, bool) (string, bool, error)
}

func callStartupRDBRestore(
	t *testing.T,
	rm *RestoreManager,
	backupDir string,
	enabled bool,
) (string, bool, error) {
	t.Helper()
	restorer, ok := any(rm).(startupRDBRestorer)
	if !ok {
		t.Fatal("RestoreManager does not support startup RDB restore")
	}
	return restorer.RestoreLatestRDBOnStartup(backupDir, enabled)
}

func writeStartupRDBSnapshot(
	t *testing.T,
	dir string,
	name string,
	key string,
	value string,
	mtime time.Time,
) string {
	t.Helper()
	source := setupTestStore(t)
	if err := source.Set(key, value); err != nil {
		t.Fatal(err)
	}
	rbm := NewRDBBackupManager(source)
	generated, err := rbm.Backup(dir)
	if err != nil {
		t.Fatalf("Backup: %v", err)
	}
	path := filepath.Join(dir, name)
	if err := os.Rename(generated, path); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestStartupRestoreLatestRDB(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	now := time.Now()
	writeStartupRDBSnapshot(t, dir, "dump_20000101_000000.rdb", "old:key", "old", now.Add(-time.Hour))
	latest := writeStartupRDBSnapshot(t, dir, "dump_20000102_000000.rdb", "new:key", "new", now)
	target := setupTestStore(t)
	rm := NewRestoreManager(target)

	path, restored, err := callStartupRDBRestore(t, rm, dir, true)
	if err != nil {
		t.Fatalf("RestoreLatestRDBOnStartup: %v", err)
	}
	if !restored || path != latest {
		t.Fatalf("restore result = (%q, %v), want (%q, true)", path, restored, latest)
	}
	if _, err := target.Get("old:key"); err == nil {
		t.Fatal("older snapshot was loaded instead of latest")
	}
	if got, err := target.Get("new:key"); err != nil || got != "new" {
		t.Fatalf("new:key = %q, %v; want new", got, err)
	}

	if err := target.Set("new:key", "changed"); err != nil {
		t.Fatal(err)
	}
	_, restored, err = callStartupRDBRestore(t, rm, dir, true)
	if err != nil || restored {
		t.Fatalf("non-empty startup restore = (restored=%v, err=%v), want skip", restored, err)
	}
	if got, err := target.Get("new:key"); err != nil || got != "changed" {
		t.Fatalf("existing data overwritten: %q, %v", got, err)
	}
}

func TestStartupRestoreDoesNotOverwriteExisting(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeStartupRDBSnapshot(t, dir, "dump_20000101_000000.rdb", "snapshot:key", "snapshot", time.Now())
	target := setupTestStore(t)
	if err := target.Set("existing:key", "existing"); err != nil {
		t.Fatal(err)
	}

	_, restored, err := callStartupRDBRestore(t, NewRestoreManager(target), dir, true)
	if err != nil || restored {
		t.Fatalf("existing-data restore = (restored=%v, err=%v), want skip", restored, err)
	}
	if got, err := target.Get("existing:key"); err != nil || got != "existing" {
		t.Fatalf("existing:key = %q, %v", got, err)
	}
	if _, err := target.Get("snapshot:key"); err == nil {
		t.Fatal("snapshot was merged into non-empty store")
	}
}

func TestStartupRestoreRejectsCorruptLatestWithoutWrites(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	now := time.Now()
	writeStartupRDBSnapshot(t, dir, "dump_20000101_000000.rdb", "old:key", "old", now.Add(-time.Hour))
	corrupt := filepath.Join(dir, "dump_20000102_000000.rdb")
	if err := os.WriteFile(corrupt, []byte("REDIS0009corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(corrupt, now, now); err != nil {
		t.Fatal(err)
	}
	target := setupTestStore(t)

	_, restored, err := callStartupRDBRestore(t, NewRestoreManager(target), dir, true)
	if err == nil || restored {
		t.Fatalf("corrupt latest restore = (restored=%v, err=%v), want failure", restored, err)
	}
	size, err := target.DBSize()
	if err != nil || size != 0 {
		t.Fatalf("corrupt restore left data: size=%d err=%v", size, err)
	}
}

func TestStartupRestoreSkipsLogicallyEmptyWithPhysicalRecords(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeStartupRDBSnapshot(t, dir, "dump_20000101_000000.rdb", "snapshot:key", "snapshot", time.Now())
	target := setupTestStore(t)
	if err := target.SetEX("expired:key", "expired", 1); err != nil {
		t.Fatal(err)
	}
	size := int64(-1)
	var sizeErr error
	expired := testutil.Poll(t.Context(), 3*time.Second, func() bool {
		size, sizeErr = target.DBSize()
		return sizeErr == nil && size == 0
	})
	if !expired {
		t.Fatalf("expired fixture DBSize = %d, %v; want 0", size, sizeErr)
	}

	_, restored, err := callStartupRDBRestore(t, NewRestoreManager(target), dir, true)
	if err != nil || restored {
		t.Fatalf("expired physical-record restore = (restored=%v, err=%v), want skip", restored, err)
	}
	if _, err := target.Get("snapshot:key"); err == nil {
		t.Fatal("snapshot overwrote physically non-empty store")
	}
}

func TestStartupRestoreDisabledAndMissingSnapshot(t *testing.T) {
	t.Parallel()
	target := setupTestStore(t)
	rm := NewRestoreManager(target)
	missingDir := filepath.Join(t.TempDir(), "missing")

	_, restored, err := callStartupRDBRestore(t, rm, missingDir, false)
	if err != nil || restored {
		t.Fatalf("disabled restore = (restored=%v, err=%v), want no-op", restored, err)
	}
	_, restored, err = callStartupRDBRestore(t, rm, missingDir, true)
	if err == nil || restored {
		t.Fatalf("enabled missing snapshot = (restored=%v, err=%v), want error", restored, err)
	}
}
