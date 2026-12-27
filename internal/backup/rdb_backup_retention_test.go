package backup

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

type rdbRetentionSetter interface {
	SetMaxRDBSnapshots(int64)
}

type rdbRetentionStats interface {
	RDBSnapshotRetentionStats() (int64, int64)
}

func setRDBRetentionForTest(t *testing.T, target any, keep int64) {
	t.Helper()
	setter, ok := target.(rdbRetentionSetter)
	if !ok {
		t.Fatalf("%T does not expose RDB snapshot retention", target)
	}
	setter.SetMaxRDBSnapshots(keep)
}

func writeRDBRetentionFixture(t *testing.T, dir, name string, mtime time.Time) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("snapshot"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	return path
}

func managedRDBSnapshotNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "dump_") {
			continue
		}
		if strings.HasSuffix(entry.Name(), ".rdb") || strings.HasSuffix(entry.Name(), ".rdb.gz") {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	return names
}

func TestRDBSnapshotRetentionDefaultUnlimited(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	rbm := NewRDBBackupManager(s)
	dir := t.TempDir()
	old := writeRDBRetentionFixture(t, dir, "dump_20000101_000000.rdb", time.Now().Add(-time.Hour))

	current, err := rbm.Backup(dir)
	if err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if _, err := os.Stat(old); err != nil {
		t.Fatalf("default retention removed old snapshot: %v", err)
	}
	if _, err := os.Stat(current); err != nil {
		t.Fatalf("current snapshot missing: %v", err)
	}
	if got := len(managedRDBSnapshotNames(t, dir)); got != 2 {
		t.Fatalf("managed snapshot count = %d, want 2", got)
	}
}

func TestRDBSnapshotRetentionKeepsLatestAndLimit(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	rbm := NewRDBBackupManager(s)
	dir := t.TempDir()
	now := time.Now()
	oldest := writeRDBRetentionFixture(t, dir, "dump_20000101_000000.rdb", now.Add(-3*time.Hour))
	newestOld := writeRDBRetentionFixture(t, dir, "dump_20000102_000000.rdb", now.Add(-2*time.Hour))
	manual := writeRDBRetentionFixture(t, dir, "manual.rdb", now.Add(-4*time.Hour))
	temporary := writeRDBRetentionFixture(t, dir, ".dump-incomplete.rdb.tmp", now)
	setRDBRetentionForTest(t, rbm, 2)

	current, err := rbm.Backup(dir)
	if err != nil {
		t.Fatalf("Backup: %v", err)
	}
	for _, path := range []string{current, newestOld, manual, temporary} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("required file %s missing: %v", path, err)
		}
	}
	if _, err := os.Stat(oldest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oldest managed snapshot was not pruned: err=%v", err)
	}
	if got := len(managedRDBSnapshotNames(t, dir)); got != 2 {
		t.Fatalf("managed snapshot count = %d, want 2", got)
	}
	stats, ok := any(rbm).(rdbRetentionStats)
	if !ok {
		t.Fatal("RDBBackupManager does not expose retention stats")
	}
	pruned, pruneErrors := stats.RDBSnapshotRetentionStats()
	if pruned != 1 || pruneErrors != 0 {
		t.Fatalf("retention stats = (%d, %d), want (1, 0)", pruned, pruneErrors)
	}
}

func TestRDBSnapshotRetentionNotRunAfterFailedSave(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	dir := t.TempDir()
	bm := NewBackupManager(s, dir)
	old := writeRDBRetentionFixture(t, dir, "dump_20000101_000000.rdb", time.Now().Add(-time.Hour))
	setRDBRetentionForTest(t, bm, 1)
	bm.saveOverride = func() error { return errors.New("injected save failure") }

	if err := bm.Save(); err == nil {
		t.Fatal("Save succeeded despite injected failure")
	}
	if _, err := os.Stat(old); err != nil {
		t.Fatalf("failed SAVE triggered retention: %v", err)
	}
}
