package backup

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeSnapshotFile(t *testing.T, path string, mtime time.Time, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func TestListManagedRDBSnapshotsOrderAndFilter(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	now := time.Now()
	old := filepath.Join(dir, "dump_20000101_000000.rdb")
	newer := filepath.Join(dir, "dump_20000102_000000.rdb")
	gz := filepath.Join(dir, "dump_20000103_000000.rdb.gz")
	writeSnapshotFile(t, old, now.Add(-3*time.Hour), "old")
	writeSnapshotFile(t, newer, now.Add(-time.Hour), "newer")
	writeSnapshotFile(t, gz, now, "gz")
	writeSnapshotFile(t, filepath.Join(dir, "manual.rdb"), now, "manual")
	writeSnapshotFile(t, filepath.Join(dir, ".dump-x.rdb.tmp"), now, "tmp")
	if err := os.Mkdir(filepath.Join(dir, "dump_dir.rdb"), 0750); err != nil {
		t.Fatal(err)
	}

	snapshots, err := ListManagedRDBSnapshots(dir)
	if err != nil {
		t.Fatalf("ListManagedRDBSnapshots: %v", err)
	}
	if len(snapshots) != 3 {
		t.Fatalf("snapshot count = %d, want 3: %#v", len(snapshots), snapshots)
	}
	if snapshots[0].Path != gz || snapshots[1].Path != newer || snapshots[2].Path != old {
		t.Fatalf("snapshot order = %#v", snapshots)
	}
	latest, err := LatestRDBSnapshot(dir)
	if err != nil {
		t.Fatalf("LatestRDBSnapshot: %v", err)
	}
	if latest != gz {
		t.Fatalf("latest = %q, want %q", latest, gz)
	}
}

func TestValidateRDBSnapshotAcceptsValidAndRejectsCorrupt(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	if err := store.Set("rdbcheck:key", "value"); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir()
	snapshot, err := NewRDBBackupManager(store).Backup(backupDir)
	if err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if err := ValidateRDBSnapshot(snapshot); err != nil {
		t.Fatalf("ValidateRDBSnapshot(valid): %v", err)
	}

	corrupt := filepath.Join(t.TempDir(), "dump_corrupt.rdb")
	writeSnapshotFile(t, corrupt, time.Now(), "REDIS0009not-a-valid-rdb")
	if err := ValidateRDBSnapshot(corrupt); err == nil {
		t.Fatal("ValidateRDBSnapshot(corrupt) succeeded, want error")
	}
}

func TestLatestRDBSnapshotRejectsEmptyDirectory(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if _, err := LatestRDBSnapshot(dir); err == nil {
		t.Fatal("LatestRDBSnapshot(empty) succeeded, want error")
	}
	if _, err := LatestRDBSnapshot(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("LatestRDBSnapshot(missing) succeeded, want error")
	}
}
