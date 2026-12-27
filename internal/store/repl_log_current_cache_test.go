package store

import (
	"errors"
	"testing"

	"github.com/dgraph-io/badger/v4"
)

func TestReplLogCurrentTSCacheTracksCommitAndClear(t *testing.T) {
	s := setupTestStore(t)

	initial, err := s.ReplLogCurrentTS()
	if err != nil || initial != 0 {
		t.Fatalf("empty current ts = %d, err=%v; want 0", initial, err)
	}
	if err := s.Set("cache:key", "v"); err != nil {
		t.Fatal(err)
	}
	first, err := s.ReplLogCurrentTS()
	if err != nil || first == 0 {
		t.Fatalf("first current ts = %d, err=%v; want a committed log ts", first, err)
	}
	for range 100 {
		got, err := s.ReplLogCurrentTS()
		if err != nil || got != first {
			t.Fatalf("cached current ts = %d, err=%v; want %d", got, err, first)
		}
	}

	if err := s.ClearAllData(); err != nil {
		t.Fatal(err)
	}
	cleared, err := s.ReplLogCurrentTS()
	if err != nil || cleared != 0 {
		t.Fatalf("current ts after ClearAllData = %d, err=%v; want 0", cleared, err)
	}
	if err := s.Set("cache:key:after-clear", "v"); err != nil {
		t.Fatal(err)
	}
	second, err := s.ReplLogCurrentTS()
	if err != nil || second <= first {
		t.Fatalf("current ts after clear and rewrite = %d, err=%v; want > %d", second, err, first)
	}

	wantErr := errors.New("injected commit failure")
	if err := s.commitTS(func(txn *badger.Txn) error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("failed commit error = %v, want %v", err, wantErr)
	}
	failedTS, err := s.ReplLogCurrentTS()
	if err != nil || failedTS <= second {
		t.Fatalf("current ts after NOOP tombstone = %d, err=%v; want > %d", failedTS, err, second)
	}
}

func TestReplLogCurrentTSCacheReinitializesAfterReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := NewBotreonStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("reopen:key", "v"); err != nil {
		t.Fatal(err)
	}
	before, err := s.ReplLogCurrentTS()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := NewBotreonStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	after, err := reopened.ReplLogCurrentTS()
	if err != nil || after != before {
		t.Fatalf("current ts after reopen = %d, err=%v; want %d", after, err, before)
	}
}
