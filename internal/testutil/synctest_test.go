package testutil

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// TestPollWithSynctest exercises Poll on the deterministic testing/synctest
// clock. Real socket-backed integration tests intentionally continue using
// Poll with deadlines; only pure time-based helpers are good synctest
// candidates.
func TestPollWithSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ready atomic.Bool
		go func() {
			time.Sleep(500 * time.Millisecond)
			ready.Store(true)
		}()
		if !Poll(t.Context(), time.Second, func() bool { return ready.Load() }) {
			t.Fatal("Poll did not observe condition becoming true")
		}
		synctest.Wait()
		if !ready.Load() {
			t.Fatal("background goroutine did not advance")
		}
	})
}
