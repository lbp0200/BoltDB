package regressions

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/monitor"
)

// TestRegressionRdbConcurrentConfigChange verifies that triggering BGSAVE
// while writing data and issuing CONFIG SET does not corrupt the database
// or cause the server to crash.
//
// Note: CONFIG SET is currently a no-op in BoltDB (returns OK without
// applying). This test verifies the command doesn't interfere with BGSAVE.
//
// Expected: BGSAVE completes, server healthy, data consistent.
func TestRegressionRdbConcurrentConfigChange(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping heavy regression in short mode")
	}

	srv := StartRegression(t)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	pm := srv.NewMonitor(3 * time.Second)
	pm.Start(ctx, 3*time.Second)

	time.Sleep(2 * time.Second)
	baseline := runtime.NumGoroutine()

	// Phase 1: seed data
	t.Log("rdb-config: phase 1 — seed data")
	for i := range 200 {
		key := "rdb:seed:" + string(rune('A'+i%26)) + string(rune('0'+i/26))
		srv.Client.Set(
			ctx,
			key,
			"value",
			0,
		)
	}
	t.Log("rdb-config: seeded 200 keys")

	// Phase 2: concurrent BGSAVE + writes + CONFIG SET
	t.Log("rdb-config: phase 2 — concurrent BGSAVE + writes + CONFIG SET")
	errCh := make(chan error, 100)

	// Background writers
	loadDone := make(chan struct{})
	go func() {
		srv.RunLoad(
			ctx,
			6,
			40*time.Second,
			errCh,
		)
		close(loadDone)
	}()

	// Issue BGSAVE 3 times with CONFIG SET in between
	for i := range 3 {
		// BGSAVE
		result, err := srv.Client.Do(ctx, "BGSAVE").Result()
		if err != nil {
			t.Logf("rdb-config: BGSAVE %d error: %v", i+1, err)
		} else {
			t.Logf("rdb-config: BGSAVE %d result: %v", i+1, result)
		}

		// CONFIG SET：C2/C3 起这些参数已不再是 no-op（maxmemory=1 字节会 OOM、
		// save "1" 非法、appendonly 仅接受 no），按新语义断言合法值生效与非法值拒绝。
		if _, err := srv.Client.Do(ctx, "CONFIG", "SET", "maxmemory", "0").Result(); err != nil {
			t.Errorf("rdb-config: CONFIG SET maxmemory 0: %v", err)
		}
		if _, err := srv.Client.Do(ctx, "CONFIG", "SET", "save", "3600 1").Result(); err != nil {
			t.Errorf("rdb-config: CONFIG SET save 3600 1: %v", err)
		}
		if _, err := srv.Client.Do(ctx, "CONFIG", "SET", "appendonly", "no").Result(); err != nil {
			t.Errorf("rdb-config: CONFIG SET appendonly no: %v", err)
		}
		for _, tc := range []struct{ param, val string }{
			// maxmemory=1 是合法字节数（会立即导致后续写 OOM），不得混入拒绝清单。
			{"save", "1"},
			{"appendonly", "1"},
		} {
			if _, err := srv.Client.Do(ctx, "CONFIG", "SET", tc.param, tc.val).Result(); err == nil {
				t.Errorf("rdb-config: CONFIG SET %s=%s unexpectedly accepted", tc.param, tc.val)
			}
		}

		time.Sleep(5 * time.Second)
	}

	// Phase 3: wait for writers to finish
	t.Log("rdb-config: phase 3 — drain")
	<-loadDone
	close(errCh)

	errCount := 0
	for err := range errCh {
		if errCount == 0 {
			t.Logf("rdb-config: first error: %v", err)
		}
		errCount++
	}

	// Convergence barrier
	var barrierOk bool
	for range 10 {
		if pm.Latest().Goroutines > 0 {
			barrierOk = true
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !barrierOk {
		t.Log("rdb-config: WARN — barrier timeout")
	}

	pm.LogSummary(t)

	assertion := monitor.DefaultDegradationAssertion()
	assertion.MaxGoroutineDelta = 30
	assertion.MaxActiveRetries = 50
	level := pm.CheckDegradation(t, assertion, baseline)

	t.Logf("rdb-config: degradation=%s errors=%d", level, errCount)

	// Verify data integrity
	srv.Client.Set(
		ctx,
		"rdb:final",
		"check",
		0,
	)
	val, err := srv.Client.Get(ctx, "rdb:final").Result()
	if err != nil || val != "check" {
		t.Errorf("rdb-config: post-test read failed: %v", err)
	} else {
		t.Log("rdb-config: PASS: server functional after BGSAVE + CONFIG SET storm")
	}

	if err := srv.DB.Check(); err != nil {
		t.Errorf("rdb-config: DB check: %v", err)
	} else {
		t.Log("rdb-config: PASS: DB integrity check")
	}
}
