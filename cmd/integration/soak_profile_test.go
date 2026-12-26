package integration

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/zeebo/assert"
)

func TestSoakReplConvergenceGate(t *testing.T) {
	assert.NoError(t, soakReplConvergenceError(true, true))
	assert.NoError(t, soakReplConvergenceError(true, false))
	assert.NoError(t, soakReplConvergenceError(false, false))
	assert.Error(t, soakReplConvergenceError(false, true))
}

func TestSoakReplEnvHelpers(t *testing.T) {
	t.Setenv("SOAK_REPL_SEED", "424242")
	assert.Equal(t, int64(424242), getSoakReplSeed())

	t.Setenv("SOAK_REPL_STRICT_CONVERGENCE", "1")
	t.Setenv("SOAK_REPL_FULL_COMPARE", "true")
	t.Setenv("SOAK_REPL_STRICT_LIFECYCLE", "yes")
	t.Setenv("SOAK_REPL_STRICT_EQUALITY", "on")
	assert.True(t, soakReplStrictConvergence())
	assert.True(t, soakReplFullCompare())
	assert.True(t, soakReplStrictLifecycle())
	assert.True(t, soakReplStrictEquality())

	for _, env := range []string{
		"SOAK_REPL_STRICT_CONVERGENCE",
		"SOAK_REPL_FULL_COMPARE",
		"SOAK_REPL_STRICT_LIFECYCLE",
		"SOAK_REPL_STRICT_EQUALITY",
	} {
		t.Setenv(env, "0")
	}
	assert.False(t, soakReplStrictConvergence())
	assert.False(t, soakReplFullCompare())
	assert.False(t, soakReplStrictLifecycle())
	assert.False(t, soakReplStrictEquality())

	t.Setenv("SOAK_REPL_SEED", "not-a-number")
	assert.True(t, getSoakReplSeed() > 0)
}

// TestCompareDatasetsCoreFullCompare 验证 fullCompare=false 时按 2000 采样上限，
// fullCompare=true 时比较全部 common keys（发版 feature profile 必须全量）。
func TestCompareDatasetsCoreFullCompare(t *testing.T) {
	srv := StartIsolatedServer(t)
	ctx := t.Context()

	const total = 2100
	pipe := srv.Client.Pipeline()
	for i := range total {
		pipe.Set(ctx, fmt.Sprintf("cmp:key:%04d", i), "v", 0)
	}
	_, err := pipe.Exec(ctx)
	assert.NoError(t, err)

	diff, err := compareDatasetsCore(ctx, srv.Client, srv.Client, false)
	assert.NoError(t, err)
	assert.Equal(t, total, diff.CommonKeys)
	assert.Equal(t, 2000, diff.Compared)
	assert.Equal(t, 0, diff.ReadErrors)
	assert.True(t, !diff.divergent())

	diff, err = compareDatasetsCore(ctx, srv.Client, srv.Client, true)
	assert.NoError(t, err)
	assert.Equal(t, total, diff.CommonKeys)
	assert.Equal(t, total, diff.Compared)
	assert.Equal(t, 0, diff.ReadErrors)
	assert.True(t, !diff.divergent())
}

// TestSoakReplicationCleanupIdempotent 验证 setupSoakReplication 的清理会停掉复制
// reconnector/handler 并回收 goroutine，且重复调用 cleanup 安全。
func TestSoakReplicationCleanupIdempotent(t *testing.T) {
	baseline := runtime.NumGoroutine()
	env := setupSoakReplication(t)
	env.cleanup()
	env.cleanup()

	ok := testutil.Poll(t.Context(), 3*time.Second, func() bool {
		return runtime.NumGoroutine() <= baseline+8
	})
	if !ok {
		t.Fatalf("goroutine leak after soak replication cleanup: baseline=%d final=%d",
			baseline, runtime.NumGoroutine())
	}
}
