package integration

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/zeebo/assert"
)

// TestSoakFeatureReplication 在持续主从负载下组合验证 C1/C2/C3：主节点真实淘汰并
// 传播 DEL、副本 apply 产生 RESP3 tracking 失效、自动 BGSAVE 落盘，最终全量比对。
func TestSoakFeatureReplication(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping feature replication soak in short mode")
	}
	if !soakEnvBool("SOAK_FEATURE_ENABLE") {
		t.Skip("feature soak: set SOAK_FEATURE_ENABLE=1 to run")
	}

	duration := soakFeatureDuration()
	clients := min(soakFeatureClients(), 20)
	dataWindow := soakFeatureDataWindow()
	seed := getSoakReplSeed()
	baseline := runtime.NumGoroutine()
	env := setupSoakReplicationWithWarmup(t, func(master, slave *redis.Client) {
		soakFeatureWarmupStandalone(t, master.Options().Addr)
		soakFeatureWarmupStandalone(t, slave.Options().Addr)
	})
	defer env.cleanup()
	master := newSoakFeatureLongClient(env.masterClient.Options().Addr)
	defer func() { _ = master.Close() }()
	slave := newSoakFeatureLongClient(env.slaveClient.Options().Addr)
	defer func() { _ = slave.Close() }()
	ctx := t.Context()
	serverVersion := soakFeatureServerVersion(t, master)
	t.Logf(
		"feature replication soak: server_version=%s duration=%v clients=%d data_window=%d seed=%d",
		serverVersion,
		duration,
		clients,
		dataWindow,
		seed,
	)

	// 用真实键确认 FULLRESYNC/增量复制已可用。
	assert.NoError(t, master.Set(ctx, "feature:repl:init", "ok", 0).Err())
	ok := testutil.Poll(ctx, 15*time.Second, func() bool {
		v, err := slave.Get(ctx, "feature:repl:init").Result()
		return err == nil && v == "ok"
	})
	assert.True(t, ok)

	saveRule := soakFeatureEnv("SOAK_FEATURE_SAVE", "10 10")
	for _, client := range []*redis.Client{master, slave} {
		assert.NoError(t, client.Do(ctx, "CONFIG", "SET", "maxmemory-policy", "allkeys-lru").Err())
		assert.NoError(t, client.Do(ctx, "CONFIG", "SET", "maxmemory-samples", "5").Err())
	}

	// 主从两侧已在启动复制前完成本地热身与清库；此处再按稳态 used 设限。

	// 种子数据同步到副本后，在底噪之上预留可配置的 Go/BGSAVE 瞬时余量；
	// 持续写入仍须真实触发淘汰，且任何 OOM 都判失败。
	seedVal := strings.Repeat("r", 8*1024)
	pipe := master.Pipeline()
	for i := range 48 {
		pipe.Set(ctx, fmt.Sprintf("feature:repl:seed:%02d", i), seedVal, 0)
	}
	_, err := pipe.Exec(ctx)
	assert.NoError(t, err)
	ok = testutil.Poll(ctx, 15*time.Second, func() bool {
		v, err := slave.Get(ctx, "feature:repl:seed:47").Result()
		return err == nil && v == seedVal
	})
	assert.True(t, ok)
	runtime.GC()
	memInfo, err := master.Info(ctx, "memory").Result()
	assert.NoError(t, err)
	used := soakFeatureInfoInt(t, memInfo, "used_memory")
	headroom := soakFeatureMemoryHeadroom()
	limit := used + headroom
	t.Logf("feature replication maxmemory: warm_used=%d headroom=%d limit=%d", used, headroom, limit)
	assert.NoError(t, master.Do(ctx, "CONFIG", "SET", "maxmemory", strconv.FormatInt(limit, 10)).Err())
	assert.NoError(t, master.Do(ctx, "CONFIG", "SET", "save", saveRule).Err())
	persistBefore, err := master.Info(ctx, "persistence").Result()
	assert.NoError(t, err)
	savesBefore := soakFeatureInfoInt(t, persistBefore, "rdb_saves")

	loadCtx, loadCancel := context.WithTimeout(ctx, duration)
	defer loadCancel()
	trackLoad := startSoakFeatureTrackingLoad(t, slave.Options().Addr, loadCtx, "feature:repl:hot:")

	var wg sync.WaitGroup
	var errsMu sync.Mutex
	var hardErrs []error
	var writes, hotWrites, lifecycleEvents atomic.Int64
	// 写客户端使用更长读超时：主节点 BGSAVE 持写栅栏时写命令排队，不能按
	// 默认 3s 读超时误判。
	loadMaster := redis.NewClient(&redis.Options{
		Addr:         master.Options().Addr,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 5 * time.Second,
		PoolSize:     2*clients + 8,
	})
	progressStop := startSoakFeatureProgress(
		t,
		master.Options().Addr,
		"feature replication",
		loadCtx,
		&writes,
		&hotWrites,
		&trackLoad.pushes,
	)

	// 固定执行一次真实复制断连，避免随机 chaos 在短 smoke 中从未触发。
	wg.Go(func() {
		delay := min(5*time.Second, max(time.Second, duration/5))
		timer := time.NewTimer(delay)
		select {
		case <-loadCtx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		n, err := loadMaster.Do(loadCtx, "CLIENT", "KILL", "TYPE", "slave").Int64()
		if err != nil || n == 0 {
			errsMu.Lock()
			hardErrs = append(hardErrs, fmt.Errorf("lifecycle CLIENT KILL slave: n=%d err=%v", n, err))
			errsMu.Unlock()
			loadCancel()
			return
		}
		lifecycleEvents.Add(1)
		t.Logf("feature replication lifecycle: killed %d slave connection(s)", n)
		const checkKey = "feature:repl:lifecycle:check"
		if err := loadMaster.Set(loadCtx, checkKey, "after-reconnect", 0).Err(); err != nil {
			errsMu.Lock()
			hardErrs = append(hardErrs, fmt.Errorf("lifecycle SET after reconnect: %w", err))
			errsMu.Unlock()
			loadCancel()
			return
		}
		if !testutil.Poll(loadCtx, 15*time.Second, func() bool {
			v, err := slave.Get(loadCtx, checkKey).Result()
			return err == nil && v == "after-reconnect"
		}) {
			errsMu.Lock()
			hardErrs = append(hardErrs, errors.New("replica did not resync after deterministic CLIENT KILL"))
			errsMu.Unlock()
			loadCancel()
		}
	})

	val := strings.Repeat("x", 1024)
	for id := range clients {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(seed)+uint64(id), 0x9e3779b97f4a7c15))
			seq := 0
			for loadCtx.Err() == nil {
				seq++
				key := fmt.Sprintf("feature:repl:data:%d:%d", id, seq)
				var opErr error
				switch seq % 10 {
				case 0:
					oldKey := fmt.Sprintf("feature:repl:data:%d:%d", id, max(1, seq-100))
					_, opErr = loadMaster.Del(loadCtx, oldKey).Result()
				case 1, 6:
					hotKey := fmt.Sprintf("feature:repl:hot:%d", rng.IntN(8))
					opErr = loadMaster.Set(loadCtx, hotKey, "hot", 0).Err()
					if opErr == nil {
						hotWrites.Add(1)
					}
				default:
					opErr = loadMaster.Set(loadCtx, key, val, 0).Err()
				}
				// 每轮都清理窗口外的旧 key（含 TTL 过期死键），避免旧死键在字典序前段
				// 形成超过 SampleKeys 单次扫描预算的连续死区导致 no_candidates。
				if opErr == nil && seq > dataWindow {
					oldKey := fmt.Sprintf("feature:repl:data:%d:%d", id, seq-dataWindow)
					_, opErr = loadMaster.Del(loadCtx, oldKey).Result()
				}
				if opErr == nil {
					writes.Add(1)
				} else if loadCtx.Err() == nil && !soakShutdownClientErr(opErr) {
					if strings.Contains(opErr.Error(), "OOM command") {
						soakFeatureLogOOMContext(
							t,
							master.Options().Addr,
							fmt.Sprintf("replication OOM writer=%d seq=%d", id, seq),
						)
					}
					errsMu.Lock()
					hardErrs = append(hardErrs, fmt.Errorf("writer %d seq %d: %w", id, seq, opErr))
					errsMu.Unlock()
					// 首个硬错误即结束负载，避免已必败的长时间 soak 继续空转。
					loadCancel()
				}
				time.Sleep(time.Duration(30+rng.IntN(30)) * time.Millisecond)
			}
		})
	}
	wg.Wait()
	loadCancel()
	progressStop()
	_ = loadMaster.Close()
	assert.NoError(t, trackLoad.stop())
	assert.True(t, writes.Load() > 0)
	assert.True(t, hotWrites.Load() > 0)
	assert.True(t, lifecycleEvents.Load() > 0)
	assert.True(t, trackLoad.pushes.Load() > 0)
	errsMu.Lock()
	for _, hardErr := range hardErrs {
		t.Errorf("feature replication load error: %v", hardErr)
	}
	assert.Equal(t, 0, len(hardErrs))
	errsMu.Unlock()

	converged := waitReplicationConvergence(ctx, t, master, slave, 30*time.Second)
	if err := soakReplConvergenceError(converged, true); err != nil {
		t.Errorf("feature replication soak: %v", err)
	}
	masterStats, err := master.Info(ctx, "stats").Result()
	assert.NoError(t, err)
	slaveStats, err := slave.Info(ctx, "stats").Result()
	assert.NoError(t, err)
	masterEvicted := soakFeatureInfoInt(t, masterStats, "evicted_keys")
	slaveEvicted := soakFeatureInfoInt(t, slaveStats, "evicted_keys")
	assert.True(t, masterEvicted > 0)
	assert.Equal(t, int64(0), slaveEvicted)

	// 严格全量 key/type/value 比对，非 2000 条采样。
	compareDatasets(t, master, slave, true, true)

	var savesAfter int64
	ok = testutil.Poll(ctx, 60*time.Second, func() bool {
		info, ierr := master.Info(ctx, "persistence").Result()
		if ierr != nil {
			return false
		}
		savesAfter = soakFeatureInfoInt(t, info, "rdb_saves")
		return savesAfter > savesBefore &&
			soakFeatureInfoString(info, "rdb_last_bgsave_status") == "ok" &&
			soakFeatureInfoString(info, "rdb_bgsave_in_progress") == "0"
	})
	assert.True(t, ok)
	assert.NoError(t, master.Ping(ctx).Err())
	assert.NoError(t, slave.Ping(ctx).Err())
	t.Logf(
		"feature replication triggers: writes=%d hot_writes=%d invalidations=%d "+
			"lifecycle_events=%d master_evicted=%d slave_evicted=%d rdb_saves=%d",
		writes.Load(),
		hotWrites.Load(),
		trackLoad.pushes.Load(),
		lifecycleEvents.Load(),
		masterEvicted,
		slaveEvicted,
		savesAfter,
	)

	env.cleanup()
	soakReplCheckLeak(t, "feature-replication", baseline, 30)
}
