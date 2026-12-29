package integration

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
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

func soakFeatureDuration() time.Duration {
	raw := strings.TrimSpace(os.Getenv("SOAK_FEATURE_DURATION"))
	if raw == "" {
		return 2 * time.Minute
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 2 * time.Minute
	}
	return d
}

func soakFeatureClients() int {
	raw := strings.TrimSpace(os.Getenv("SOAK_FEATURE_CLIENTS"))
	if raw == "" {
		return 10
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 10
	}
	if n > 100 {
		return 100
	}
	return n
}

func soakFeatureEnv(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

// soakFeatureMemoryHeadroom leaves room for Go heap/BGSAVE transient allocations
// while keeping the limit low enough for sustained writes to cause real eviction.
// soakFeatureDataWindow 是长时 feature soak 每个写客户端保留的 data key 序号窗口。
// 旧 key 通过 DEL 显式删除（物理删除，不产生 TTL 过期死键），避免 8h 键数、
// 内存与 compaction 开销持续增长，同时保持持续写入/淘汰/BGSAVE/复制负载。
const defaultSoakFeatureDataWindow = 10000

func soakFeatureDataWindow() int {
	raw := strings.TrimSpace(os.Getenv("SOAK_FEATURE_DATA_WINDOW"))
	if raw == "" {
		return defaultSoakFeatureDataWindow
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return defaultSoakFeatureDataWindow
	}
	return n
}

func soakFeatureMemoryHeadroom() int64 {
	const defaultHeadroom = 64 * 1024 * 1024
	raw := strings.TrimSpace(os.Getenv("SOAK_FEATURE_MAXMEMORY_HEADROOM_BYTES"))
	if raw == "" {
		return defaultHeadroom
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 {
		return defaultHeadroom
	}
	return n
}

func soakFeatureInfoInt(t *testing.T, info, field string) int64 {
	t.Helper()
	for line := range strings.SplitSeq(info, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), field+":"); ok {
			n, err := strconv.ParseInt(strings.TrimSpace(rest), 10, 64)
			if err != nil {
				t.Fatalf("INFO field %s non-numeric %q: %v", field, rest, err)
			}
			return n
		}
	}
	t.Fatalf("INFO missing numeric field %q:\n%s", field, info)
	return 0
}

func soakFeatureInfoString(info, field string) string {
	for line := range strings.SplitSeq(info, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), field+":"); ok {
			return strings.TrimSpace(rest)
		}
	}
	return ""
}

func soakFeatureServerVersion(t *testing.T, client *redis.Client) string {
	t.Helper()
	info, err := client.Info(t.Context(), "server").Result()
	assert.NoError(t, err)
	version := soakFeatureInfoString(info, "redis_version")
	assert.True(t, version != "")
	return version
}

// soakFeatureWarmupKeys 是稳态内存基线预热写入的 key 数。feature soak 的
// maxmemory 不能基于冷启动 used_memory：Badger 的 memtable arena/缓存会在
// 持续写入与删除后稳定占用额外的 Go 堆，冷启动余量会被这部分固定开销吃掉，
// 最终删光 key 仍高于限额（no_candidates + 持续 OOM）。先按真实写入/清库
// 路径把固定开销打入稳态，再以“稳态 used + headroom”设限。
const (
	soakFeatureWarmupKeys  = 70000
	soakFeatureWarmupBatch = 500
)

func soakFeatureWarmupWrite(ctx context.Context, client *redis.Client, prefix string) error {
	val := strings.Repeat("w", 1024)
	for start := 0; start < soakFeatureWarmupKeys; start += soakFeatureWarmupBatch {
		end := min(start+soakFeatureWarmupBatch, soakFeatureWarmupKeys)
		pipe := client.Pipeline()
		for i := start; i < end; i++ {
			pipe.Set(ctx, fmt.Sprintf("%s%d", prefix, i), val, 0)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("warmup pipeline at %d: %w", start, err)
		}
	}
	return nil
}

// newSoakFeatureLongClient 用于 feature soak 的控制面/暖身操作。
// 暖身后 Badger 可能进入 L0 压缩或首次 FULLRESYNC 扫描，单条控制命令
// 在 -race 下可能超过默认 3s 读超时；负载写客户端已有独立 30s 超时。
func newSoakFeatureLongClient(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 5 * time.Second,
	})
}

// soakFeatureWarmupStandalone 对单个本地 server 完成暖身写入/清库。
func soakFeatureWarmupStandalone(t *testing.T, addr string) {
	t.Helper()
	client := newSoakFeatureLongClient(addr)
	defer func() { _ = client.Close() }()
	ctx := t.Context()
	if err := soakFeatureWarmupWrite(ctx, client, "feature:warm:"); err != nil {
		t.Fatalf("warmup writes: %v", err)
	}
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("warmup FlushDB: %v", err)
	}
}

// soakFeatureLogOOMContext 用独立连接采集 OOM 现场（不占用负载客户端连接池）。
// 每条诊断命令独立超时：服务端真的阻塞时仍能区分是哪条命令/哪项指标拿不到。
func soakFeatureLogOOMContext(t *testing.T, addr, label string) {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 2 * time.Second,
		MaxRetries:   0,
	})
	defer func() { _ = client.Close() }()

	queryInfo := func(section string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return client.Info(ctx, section).Result()
	}
	memInfo, memErr := queryInfo("memory")
	statsInfo, statsErr := queryInfo("stats")
	persistInfo, persistErr := queryInfo("persistence")
	dbCtx, dbCancel := context.WithTimeout(context.Background(), 10*time.Second)
	dbSize, dbErr := client.DBSize(dbCtx).Result()
	dbCancel()
	parts := []string{label}
	if memErr != nil {
		parts = append(parts, fmt.Sprintf("mem_err=%v", memErr))
	} else {
		parts = append(parts,
			fmt.Sprintf("used=%d", soakFeatureInfoInt(t, memInfo, "used_memory")),
			fmt.Sprintf("rss=%d", soakFeatureInfoInt(t, memInfo, "used_memory_rss")),
			fmt.Sprintf("maxmemory=%d", soakFeatureInfoInt(t, memInfo, "maxmemory")),
		)
	}
	if statsErr != nil {
		parts = append(parts, fmt.Sprintf("stats_err=%v", statsErr))
	} else {
		parts = append(parts, fmt.Sprintf("evicted_keys=%d", soakFeatureInfoInt(t, statsInfo, "evicted_keys")))
	}
	if persistErr != nil {
		parts = append(parts, fmt.Sprintf("persistence_err=%v", persistErr))
	} else {
		parts = append(parts,
			fmt.Sprintf("saves=%d", soakFeatureInfoInt(t, persistInfo, "rdb_saves")),
			"bgsave="+soakFeatureInfoString(persistInfo, "rdb_bgsave_in_progress"),
			"status="+soakFeatureInfoString(persistInfo, "rdb_last_bgsave_status"),
		)
	}
	if dbErr != nil {
		parts = append(parts, fmt.Sprintf("dbsize_err=%v", dbErr))
	} else {
		parts = append(parts, fmt.Sprintf("dbsize=%d", dbSize))
	}
	t.Logf("%s", strings.Join(parts, " "))
}

// startSoakFeatureProgress 每 30s 输出负载进度与引擎内存/淘汰/保存趋势，
// 使长时 soak 的时间线可审计。用独立连接，不占用负载客户端连接池。
func startSoakFeatureProgress(
	t *testing.T,
	addr string,
	label string,
	loadCtx context.Context,
	writes, hotWrites, invalidations *atomic.Int64,
) func() {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxRetries:   0,
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = client.Close() }()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		start := time.Now()
		tick := 0
		for {
			select {
			case <-loadCtx.Done():
				return
			case <-ticker.C:
				tick++
				queryCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				memInfo, memErr := client.Info(queryCtx, "memory").Result()
				statsInfo, statsErr := client.Info(queryCtx, "stats").Result()
				persistInfo, persistErr := client.Info(queryCtx, "persistence").Result()
				cancel()
				if memErr != nil || statsErr != nil || persistErr != nil {
					t.Logf(
						"%s progress elapsed=%s diagnostics failed: mem=%v stats=%v persistence=%v",
						label,
						time.Since(start).Round(time.Second),
						memErr,
						statsErr,
						persistErr,
					)
					continue
				}
				dbSize := int64(-1)
				if tick%10 == 0 {
					dbCtx, dbCancel := context.WithTimeout(context.Background(), 20*time.Second)
					dbSize, _ = client.DBSize(dbCtx).Result()
					dbCancel()
				}
				t.Logf(
					"%s progress elapsed=%s writes=%d hot=%d invalidations=%d evicted=%d "+
						"dbsize=%d used=%d rss=%d maxmemory=%d saves=%d bgsave=%s",
					label,
					time.Since(start).Round(time.Second),
					writes.Load(),
					hotWrites.Load(),
					invalidations.Load(),
					soakFeatureInfoInt(t, statsInfo, "evicted_keys"),
					dbSize,
					soakFeatureInfoInt(t, memInfo, "used_memory"),
					soakFeatureInfoInt(t, memInfo, "used_memory_rss"),
					soakFeatureInfoInt(t, memInfo, "maxmemory"),
					soakFeatureInfoInt(t, persistInfo, "rdb_saves"),
					soakFeatureInfoString(persistInfo, "rdb_bgsave_in_progress"),
				)
			}
		}
	}()
	return func() { <-done }
}

func soakFeatureRESP3Send(conn net.Conn, args ...string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	_, err := conn.Write([]byte(b.String()))
	return err
}

func soakFeatureIntReply(t *testing.T, c *resp3Conn, timeout time.Duration) int64 {
	t.Helper()
	v, err := c.read(timeout)
	if err != nil || v.prefix != ':' {
		t.Fatalf("expected integer reply, got %+v err=%v", v, err)
	}
	return v.num
}

func soakFeatureExpectFlushInvalidate(t *testing.T, c *resp3Conn, timeout time.Duration) {
	t.Helper()
	v, err := c.read(timeout)
	if err != nil {
		t.Fatalf("expected FLUSH invalidate push: %v", err)
	}
	if v.prefix != '>' || len(v.elems) != 2 || v.elems[0].str != "invalidate" || !v.elems[1].isNil {
		t.Fatalf("expected invalidate null push, got %+v", v)
	}
}

// soakFeatureTrackingChecks 覆盖默认 tracking / TTL 过期 / OPTIN CACHING YES /
// BCAST PREFIX NOLOOP / REDIRECT 的真实 RESP3 推送，并断言 INFO tracking 指标可见。
func soakFeatureTrackingChecks(t *testing.T, srv *IsolatedServer) {
	t.Helper()
	ctx := t.Context()
	writer := srv.Client

	// 默认按 key 追踪
	tc := dialRESP3(t, srv.Addr)
	resp3Hello3(t, tc)
	tc.send(t, "CLIENT", "TRACKING", "ON")
	resp3Expect(t, tc, '+', "OK", 2*time.Second)
	key := "feature:track:key"
	assert.NoError(t, writer.Set(ctx, key, "v1", 0).Err())
	tc.send(t, "GET", key)
	assert.Equal(t, "v1", resp3Expect(t, tc, '$', "", 2*time.Second).str)
	assert.NoError(t, writer.Set(ctx, key, "v2", 0).Err())
	tc.expectInvalidate(t, key, 2*time.Second)
	assert.NoError(t, writer.FlushDB(ctx).Err())
	soakFeatureExpectFlushInvalidate(t, tc, 2*time.Second)
	clientsInfo, err := writer.Info(ctx, "clients").Result()
	assert.NoError(t, err)
	assert.True(t, soakFeatureInfoInt(t, clientsInfo, "tracking_clients") >= 1)
	_ = tc.conn.Close()

	// TTL 自然过期推送
	ttlTracker := dialRESP3(t, srv.Addr)
	resp3Hello3(t, ttlTracker)
	ttlTracker.send(t, "CLIENT", "TRACKING", "ON")
	resp3Expect(t, ttlTracker, '+', "OK", 2*time.Second)
	ttlKey := "feature:track:ttl"
	assert.NoError(t, writer.Set(ctx, ttlKey, "v", time.Second).Err())
	ttlTracker.send(t, "GET", ttlKey)
	resp3Expect(t, ttlTracker, '$', "v", 2*time.Second)
	ttlTracker.expectInvalidate(t, ttlKey, 4*time.Second)
	_ = ttlTracker.conn.Close()

	// OPTIN：未 CACHING YES 不追踪；CACHING YES 后追踪
	optTracker := dialRESP3(t, srv.Addr)
	resp3Hello3(t, optTracker)
	optTracker.send(t, "CLIENT", "TRACKING", "ON", "OPTIN")
	resp3Expect(t, optTracker, '+', "OK", 2*time.Second)
	optNo := "feature:track:opt:no"
	optYes := "feature:track:opt:yes"
	assert.NoError(t, writer.Set(ctx, optNo, "v1", 0).Err())
	optTracker.send(t, "GET", optNo)
	resp3Expect(t, optTracker, '$', "v1", 2*time.Second)
	assert.NoError(t, writer.Set(ctx, optNo, "v2", 0).Err())
	resp3ExpectNoPush(t, optTracker, 250*time.Millisecond, "OPTIN without CACHING YES")
	optTracker.send(t, "CLIENT", "CACHING", "YES")
	resp3Expect(t, optTracker, '+', "OK", 2*time.Second)
	assert.NoError(t, writer.Set(ctx, optYes, "v1", 0).Err())
	optTracker.send(t, "GET", optYes)
	resp3Expect(t, optTracker, '$', "v1", 2*time.Second)
	assert.NoError(t, writer.Set(ctx, optYes, "v2", 0).Err())
	optTracker.expectInvalidate(t, optYes, 2*time.Second)
	_ = optTracker.conn.Close()

	// BCAST PREFIX + NOLOOP
	bcastTracker := dialRESP3(t, srv.Addr)
	resp3Hello3(t, bcastTracker)
	bcastTracker.send(t, "CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "feature:bcast:", "NOLOOP")
	resp3Expect(t, bcastTracker, '+', "OK", 2*time.Second)
	bcastKey := "feature:bcast:k"
	assert.NoError(t, writer.Set(ctx, bcastKey, "v", 0).Err())
	bcastTracker.expectInvalidate(t, bcastKey, 2*time.Second)
	_ = bcastTracker.conn.Close()

	// REDIRECT：失效推给目标 RESP3 连接
	target := dialRESP3(t, srv.Addr)
	resp3Hello3(t, target)
	target.send(t, "CLIENT", "TRACKING", "ON")
	resp3Expect(t, target, '+', "OK", 2*time.Second)
	target.send(t, "CLIENT", "ID")
	targetID := soakFeatureIntReply(t, target, 2*time.Second)
	assert.True(t, targetID > 0)
	source := dialRESP3(t, srv.Addr)
	resp3Hello3(t, source)
	source.send(t, "CLIENT", "TRACKING", "ON", "REDIRECT", strconv.FormatInt(targetID, 10))
	resp3Expect(t, source, '+', "OK", 2*time.Second)
	redirKey := "feature:track:redirect"
	assert.NoError(t, writer.Set(ctx, redirKey, "v1", 0).Err())
	source.send(t, "GET", redirKey)
	resp3Expect(t, source, '$', "v1", 2*time.Second)
	assert.NoError(t, writer.Set(ctx, redirKey, "v2", 0).Err())
	target.expectInvalidate(t, redirKey, 2*time.Second)
	_ = source.conn.Close()
	_ = target.conn.Close()
}

// soakFeatureTrackingLoad 在后台持续消费 BCAST 失效推送，验证负载期间推送不丢。
type soakFeatureTrackingLoad struct {
	pushes atomic.Int64
	done   chan struct{}
	err    atomic.Value
	conn   net.Conn
}

func startSoakFeatureTrackingLoad(
	t *testing.T,
	addr string,
	ctx context.Context,
	prefix string,
) *soakFeatureTrackingLoad {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	assert.NoError(t, err)
	res := &soakFeatureTrackingLoad{done: make(chan struct{}), conn: conn}
	go func() {
		defer close(res.done)
		defer conn.Close()
		if err := soakFeatureRESP3Send(conn, "HELLO", "3"); err != nil {
			res.err.Store(err)
			return
		}
		r := &resp3Conn{conn: conn, r: bufio.NewReader(conn)}
		if _, err := r.read(2 * time.Second); err != nil {
			res.err.Store(err)
			return
		}
		if err := soakFeatureRESP3Send(conn, "CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", prefix); err != nil {
			res.err.Store(err)
			return
		}
		if v, err := r.read(2 * time.Second); err != nil || v.prefix != '+' {
			if err == nil {
				err = fmt.Errorf("tracking ON reply %+v", v)
			}
			res.err.Store(err)
			return
		}
		for ctx.Err() == nil {
			v, err := r.read(300 * time.Millisecond)
			if err != nil {
				var ne net.Error
				if errors.As(err, &ne) && ne.Timeout() {
					continue
				}
				if ctx.Err() == nil {
					res.err.Store(err)
				}
				return
			}
			if v.prefix != '>' || len(v.elems) != 2 || v.elems[0].str != "invalidate" {
				continue
			}
			for _, k := range v.elems[1].elems {
				if strings.HasPrefix(k.str, prefix) {
					res.pushes.Add(1)
				}
			}
		}
	}()
	return res
}

func (l *soakFeatureTrackingLoad) stop() error {
	if l.conn != nil {
		_ = l.conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	}
	<-l.done
	if v := l.err.Load(); v != nil {
		return v.(error)
	}
	return nil
}

// TestSoakFeature 是启用 C1/C2/C3 特性的发版 feature soak：
// 持续负载下必须真实触发淘汰、自动 BGSAVE、RESP3 tracking 推送、客户端驱逐，
// 并断言服务持续可用/无硬错误（不允许配置打开但特性从未触发的假 PASS）。
func TestSoakFeature(t *testing.T) {
	if os.Getenv("SOAK_FEATURE_ENABLE") != "1" {
		t.Skip("feature soak: set SOAK_FEATURE_ENABLE=1 to run")
	}
	if testing.Short() {
		t.Skip("skipping feature soak in short mode")
	}
	duration := soakFeatureDuration()
	clients := soakFeatureClients()
	dataWindow := soakFeatureDataWindow()
	baseline := runtime.NumGoroutine()
	saveRule := soakFeatureEnv("SOAK_FEATURE_SAVE", "10 10")
	clientMemLimit := soakFeatureEnv("SOAK_FEATURE_MAXMEMORY_CLIENTS", "200kb")
	seed := getSoakReplSeed()
	backupDir := filepath.Join(t.TempDir(), "feature-backup")
	srv := StartIsolatedServerWithOptions(t, IsolatedServerOptions{
		BackupDir: backupDir,
		InitRuntimeConfig: map[string]string{
			"save":              "",
			"maxmemory-policy":  "allkeys-lru",
			"maxmemory-samples": "5",
		},
	})
	ctx := t.Context()
	serverVersion := soakFeatureServerVersion(t, srv.Client)
	t.Logf(
		"feature soak: server_version=%s duration=%v clients=%d save=%q client_mem=%s data_window=%d seed=%d",
		serverVersion,
		duration,
		clients,
		saveRule,
		clientMemLimit,
		dataWindow,
		seed,
	)

	// 先验证所有 tracking 语义（含 INFO tracking 指标）
	soakFeatureTrackingChecks(t, srv)

	// 先把 Badger memtable/缓存预热到稳态，再测基线并设限；否则冷启动
	// used_memory + headroom 会在长跑中低于固定开销本身，删光 key 仍持续 OOM。
	soakFeatureWarmupStandalone(t, srv.Addr)

	// 种子数据并设定高于稳态底噪的 maxmemory；余量须覆盖 BGSAVE/Go GC 瞬时分配，
	// 避免把 Alloc 口径的短暂抬升误判成不可恢复的淘汰失败。
	seedVal := strings.Repeat("s", 8*1024)
	pipe := srv.Client.Pipeline()
	for i := range 64 {
		pipe.Set(ctx, fmt.Sprintf("feature:seed:%02d", i), seedVal, 0)
	}
	_, err := pipe.Exec(ctx)
	assert.NoError(t, err)
	runtime.GC()
	memInfo, err := srv.Client.Info(ctx, "memory").Result()
	assert.NoError(t, err)
	used := soakFeatureInfoInt(t, memInfo, "used_memory")
	headroom := soakFeatureMemoryHeadroom()
	limit := used + headroom
	t.Logf("feature maxmemory: warm_used=%d headroom=%d limit=%d", used, headroom, limit)
	assert.NoError(t, srv.Client.Do(ctx, "CONFIG", "SET", "maxmemory", strconv.FormatInt(limit, 10)).Err())
	assert.NoError(t, srv.Client.Do(ctx, "CONFIG", "SET", "save", saveRule).Err())

	persistBefore, err := srv.Client.Info(ctx, "persistence").Result()
	assert.NoError(t, err)
	savesBefore := soakFeatureInfoInt(t, persistBefore, "rdb_saves")

	// NO-EVICT 大连接必须豁免 maxmemory-clients（但不豁免输出缓冲断连，
	// 后者由 C1b-C 定向测试覆盖）。
	bigVal := strings.Repeat("v", 10*1024)
	noEvict := dialRESP3(t, srv.Addr)
	noEvict.send(t, "CLIENT", "NO-EVICT", "ON")
	resp3Expect(t, noEvict, '+', "OK", 2*time.Second)
	noEvict.send(t, "MULTI")
	resp3Expect(t, noEvict, '+', "OK", 2*time.Second)
	for i := range 25 {
		noEvict.send(t, "SET", fmt.Sprintf("feature:noevict:%02d", i), bigVal)
	}

	// 客户端驱逐触发：大缓冲 MULTI 连接超限被断，普通客户端仍可用。
	bigConn, err := net.DialTimeout("tcp", srv.Addr, 5*time.Second)
	assert.NoError(t, err)
	defer bigConn.Close()
	var bigBuf strings.Builder
	bigBuf.WriteString("*1\r\n$5\r\nMULTI\r\n")
	for i := range 25 {
		key := fmt.Sprintf("feature:mm%02d", i)
		fmt.Fprintf(&bigBuf, "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
			len(key), key, len(bigVal), bigVal)
	}
	_, err = bigConn.Write([]byte(bigBuf.String()))
	assert.NoError(t, err)
	time.Sleep(80 * time.Millisecond)
	assert.NoError(t, srv.Client.Do(ctx, "CONFIG", "SET", "maxmemory-clients", clientMemLimit).Err())
	ok := testutil.Poll(ctx, 3*time.Second, func() bool {
		info, ierr := srv.Client.Info(ctx, "stats").Result()
		return ierr == nil && soakFeatureInfoInt(t, info, "evicted_clients") >= 1
	})
	assert.True(t, ok)
	// 大连接应被服务端关闭（先排空已写响应再读 EOF）
	_ = bigConn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	bigReader := bufio.NewReader(bigConn)
	drainDeadline := time.Now().Add(3 * time.Second)
	closed := false
	for time.Now().Before(drainDeadline) {
		_ = bigConn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		_, rerr := bigReader.ReadString('\n')
		if rerr != nil {
			var ne net.Error
			if errors.As(rerr, &ne) && ne.Timeout() {
				continue
			}
			closed = true
			break
		}
	}
	assert.True(t, closed)
	noEvict.send(t, "DISCARD")
	for range 25 {
		resp3Expect(t, noEvict, '+', "QUEUED", 2*time.Second)
	}
	resp3Expect(t, noEvict, '+', "OK", 2*time.Second)
	noEvict.send(t, "PING")
	resp3Expect(t, noEvict, '+', "PONG", 2*time.Second)
	assert.NoError(t, srv.Client.Do(ctx, "CONFIG", "SET", "maxmemory-clients", "0").Err())

	// 持续负载：writers + tracking load consumer
	loadCtx, loadCancel := context.WithTimeout(ctx, duration)
	defer loadCancel()
	trackLoad := startSoakFeatureTrackingLoad(t, srv.Addr, loadCtx, "feature:hot:")

	var wg sync.WaitGroup
	var errsMu sync.Mutex
	var hardErrs []error
	var writes, hotWrites atomic.Int64
	// 写客户端使用更长读超时：BGSAVE 持 snapshotMu 写栅栏期间写命令会排队
	// （一致性快照必须与写互斥），3s 默认超时会误判为客户端错误。
	loadClient := redis.NewClient(&redis.Options{
		Addr:         srv.Addr,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 5 * time.Second,
		PoolSize:     2*clients + 8,
	})
	progressStop := startSoakFeatureProgress(
		t,
		srv.Addr,
		"feature standalone",
		loadCtx,
		&writes,
		&hotWrites,
		&trackLoad.pushes,
	)
	val := strings.Repeat("x", 1024)
	for id := range clients {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(seed)+uint64(id), 0x9e3779b97f4a7c15))
			seq := 0
			for loadCtx.Err() == nil {
				seq++
				key := fmt.Sprintf("feature:data:%d:%d", id, seq)
				var opErr error
				switch seq % 10 {
				case 0:
					oldKey := fmt.Sprintf("feature:data:%d:%d", id, max(1, seq-100))
					_, opErr = loadClient.Del(loadCtx, oldKey).Result()
				case 1, 6:
					hotKey := fmt.Sprintf("feature:hot:%d", rng.IntN(8))
					opErr = loadClient.Set(loadCtx, hotKey, "hot", 0).Err()
					if opErr == nil {
						hotWrites.Add(1)
					}
				case 3:
					opErr = loadClient.Set(loadCtx, key, val, 20*time.Second).Err()
				default:
					opErr = loadClient.Set(loadCtx, key, val, 0).Err()
				}
				// 每轮都清理窗口外的旧 key（含 TTL 过期死键），避免旧死键在字典序前段
				// 形成超过 SampleKeys 单次扫描预算的连续死区导致 no_candidates。
				if opErr == nil && seq > dataWindow {
					oldKey := fmt.Sprintf("feature:data:%d:%d", id, seq-dataWindow)
					_, opErr = loadClient.Del(loadCtx, oldKey).Result()
				}
				if opErr == nil {
					writes.Add(1)
				} else if loadCtx.Err() == nil && !soakShutdownClientErr(opErr) {
					if strings.Contains(opErr.Error(), "OOM command") {
						soakFeatureLogOOMContext(
							t,
							srv.Addr,
							fmt.Sprintf("standalone OOM writer=%d seq=%d", id, seq),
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
	_ = loadClient.Close()
	trackErr := trackLoad.stop()
	assert.NoError(t, trackErr)
	assert.True(t, writes.Load() > 0)
	assert.True(t, hotWrites.Load() > 0)
	assert.True(t, trackLoad.pushes.Load() > 0)
	errsMu.Lock()
	for _, hardErr := range hardErrs {
		t.Errorf("feature load error: %v", hardErr)
	}
	assert.Equal(t, 0, len(hardErrs))
	errsMu.Unlock()

	// 特性触发断言：淘汰/自动 BGSAVE/落盘文件/服务仍可用
	statsInfo, err := srv.Client.Info(ctx, "stats").Result()
	assert.NoError(t, err)
	assert.True(t, soakFeatureInfoInt(t, statsInfo, "evicted_keys") > 0)
	assert.True(t, soakFeatureInfoInt(t, statsInfo, "evicted_clients") >= 1)

	var savesAfter int64
	ok = testutil.Poll(ctx, 60*time.Second, func() bool {
		info, ierr := srv.Client.Info(ctx, "persistence").Result()
		if ierr != nil {
			return false
		}
		savesAfter = soakFeatureInfoInt(t, info, "rdb_saves")
		status := soakFeatureInfoString(info, "rdb_last_bgsave_status")
		inProgress := soakFeatureInfoString(info, "rdb_bgsave_in_progress")
		return savesAfter > savesBefore && status == "ok" && inProgress == "0"
	})
	assert.True(t, ok)
	entries, err := os.ReadDir(backupDir)
	assert.NoError(t, err)
	rdbFiles := 0
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".rdb") {
			rdbFiles++
		}
	}
	assert.True(t, rdbFiles >= 1)
	assert.NoError(t, srv.Client.Ping(ctx).Err())
	t.Logf(
		"feature soak triggers: writes=%d hot_writes=%d invalidations=%d "+
			"evicted_keys=%d evicted_clients=%d rdb_saves=%d rdb_files=%d",
		writes.Load(),
		hotWrites.Load(),
		trackLoad.pushes.Load(),
		soakFeatureInfoInt(t, statsInfo, "evicted_keys"),
		soakFeatureInfoInt(t, statsInfo, "evicted_clients"),
		savesAfter,
		rdbFiles,
	)
	srv.cleanup()
	soakReplCheckLeak(t, "feature-standalone", baseline, 20)
}
