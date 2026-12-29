package server

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// execViaProcessRequest 走真实 processRequest 入口（含写命令入口的淘汰触发点）。
func execViaProcessRequest(t *testing.T, h *Handler, state *connState, args ...string) proto.RESP {
	t.Helper()
	bargs := make([][]byte, len(args))
	for i, a := range args {
		bargs[i] = []byte(a)
	}
	return h.processRequest(processRequestOptions{
		Req:        &proto.Array{Args: bargs},
		State:      state,
		Writer:     bufio.NewWriter(io.Discard),
		RemoteAddr: "127.0.0.1:1",
	})
}

func fillEvictionKeys(t *testing.T, h *Handler, state *connState, prefix string, n, size int, ttlSec int) {
	t.Helper()
	val := strings.Repeat("x", size)
	for i := range n {
		key := fmt.Sprintf("%s%d", prefix, i)
		var resp proto.RESP
		if ttlSec > 0 {
			resp = adminExec(t, h, state, "SET", key, val, "EX", strconv.Itoa(ttlSec+i*100))
		} else {
			resp = adminExec(t, h, state, "SET", key, val)
		}
		assert.Equal(t, proto.OK, resp)
	}
}

// useDeterministicMemory 让淘汰测试的内存曲线只随测试 DB 的 key 数变化，
// 避免全包其它 goroutine 的 GC 在 ReadMemStats 与 CONFIG SET 之间改变 Alloc。
// extra 可模拟某个大 value 写入带来的额外内存。
func useDeterministicMemory(t *testing.T, h *Handler, base, perKey int64, extra func() int64) {
	t.Helper()
	h.memoryBytesFn = func() int64 {
		n, err := h.Db.DBSize()
		if err != nil {
			t.Errorf("deterministic memory DBSize: %v", err)
			return base
		}
		used := base + n*perKey
		if extra != nil {
			used += extra()
		}
		return used
	}
}

// bulkNonNil 报告 GET 返回值非空（proto.NewBulkString(nil) 仍是非 nil 指针，
// 缺失键需判长度而非指针）。
func bulkAlive(t *testing.T, h *Handler, state *connState, key string) bool {
	t.Helper()
	bs, ok := adminExec(t, h, state, "GET", key).(*proto.BulkString)
	return ok && bs != nil && len(*bs) > 0
}

func dbsizeOf(t *testing.T, h *Handler, state *connState) int64 {
	t.Helper()
	resp := adminExec(t, h, state, "DBSIZE")
	n, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	return int64(*n)
}

// TestMaxmemoryEvictionAllkeysLRU 覆盖 allkeys-lru：CONFIG SET maxmemory 立即淘汰
// 冷 key（最近访问的保留），evicted_keys 递增，超限写命令改为淘汰后成功。
func TestMaxmemoryEvictionAllkeysLRU(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-lru"))
	// 覆盖全部候选，避免默认 5 样本把热 key 采入淘汰批次造成随机失败。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "64"))
	fillEvictionKeys(t, h, state, "lru:", 20, 100*1024, 0)
	// 最近访问 lru:0..3（LRU 时钟最大）。
	for i := range 4 {
		adminExec(t, h, state, "GET", fmt.Sprintf("lru:%d", i))
	}
	useDeterministicMemory(t, h, 8<<20, 100<<10, nil)
	used := infoSectionField(t, h, state, "memory", "used_memory")
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(used-int64(500*1024), 10)))

	evicted := infoSectionField(t, h, state, "stats", "evicted_keys")
	assert.True(t, evicted > 0)
	for i := range 4 {
		assert.True(t, bulkAlive(t, h, state, fmt.Sprintf("lru:%d", i)))
	}
	// 冷 key 至少有一个已被淘汰。
	alive := int64(0)
	for i := 4; i < 20; i++ {
		if bulkAlive(t, h, state, fmt.Sprintf("lru:%d", i)) {
			alive++
		}
	}
	assert.True(t, alive < 16)
	// 淘汰后写命令成功（不 OOM）。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "lru:new", "v"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
}

// TestMaxmemoryEvictionWriteTrigger 覆盖写命令入口触发淘汰：写入把内存推高到超限后，
// 下一条写命令在进入执行前先淘汰（processRequest 入口），写本身成功。
func TestMaxmemoryEvictionWriteTrigger(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	fillEvictionKeys(t, h, state, "wt:", 10, 100*1024, 0)
	// 先分配大 value，再取 used 基线（否则分配本身就会让后续首条命令超限）。
	big := strings.Repeat("b", 400*1024)
	useDeterministicMemory(t, h, 8<<20, 100<<10, func() int64 {
		if _, err := h.Db.Get("wt:big"); err == nil {
			return 800 << 10
		}
		return 0
	})
	used := infoSectionField(t, h, state, "memory", "used_memory")
	// 限额略高于当前：首次大写入会把内存推过限额。
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(used+700*1024, 10)))
	assert.Equal(t, proto.OK, execViaProcessRequest(t, h, state, "SET", "wt:big", big))
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "stats", "evicted_keys"))
	// 下一条写命令入口触发淘汰，写本身成功。
	assert.Equal(t, proto.OK, execViaProcessRequest(t, h, state, "SET", "wt:next", "v"))
	assert.True(t, infoSectionField(t, h, state, "stats", "evicted_keys") > 0)
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
}

// TestMaxmemoryEvictionVolatileOnly 覆盖 volatile-lru：只淘汰带 TTL 的 key；
// 无可淘汰 volatile key 时超限写仍 OOM（对齐 Redis 8.2.1 实测）。
func TestMaxmemoryEvictionVolatileOnly(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "volatile-lru"))
	fillEvictionKeys(t, h, state, "p:", 8, 100*1024, 0)
	fillEvictionKeys(t, h, state, "v:", 12, 100*1024, 1000)
	useDeterministicMemory(t, h, 8<<20, 100<<10, nil)
	used := infoSectionField(t, h, state, "memory", "used_memory")
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(used-int64(500*1024), 10)))

	evicted := infoSectionField(t, h, state, "stats", "evicted_keys")
	assert.True(t, evicted > 0)
	// 所有 persistent key 保留。
	for i := range 8 {
		assert.True(t, bulkAlive(t, h, state, fmt.Sprintf("p:%d", i)))
	}
	// volatile key 有被淘汰的。
	volAlive := 0
	for i := range 12 {
		if bulkAlive(t, h, state, fmt.Sprintf("v:%d", i)) {
			volAlive++
		}
	}
	assert.True(t, volAlive < 12)

	// 只有 persistent key 且超限（volatile 已丢/无）→ 写 OOM。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "1"))
	adminErr(t, adminExec(t, h, state, "SET", "p:new", "v"),
		"OOM command not allowed when used memory > 'maxmemory'.")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
}

// TestMaxmemoryEvictionVolatileTTL 覆盖 volatile-ttl：优先淘汰剩余 TTL 最短的 key。
func TestMaxmemoryEvictionVolatileTTL(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "volatile-ttl"))
	// 采样数调到 64（>= key 数）保证每次采样覆盖全部 key，优先淘汰确定落在最短 TTL 上。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "64"))
	fillEvictionKeys(t, h, state, "t:", 10, 100*1024, 1000) // ttl 1000,1100,...,1900
	useDeterministicMemory(t, h, 8<<20, 100<<10, nil)
	used := infoSectionField(t, h, state, "memory", "used_memory")
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(used-int64(300*1024), 10)))

	assert.True(t, infoSectionField(t, h, state, "stats", "evicted_keys") > 0)
	// TTL 最短的 t:0 应被淘汰；TTL 最长的 t:9 应保留。
	assert.True(t, !bulkAlive(t, h, state, "t:0"))
	dbsize := dbsizeOf(t, h, state)
	assert.True(t, dbsize < 10)
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
}

// TestMaxmemoryEvictionRandomPolicies 覆盖 allkeys-random / volatile-random。
func TestMaxmemoryEvictionRandomPolicies(t *testing.T) {
	for _, tc := range []struct {
		policy  string
		ttlOnly bool
	}{
		{"allkeys-random", false},
		{"volatile-random", true},
	} {
		t.Run(tc.policy, func(t *testing.T) {
			h, state := setupTestHandler(t)
			defer h.Db.Close()
			assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", tc.policy))
			if tc.ttlOnly {
				fillEvictionKeys(t, h, state, "vr:", 12, 100*1024, 1000)
			} else {
				fillEvictionKeys(t, h, state, "ar:", 12, 100*1024, 0)
			}
			useDeterministicMemory(t, h, 8<<20, 100<<10, nil)
			used := infoSectionField(t, h, state, "memory", "used_memory")
			assert.Equal(t, proto.OK, adminExec(t, h, state,
				"CONFIG", "SET", "maxmemory", strconv.FormatInt(used-int64(300*1024), 10)))
			assert.True(t, infoSectionField(t, h, state, "stats", "evicted_keys") > 0)
			assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "ar:new", "v"))
			assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
		})
	}
}

// TestMaxmemoryEvictionConfigValidation 覆盖策略/采样数配置校验与 CONFIG GET。
func TestMaxmemoryEvictionConfigValidation(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	for _, pol := range []string{"noeviction", "allkeys-lru", "volatile-lru", "allkeys-random", "volatile-random", "volatile-ttl"} {
		assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", pol))
		arr, ok := adminExec(t, h, state, "CONFIG", "GET", "maxmemory-policy").(*proto.Array)
		assert.True(t, ok)
		assert.Equal(t, pol, string(arr.Args[1]))
	}
	for _, bad := range []string{"allkeys-lfu", "volatile-lfu", "bogus"} {
		adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", bad),
			"must be one of")
	}
	// 恢复 noeviction（避免后续写触发淘汰逻辑）。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "noeviction"))

	arr, ok := adminExec(t, h, state, "CONFIG", "GET", "maxmemory-samples").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, "5", string(arr.Args[1]))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "10"))
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "0"),
		"argument must be between 1 and 64 inclusive")
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "65"),
		"argument must be between 1 and 64 inclusive")
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "abc"),
		"argument couldn't be parsed into an integer")
}

// TestMaxmemoryEvictionTrackingInvalidation 覆盖被淘汰 key 向 CLIENT TRACKING 客户端
// 推 invalidate（eviction 复用删除失效路径）。
func TestMaxmemoryEvictionTrackingInvalidation(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	defer h.Shutdown()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	fillEvictionKeys(t, h, state, "trk:", 10, 100*1024, 0)

	// BCAST 空前缀：任意 key 被淘汰都向该客户端推 invalidate（确定性）。
	reader := trackingTestClient(h, 100)
	assert.True(t, h.trackingRegisterOn(reader, 0, true, []string{""}))

	useDeterministicMemory(t, h, 8<<20, 100<<10, nil)
	used := infoSectionField(t, h, state, "memory", "used_memory")
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(used-int64(1024*1024), 10)))
	pushes := drainPushes(reader.trackingOut)
	assert.True(t, len(pushes) > 0)
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
}

// TestMaxmemoryEvictionSkipsLongDeadPrefix 验证连续过期死键超过 SampleKeys
// 单次 8192 扫描上限时，淘汰路径通过有限重试仍能采到后续存活 key，不会在存在
// 可淘汰 key 时误报 no_candidates/OOM。
func TestMaxmemoryEvictionSkipsLongDeadPrefix(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	const dead = 8300
	for i := range dead {
		assert.NoError(t, h.Db.SetWithTTL(fmt.Sprintf("a:dead:%05d", i), "v", time.Second))
	}
	time.Sleep(2200 * time.Millisecond)

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	fillEvictionKeys(t, h, state, "z:alive:", 6, 100*1024, 0)
	useDeterministicMemory(t, h, 8<<20, 100<<10, nil)
	used := infoSectionField(t, h, state, "memory", "used_memory")
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(used-int64(300*1024), 10)))

	assert.True(t, infoSectionField(t, h, state, "stats", "evicted_keys") > 0)
	assert.True(t, dbsizeOf(t, h, state) < 6)
	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "z:new", "v"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
}

// TestMaxmemoryEvictionBelowBaselineOOM 对齐 Redis 实测：限额低于运行时底噪时
// 淘汰可淘汰的全部 key 后写命令仍 OOM。
func TestMaxmemoryEvictionBelowBaselineOOM(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-lru"))
	fillEvictionKeys(t, h, state, "bl:", 3, 100*1024, 0)
	// 写 3 个 key 后立刻切限额=1：CONFIG SET 触发淘汰。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "1"))
	assert.Equal(t, int64(3), infoSectionField(t, h, state, "stats", "evicted_keys"))
	assert.Equal(t, int64(0), dbsizeOf(t, h, state))
	adminErr(t, adminExec(t, h, state, "SET", "bl:new", "v"),
		"OOM command not allowed when used memory > 'maxmemory'.")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
}

// TestMaxmemoryEvictionAdmissionIgnoresConcurrentAlloc 模拟并发写者竞态：
// 锁外准入时未超限（decided=true、reject=false），随后其他写者分配把 Alloc
// 推过上限；该命令进入 prepareCommandExecution 后不得再按实时 MemStats 判 OOM。
// 旧行为下 checkOOMCommand 会看到超限而拒绝本可继续执行的命令。
func TestMaxmemoryEvictionAdmissionIgnoresConcurrentAlloc(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	fillEvictionKeys(t, h, state, "admit:", 4, 32*1024, 0)
	// 用确定性内存曲线模拟“准入门槛下未超限、随后并发写者瞬时分配抬高内存”，
	// 避免真实 MemStats/GC 时机让阈值随全包测试分配漂移。
	const base int64 = 8 << 20
	var current atomic.Int64
	current.Store(base)
	h.memoryBytesFn = func() int64 { return current.Load() }
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(base+16*1024*1024, 10)))

	admission := h.admitCommandMemory("SET")
	assert.True(t, admission.decided)
	assert.True(t, !admission.reject)
	current.Store(base + 32*1024*1024)
	assert.True(t, h.memoryOverLimit())

	resp := h.executeCommandWithAdmission(
		state,
		"SET",
		[][]byte{[]byte("admit:new"), []byte("v")},
		"127.0.0.1:1",
		admission,
	)
	assert.Equal(t, proto.OK, resp)
	current.Store(base)
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
}
