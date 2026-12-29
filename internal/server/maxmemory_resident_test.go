package server

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/BurntSushi/toml"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func configGetValue(t *testing.T, h *Handler, state *connState, key string) string {
	t.Helper()
	arr, ok := adminExec(t, h, state, "CONFIG", "GET", key).(*proto.Array)
	if !ok {
		t.Fatalf("CONFIG GET %s: expected *proto.Array", key)
	}
	if len(arr.Args) != 2 {
		t.Fatalf("CONFIG GET %s: got %d args, want 2", key, len(arr.Args))
	}
	return string(arr.Args[1])
}

// TestMaxmemoryResidentConfigContract 覆盖 maxmemory-resident / maxmemory-strict
// 的默认值、规范化、非法值拒绝且不变更生效值。
func TestMaxmemoryResidentConfigContract(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, "0", configGetValue(t, h, state, "maxmemory-resident"))
	assert.Equal(t, "no", configGetValue(t, h, state, "maxmemory-strict"))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "256mb"))
	assert.Equal(t, "268435456", configGetValue(t, h, state, "maxmemory-resident"))

	// 非法值必须返回既定错误文案且不改变生效值。
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "abc"),
		"ERR CONFIG SET failed (possibly related to argument 'maxmemory-resident') - "+
			"argument must be a memory value")
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "-1"),
		"ERR CONFIG SET failed (possibly related to argument 'maxmemory-resident') - "+
			"argument must be a memory value")
	assert.Equal(t, "268435456", configGetValue(t, h, state, "maxmemory-resident"))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-strict", "YES"))
	assert.Equal(t, "yes", configGetValue(t, h, state, "maxmemory-strict"))
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-strict", "maybe"),
		"ERR CONFIG SET failed (possibly related to argument 'maxmemory-strict') - "+
			"argument(s) must be one of the following: no, yes")
	assert.Equal(t, "yes", configGetValue(t, h, state, "maxmemory-strict"))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-strict", "No"))
	assert.Equal(t, "no", configGetValue(t, h, state, "maxmemory-strict"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "0"))
}

// TestMaxmemoryResidentStartupFallbackAndCanonical 覆盖 TOML 启动值：
// 非法值告警回退 0/no，合法值规范化写入运行态配置。
func TestMaxmemoryResidentStartupFallbackAndCanonical(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	h.InitRuntimeConfig(map[string]string{
		"maxmemory-resident": "bogus",
		"maxmemory-strict":   "sometimes",
	})
	assert.Equal(t, int64(0), h.maxMemoryResidentBytes.Load())
	assert.False(t, h.maxMemoryStrict.Load())
	assert.Equal(t, "0", configGetValue(t, h, state, "maxmemory-resident"))
	assert.Equal(t, "no", configGetValue(t, h, state, "maxmemory-strict"))

	h2, state2 := setupTestHandler(t)
	defer h2.Db.Close()
	h2.InitRuntimeConfig(map[string]string{
		"maxmemory-resident": "64mb",
		"maxmemory-strict":   "YES",
	})
	assert.Equal(t, int64(64*1024*1024), h2.maxMemoryResidentBytes.Load())
	assert.True(t, h2.maxMemoryStrict.Load())
	assert.Equal(t, "67108864", configGetValue(t, h2, state2, "maxmemory-resident"))
	assert.Equal(t, "yes", configGetValue(t, h2, state2, "maxmemory-strict"))
}

// TestMaxmemoryResidentConfigRewrite 覆盖 CONFIG REWRITE 回写 canonical 字节值
// 与 maxmemory-strict，并可被 TOML 解析器还原。
func TestMaxmemoryResidentConfigRewrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "boltdb.toml")
	content := "[server]\naddr = \":6337\"\n"
	assert.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	h := newACLTestHandler(t, "", nil)
	defer h.Db.Close()
	defer h.Shutdown()
	h.ConfigPath = path
	assert.NoError(t, h.InitACL())
	admin := &connState{}
	assert.True(t, aclTestOK(aclTestExec(t, h, admin, "CONFIG", "SET", "maxmemory-resident", "128mb")))
	assert.True(t, aclTestOK(aclTestExec(t, h, admin, "CONFIG", "SET", "maxmemory-strict", "yes")))
	assert.True(t, aclTestOK(aclTestExec(t, h, admin, "CONFIG", "REWRITE")))

	out, err := os.ReadFile(path)
	assert.NoError(t, err)
	text := string(out)
	for _, kv := range [][2]string{
		{"maxmemory-resident", "134217728"},
		{"maxmemory-strict", "yes"},
	} {
		if !strings.Contains(text, kv[0]+" = '"+kv[1]+"'") &&
			!strings.Contains(text, kv[0]+" = \""+kv[1]+"\"") {
			t.Fatalf("rewritten config missing %s = %q:\n%s", kv[0], kv[1], text)
		}
	}
	var cfg struct {
		Server struct {
			MaxMemoryResident string `toml:"maxmemory-resident"`
			MaxMemoryStrict   string `toml:"maxmemory-strict"`
		} `toml:"server"`
	}
	_, err = toml.Decode(text, &cfg)
	assert.NoError(t, err)
	assert.Equal(t, "134217728", cfg.Server.MaxMemoryResident)
	assert.Equal(t, "yes", cfg.Server.MaxMemoryStrict)
}

// TestMaxmemoryResidentInfoFields 覆盖 INFO memory 的 resident 观测字段。
func TestMaxmemoryResidentInfoFields(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	info := string(*adminExec(t, h, state, "INFO", "memory").(*proto.BulkString))
	assert.True(t, strings.Contains(info, "maxmemory_resident:0\n"))
	assert.True(t, strings.Contains(info, "maxmemory_resident_human:0B\n"))
	assert.True(t, strings.Contains(info, "maxmemory_strict:no\n"))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "2mb"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-strict", "yes"))
	info = string(*adminExec(t, h, state, "INFO", "memory").(*proto.BulkString))
	assert.True(t, strings.Contains(info, "maxmemory_resident:2097152\n"))
	assert.True(t, strings.Contains(info, "maxmemory_resident_human:2.00M\n"))
	assert.True(t, strings.Contains(info, "maxmemory_strict:yes\n"))
	assert.True(t, strings.Contains(info, "maxmemory:0\n"))
	assert.True(t, strings.Contains(info, "used_memory_rss_source:"))
}

// TestMaxmemoryResidentNoEvictionRejectsWriteAllowsReadDelete 覆盖 noeviction +
// resident-only（maxmemory=0）：非豁免写 OOM，读/DEL 放行；Alloc 上限仍独立生效。
func TestMaxmemoryResidentNoEvictionRejectsWriteAllowsReadDelete(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "mr:k", "v"))
	h.memoryRSSFn = func() (uint64, string) { return 200 << 20, "proc_statm" }
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "100mb"))

	adminErr(t, adminExec(t, h, state, "SET", "mr:k2", "v"),
		"OOM command not allowed when used memory > 'maxmemory'.")
	adminErr(t, adminExec(t, h, state, "INCR", "mr:n"),
		"OOM command not allowed when used memory > 'maxmemory'.")

	v, ok := adminExec(t, h, state, "GET", "mr:k").(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "v", string(*v))
	assert.Equal(t, proto.NewInteger(1), adminExec(t, h, state, "DEL", "mr:k"))

	// 上限高于当前 RSS → 写恢复。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "300mb"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "mr:k3", "v"))

	// Alloc maxmemory 独立生效：resident 未超但 Alloc 超限仍 OOM。
	h.memoryBytesFn = func() int64 { return 50 << 20 }
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "10mb"))
	adminErr(t, adminExec(t, h, state, "SET", "mr:k4", "v"),
		"OOM command not allowed when used memory > 'maxmemory'.")

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "0"))
}

// TestMaxmemoryResidentEvictionAllkeysRandom 覆盖 resident-only 淘汰：RSS 曲线随
// DB key 数下降，allkeys-random 同步淘汰后写成功且 evicted_keys 增长。
func TestMaxmemoryResidentEvictionAllkeysRandom(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "64"))
	fillEvictionKeys(t, h, state, "mr-ev:", 12, 100*1024, 0)

	const baseRSS = uint64(8 << 20)
	const perKeyRSS = uint64(100 << 10)
	h.memoryRSSFn = func() (uint64, string) {
		n, err := h.Db.DBSize()
		if err != nil {
			t.Errorf("deterministic resident DBSize: %v", err)
			return baseRSS, "proc_statm"
		}
		return baseRSS + uint64(n)*perKeyRSS, "proc_statm"
	}
	// 当前 RSS = 8MB + 12*100KB；上限低 300KB → 需淘汰到 ≤9 个 key。
	limit := int64(baseRSS + 12*perKeyRSS - uint64(300<<10))
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory-resident", strconv.FormatInt(limit, 10)))
	assert.True(t, infoSectionField(t, h, state, "stats", "evicted_keys") > 0)
	assert.True(t, dbsizeOf(t, h, state) <= 9)
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "memory", "maxmemory"))
	assert.Equal(t, proto.OK, execViaProcessRequest(t, h, state, "SET", "mr-ev:new", "v"))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "0"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "noeviction"))
}

// TestMaxmemoryResidentEvictionBothLimitsConverge 覆盖 Alloc 与 RSS 读数均可用且
// 同时超限：淘汰必须让两个上限都满足，且同一批写命令不因另一分量仍超而被拒绝。
func TestMaxmemoryResidentEvictionBothLimitsConverge(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "64"))
	fillEvictionKeys(t, h, state, "mr-both:", 12, 100*1024, 0)

	const base = uint64(8 << 20)
	const perKey = uint64(100 << 10)
	h.memoryBytesFn = func() int64 {
		n, err := h.Db.DBSize()
		if err != nil {
			t.Errorf("deterministic both DBSize: %v", err)
			return int64(base)
		}
		return int64(base) + n*int64(perKey)
	}
	h.memoryRSSFn = func() (uint64, string) {
		n, err := h.Db.DBSize()
		if err != nil {
			t.Errorf("deterministic both RSS DBSize: %v", err)
			return base, "proc_statm"
		}
		return base + uint64(n)*perKey, "proc_statm"
	}

	// 当前 Alloc/RSS 都超上限；设置后同步淘汰到 <=10 个 key（再写 1 个仍满足双限）。
	limit := int64(base + 10*perKey)
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(limit, 10)))
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory-resident", strconv.FormatInt(limit, 10)))
	assert.True(t, infoSectionField(t, h, state, "stats", "evicted_keys") > 0)
	assert.True(t, dbsizeOf(t, h, state) <= 10)
	assert.True(t, !h.memoryOverLimit())

	assert.Equal(t, proto.OK, execViaProcessRequest(t, h, state, "SET", "mr-both:new", "v"))
	assert.True(t, !h.memoryOverLimit())
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "0"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "noeviction"))
}

// TestMaxmemoryResidentStrictUnavailable 覆盖 RSS 源不可用：strict=no 忽略驻留分量
// 且正常写入；strict=yes fail-closed 拒绝 denyoom 写，淘汰路径不得删除 key。
func TestMaxmemoryResidentStrictUnavailable(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	var reads atomic.Int64
	h.memoryRSSFn = func() (uint64, string) {
		reads.Add(1)
		return 0, "unsupported"
	}
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "1mb"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	fillEvictionKeys(t, h, state, "mr-u:", 5, 8*1024, 0)

	assert.Equal(t, "no", configGetValue(t, h, state, "maxmemory-strict"))
	assert.Equal(t, proto.OK, execViaProcessRequest(t, h, state, "SET", "mr-u:extra", "v"))
	assert.Equal(t, int64(6), dbsizeOf(t, h, state))
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "stats", "evicted_keys"))
	assert.True(t, reads.Load() > 0)

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-strict", "yes"))
	before := dbsizeOf(t, h, state)
	adminErr(t, execViaProcessRequest(t, h, state, "SET", "mr-u:blocked", "v"),
		"OOM command not allowed when used memory > 'maxmemory'.")
	// 重复触发显式淘汰（CONFIG SET policy）也不得因观测不可用删除 key。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	assert.Equal(t, before, dbsizeOf(t, h, state))
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "stats", "evicted_keys"))

	v, ok := adminExec(t, h, state, "GET", "mr-u:extra").(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "v", string(*v))
	assert.Equal(t, proto.NewInteger(1), adminExec(t, h, state, "DEL", "mr-u:extra"))
	assert.Equal(t, before-1, dbsizeOf(t, h, state))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "0"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-strict", "no"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "noeviction"))
}

// TestMaxmemoryResidentStrictUnavailableEvictsAllocFirst 覆盖 resident 观测不可用
// 且 Alloc 同时超限：先按 Alloc 淘汰至满足，之后仍因 resident fail-closed 拒绝写。
func TestMaxmemoryResidentStrictUnavailableEvictsAllocFirst(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "allkeys-random"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-samples", "64"))
	fillEvictionKeys(t, h, state, "mr-a:", 10, 8*1024, 0)

	h.memoryRSSFn = func() (uint64, string) { return 0, "error" }
	h.memoryBytesFn = func() int64 {
		n, err := h.Db.DBSize()
		if err != nil {
			t.Errorf("deterministic alloc DBSize: %v", err)
			return 0
		}
		return (8 << 20) + n*(100<<10)
	}
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-strict", "yes"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "1mb"))

	// Alloc 当前 8MB+1MB；上限 8MB+900KB → 需按 Alloc 淘汰 1 个 key。
	allocLimit := int64((8 << 20) + 9*(100<<10))
	assert.Equal(t, proto.OK, adminExec(t, h, state,
		"CONFIG", "SET", "maxmemory", strconv.FormatInt(allocLimit, 10)))
	assert.True(t, infoSectionField(t, h, state, "stats", "evicted_keys") > 0)
	assert.True(t, dbsizeOf(t, h, state) <= 9)
	adminErr(t, adminExec(t, h, state, "SET", "mr-a:blocked", "v"),
		"OOM command not allowed when used memory > 'maxmemory'.")

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-resident", "0"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-strict", "no"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-policy", "noeviction"))
}

// TestMaxmemoryResidentDisabledDoesNotReadRSS 覆盖未启用 resident 时零 RSS 读取：
// 注入函数调用计数必须为 0（普通写、Alloc OOM 判定、INFO 均不触达注入点）。
func TestMaxmemoryResidentDisabledDoesNotReadRSS(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	var reads atomic.Int64
	h.memoryRSSFn = func() (uint64, string) {
		reads.Add(1)
		return 0, "error"
	}
	assert.Equal(t, "0", configGetValue(t, h, state, "maxmemory-resident"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "mr-d:k", "v"))
	v, ok := adminExec(t, h, state, "GET", "mr-d:k").(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "v", string(*v))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "1"))
	adminErr(t, adminExec(t, h, state, "SET", "mr-d:k2", "v"),
		"OOM command not allowed when used memory > 'maxmemory'.")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "0"))
	info := string(*adminExec(t, h, state, "INFO", "memory").(*proto.BulkString))
	assert.True(t, strings.Contains(info, "maxmemory_resident:0\n"))
	assert.Equal(t, int64(0), reads.Load())
}
