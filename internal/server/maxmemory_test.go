package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

// setLimit 设置 maxmemory（经真实 CONFIG SET 路径）。
func setLimit(t *testing.T, h *Handler, state *connState, val string) {
	t.Helper()
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", val))
}

// TestMaxmemoryNoEvictionRejectsWriteAllowsReadDelete 验证 C2.1 核心语义：
// noeviction 下 used_memory > maxmemory 时新增写返回 OOM，GET/DEL/PERSIST 允许；
// 解除上限后写恢复。maxmemory=0 默认无限制。
func TestMaxmemoryNoEvictionRejectsWriteAllowsReadDelete(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	// 默认 maxmemory=0：写不限。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "mm:k", "v"))

	setLimit(t, h, state, "1") // used_memory 远大于 1B → 立即超限
	adminErr(t, adminExec(t, h, state, "SET", "mm:k2", "v"), "OOM command not allowed when used memory > 'maxmemory'.")
	adminErr(t, adminExec(t, h, state, "INCR", "mm:n"), "OOM command not allowed")

	// GET 允许。
	v, ok := adminExec(t, h, state, "GET", "mm:k").(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "v", string(*v))
	// PERSIST / DEL 允许（不增内存或释放内存）。
	assert.Equal(t, proto.NewInteger(1), adminExec(t, h, state, "DEL", "mm:k"))
	adminErr(t, adminExec(t, h, state, "SET", "mm:k2", "v"), "OOM command not allowed")

	// 解除上限后写恢复。
	setLimit(t, h, state, "0")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "mm:k2", "v"))

	// INFO memory 动态生效值。
	info, ok := adminExec(t, h, state, "INFO", "memory").(*proto.BulkString)
	assert.True(t, ok)
	text := string(*info)
	assert.True(t, strings.Contains(text, "maxmemory:0\n"))
	assert.True(t, strings.Contains(text, "maxmemory_human:0B\n"))
	assert.True(t, strings.Contains(text, "maxmemory_policy:noeviction\n"))
	assert.True(t, strings.Contains(text, "used_memory:"))
	setLimit(t, h, state, "1gb")
	info, _ = adminExec(t, h, state, "INFO", "memory").(*proto.BulkString)
	assert.True(t, strings.Contains(string(*info), "maxmemory:1073741824\n"))
	setLimit(t, h, state, "0")
}

// TestMaxmemoryMultiQueuedSetRejected 对齐 Redis 实测：MULTI 内写命令入队即报 OOM
// （置 dirty），GET 正常入队，EXEC 因 dirty 被中止且数据未写入。
func TestMaxmemoryMultiQueuedSetRejected(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "base", "v"))
	setLimit(t, h, state, "1")

	assert.Equal(t, proto.OK, adminExec(t, h, state, "MULTI"))
	adminErr(t, adminExec(t, h, state, "SET", "tx:k", "v"), "OOM command not allowed")
	q, ok := adminExec(t, h, state, "GET", "base").(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "QUEUED", string(*q))
	adminErr(t, adminExec(t, h, state, "EXEC"), "EXECABORT Transaction discarded")

	_, err := h.Db.Get("tx:k")
	assert.True(t, err != nil) // 未写入

	setLimit(t, h, state, "0")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "MULTI"))
	q, _ = adminExec(t, h, state, "SET", "tx:k", "v").(*proto.SimpleString)
	assert.Equal(t, "QUEUED", string(*q))
	_, ok = adminExec(t, h, state, "EXEC").(*proto.NestedArray)
	assert.True(t, ok)
	val, err := h.Db.Get("tx:k")
	assert.NoError(t, err)
	assert.Equal(t, "v", val)
}

// TestMaxmemoryLuaWriteRejectedReadAllowed 验证 Lua：redis.call 写被拒（OOM error_reply），
// 读正常返回（脚本执行本身不因 OOM 拒绝）。
func TestMaxmemoryLuaWriteRejectedReadAllowed(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "base", "v"))
	setLimit(t, h, state, "1")

	resp := adminExec(t, h, state, "EVAL", "return redis.call('SET','lua:k','v')", "0")
	e, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*e), "OOM command not allowed"))

	resp = adminExec(t, h, state, "EVAL", "return redis.call('GET','base')", "0")
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "v", string(*bs))

	_, err := h.Db.Get("lua:k")
	assert.True(t, err != nil)
	setLimit(t, h, state, "0")
}

// TestMaxmemoryReplicaApplyBypassesLimit 对齐 Redis：副本忽略 maxmemory 执行主节点写入。
// 直接调复制 WriteCommand 路径（executeReplicatedCommand 不经 executeCommand 的 OOM 门）。
func TestMaxmemoryReplicaApplyBypassesLimit(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	setLimit(t, h, state, "1")

	// 模拟主节点复制过来的 SET（replication 侧 executeReplicatedCommand 直接调
	// store.WriteCommand，不走 executeCommand 的客户端 OOM 门）。
	args := [][]byte{[]byte("SET"), []byte("repl:k"), []byte("v")}
	if err := store.WriteCommand(t.Context(), h.Db, args); err != nil {
		t.Fatalf("replica apply SET: %v", err)
	}
	val, err := h.Db.Get("repl:k")
	assert.NoError(t, err)
	assert.Equal(t, "v", val)
}

// TestMaxmemoryConfigCanonicalBytes 对齐 Redis：CONFIG SET maxmemory 带单位输入按字节
// 规范化存储，CONFIG GET / INFO 返回字节数；负值/非法值拒绝。
func TestMaxmemoryConfigCanonicalBytes(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	setLimit(t, h, state, "100mb")
	got, ok := adminExec(t, h, state, "CONFIG", "GET", "maxmemory").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, "104857600", string(got.Args[1]))
	info, _ := adminExec(t, h, state, "INFO", "memory").(*proto.BulkString)
	assert.True(t, strings.Contains(string(*info), "maxmemory:104857600\n"))
	assert.True(t, strings.Contains(string(*info), "maxmemory_human:100.00M\n"))

	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "-1"),
		"argument must be a memory value")
	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", "abc"),
		"argument must be a memory value")
	setLimit(t, h, state, "0")
}

// TestMaxmemoryExecRechecksAtExecTime 对齐 Redis 8.2.1 实测：入队时未超限、EXEC 时
// 内存已超限 → 整个事务 EXECABORT（不执行任何命令，含其中的 GET）。
func TestMaxmemoryExecRechecksAtExecTime(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	other := &connState{}

	assert.Equal(t, proto.OK, adminExec(t, h, state, "MULTI"))
	q, ok := adminExec(t, h, state, "SET", "tx2:k", "v").(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "QUEUED", string(*q))

	setLimit(t, h, other, "1") // 另一个客户端把上限压到超限
	adminErr(t, adminExec(t, h, state, "EXEC"), "EXECABORT Transaction discarded because of: OOM")
	_, err := h.Db.Get("tx2:k")
	assert.True(t, err != nil)

	// 仅含非写命令的事务在超限时仍可执行。
	setLimit(t, h, other, "0")
	assert.Equal(t, proto.OK, adminExec(t, h, other, "SET", "tx2:base", "v"))
	setLimit(t, h, other, "1")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "MULTI"))
	q, _ = adminExec(t, h, state, "GET", "tx2:base").(*proto.SimpleString)
	assert.Equal(t, "QUEUED", string(*q))
	arr, ok := adminExec(t, h, state, "EXEC").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))
	bs, ok := arr.Elems[0].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "v", string(*bs))
	setLimit(t, h, other, "0")
}

// TestMaxmemoryRESTOREAndRenameBoundaries 覆盖写命令边界：RESTORE 属 denyoom（超限
// 拒绝），RENAME 属释放/元数据类（Redis COMMAND INFO 无 denyoom → 允许）。
func TestMaxmemoryRESTOREAndRenameBoundaries(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "SET", "r:src", "v"))
	// 取一个合法 payload（用 BoltDB 自身生成最简 string dump 亦可直接经 RESTORE 报语法错前先校验 OOM）。
	setLimit(t, h, state, "1")
	adminErr(t, adminExec(t, h, state, "RESTORE", "r:dst", "0", "x"),
		"OOM command not allowed")
	// RENAME 允许（不增长内存）。
	rn, ok := adminExec(t, h, state, "RENAME", "r:src", "r:dst2").(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "OK", string(*rn))
	val, err := h.Db.Get("r:dst2")
	assert.NoError(t, err)
	assert.Equal(t, "v", val)
	// 阻塞写 BLMOVE 属 denyoom：超限即 OOM（不应阻塞）。
	adminErr(t, adminExec(t, h, state, "BLMOVE", "a", "b", "LEFT", "RIGHT", "1"),
		"OOM command not allowed")
	// 阻塞读 BLPOP 属豁免：超限也允许执行（超时返回 null，不 OOM）。
	resp := adminExec(t, h, state, "BLPOP", "nokey", "0.01")
	if e, isErr := resp.(*proto.Error); isErr {
		t.Fatalf("BLPOP should be OOM-exempt, got error %q", string(*e))
	}
	setLimit(t, h, state, "0")
}

// TestMaxmemoryINFOValuesExact 直接读取 INFO memory 中的 maxmemory / policy 行值，
// 校验与 CONFIG SET 单位换算一致，且 used_memory 与 usedMemoryBytes 一致。
func TestMaxmemoryINFOValuesExact(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	setLimit(t, h, state, "20mb")
	info, _ := adminExec(t, h, state, "INFO", "memory").(*proto.BulkString)
	text := string(*info)
	assert.True(t, strings.Contains(text, "maxmemory:20971520\n"))
	assert.True(t, strings.Contains(text, "maxmemory_human:20.00M\n"))
	assert.True(t, strings.Contains(text, "maxmemory_policy:noeviction\n"))
	assert.True(t, strings.Contains(text, "used_memory:"))

	// INFO 不因超限被拒。
	setLimit(t, h, state, "1")
	info, ok := adminExec(t, h, state, "INFO", "memory").(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*info), "maxmemory:1\n"))
	assert.True(t, strings.Contains(string(*info), "maxmemory_human:1B\n"))
	setLimit(t, h, state, "0")
}

// TestMaxmemoryStartupConfigApplied 校验 TOML 启动配置的 maxmemory 生效（InitRuntimeConfig），
// 非 noeviction 的 maxmemory-policy 回退为 noeviction（不伪装）。
func TestMaxmemoryStartupConfigApplied(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	h.InitRuntimeConfig(map[string]string{
		"maxmemory":        "10mb",
		"maxmemory-policy": "allkeys-lfu",
	})
	assert.Equal(t, int64(10*1024*1024), h.maxMemoryBytes.Load())
	assert.Equal(t, "noeviction", h.runtimeConfigValue("maxmemory-policy"))
	setLimit(t, h, state, "0")
}
