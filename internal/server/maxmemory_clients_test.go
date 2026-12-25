package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/zeebo/assert"
)

// maxMemClientsPeer 是注册进 h.conns 的真实 net.Pipe 客户端（无服务循环，
// 由用例直接驱动 executeCommand / 队列，并可从对端验证连接是否被关闭）。
type maxMemClientsPeer struct {
	state *connState
	conn  net.Conn
	peer  net.Conn
}

func newMaxMemClientsPeer(t *testing.T, h *Handler, addr string) *maxMemClientsPeer {
	t.Helper()
	c1, c2 := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	state := &connState{ctx: ctx, cancel: cancel}
	h.registerConnection(state, c1, addr)
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	return &maxMemClientsPeer{state: state, conn: c1, peer: c2}
}

// queueMaxMemClientsMulti 经真实 MULTI 入队路径堆积客户端内存（SET 命令不执行，
// 只占用 state.commands 参数内存）。
func queueMaxMemClientsMulti(t *testing.T, h *Handler, state *connState, count, valueBytes int) {
	t.Helper()
	resp := adminExec(t, h, state, "MULTI")
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "OK", string(*ss))
	val := strings.Repeat("v", valueBytes)
	for i := range count {
		r := adminExec(t, h, state, "SET", fmt.Sprintf("mmc:q:%d", i), val)
		q, ok := r.(*proto.SimpleString)
		if !ok || string(*q) != "QUEUED" {
			t.Fatalf("queue SET #%d: got %#v", i, r)
		}
	}
}

func infoSectionField(t *testing.T, h *Handler, state *connState, section, field string) int64 {
	t.Helper()
	resp, ok := adminExec(t, h, state, "INFO", section).(*proto.BulkString)
	assert.True(t, ok)
	for line := range strings.SplitSeq(string(*resp), "\n") {
		line = strings.TrimSpace(line)
		if after, isField := strings.CutPrefix(line, field+":"); isField {
			v, err := strconv.ParseInt(after, 10, 64)
			if err == nil {
				return v
			}
		}
	}
	t.Fatalf("INFO %s missing numeric field %q in:\n%s", section, field, string(*resp))
	return 0
}

func expectMaxMemClientsPeerClosed(t *testing.T, c net.Conn) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 1)
	_, err := c.Read(buf)
	assert.True(t, err != nil)
}

func expectMaxMemClientsPeerAlive(t *testing.T, c net.Conn) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(120 * time.Millisecond))
	buf := make([]byte, 1)
	_, err := c.Read(buf)
	var ne net.Error
	assert.True(t, errors.As(err, &ne) && ne.Timeout())
}

func waitMaxMemClientsEvicted(t *testing.T, h *Handler, state *connState, want int64) {
	t.Helper()
	ok := testutil.Poll(t.Context(), 3*time.Second, func() bool {
		return infoSectionField(t, h, state, "stats", "evicted_clients") >= want
	})
	assert.True(t, ok)
}

// TestMaxmemoryClientsConfigSetGet 覆盖 CONFIG SET/GET 语义与错误文案
// （基线：Redis 8.2.1 实测——字节输入规范化、百分比保留 N%、>100% 专用错误、
// 其它非法值通用错误）。
func TestMaxmemoryClientsConfigSetGet(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	defer h.Shutdown()

	arr, ok := adminExec(t, h, state, "CONFIG", "GET", "maxmemory-clients").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))
	assert.Equal(t, "0", string(arr.Args[1]))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "200mb"))
	arr, _ = adminExec(t, h, state, "CONFIG", "GET", "maxmemory-clients").(*proto.Array)
	assert.Equal(t, "209715200", string(arr.Args[1]))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "5%"))
	arr, _ = adminExec(t, h, state, "CONFIG", "GET", "maxmemory-clients").(*proto.Array)
	assert.Equal(t, "5%", string(arr.Args[1]))

	adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "101%"),
		"percentage argument must be less or equal to 100")
	for _, bad := range []string{"5.5%", "05%", "5 %", "-5%", "abc", "1.5kb", ""} {
		adminErr(t, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", bad),
			"argument must be a memory or percent value")
	}
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "0"))
}

// TestMaxmemoryClientsEvictsLargestClient 覆盖：超限时按客户端内存从大到小驱逐，
// 连接被关闭、evicted_clients 递增、mem_clients_normal 反映客户端内存、副本统计为 0。
func TestMaxmemoryClientsEvictsLargestClient(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	defer h.Shutdown()

	big := newMaxMemClientsPeer(t, h, "127.0.0.1:1001")
	small := newMaxMemClientsPeer(t, h, "127.0.0.1:1002")
	queueMaxMemClientsMulti(t, h, big.state, 25, 10*1024) // ≈256KB
	queueMaxMemClientsMulti(t, h, small.state, 2, 1*1024) // ≈2KB

	normal := infoSectionField(t, h, state, "memory", "mem_clients_normal")
	assert.True(t, normal >= 200*1024)
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "memory", "mem_clients_slaves"))
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "stats", "evicted_clients"))

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "200kb"))
	waitMaxMemClientsEvicted(t, h, state, 1)

	expectMaxMemClientsPeerClosed(t, big.peer)
	expectMaxMemClientsPeerAlive(t, small.peer)
}

// TestMaxmemoryClientsSkipsNoEvict 覆盖：CLIENT NO-EVICT ON 的客户端不被驱逐；
// 其内存仍计入总量（对齐 Redis 8.2.1 实测：仅剩 NO-EVICT 客户端时超限并告警），
// 驱逐器转而关闭下一个普通客户端。
func TestMaxmemoryClientsSkipsNoEvict(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	defer h.Shutdown()

	noEvict := newMaxMemClientsPeer(t, h, "127.0.0.1:1011")
	normal := newMaxMemClientsPeer(t, h, "127.0.0.1:1012")
	noEvict.state.noEvict.Store(true)
	queueMaxMemClientsMulti(t, h, noEvict.state, 40, 10*1024) // ≈400KB
	queueMaxMemClientsMulti(t, h, normal.state, 20, 10*1024)  // ≈200KB

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "250kb"))
	waitMaxMemClientsEvicted(t, h, state, 1)

	expectMaxMemClientsPeerClosed(t, normal.peer)
	expectMaxMemClientsPeerAlive(t, noEvict.peer)
}

// TestMaxmemoryClientsMinLimitClamp 覆盖最小限额钳制 128KiB（Redis 8.2.1 实测 +
// getClientEvictionLimit 源码：过小配置会钳到 128KiB，避免无法通信）。
func TestMaxmemoryClientsMinLimitClamp(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	defer h.Shutdown()

	small := newMaxMemClientsPeer(t, h, "127.0.0.1:1021")
	big := newMaxMemClientsPeer(t, h, "127.0.0.1:1022")
	queueMaxMemClientsMulti(t, h, small.state, 1, 10*1024) // ≈26KB < 128KiB
	queueMaxMemClientsMulti(t, h, big.state, 20, 10*1024)  // ≈216KB > 128KiB

	// 配置 1 字节 → 钳制 128KiB：小客户端存活、大客户端被驱逐。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "1"))
	waitMaxMemClientsEvicted(t, h, state, 1)
	expectMaxMemClientsPeerClosed(t, big.peer)
	expectMaxMemClientsPeerAlive(t, small.peer)
}

// TestMaxmemoryClientsPercentSemantics 覆盖百分比语义（Redis 8.2.1 源码
// getClientEvictionLimit + 实测）：百分比按 maxmemory 计算，maxmemory=0 时禁用；
// maxmemory 变化会重新评估限额。
func TestMaxmemoryClientsPercentSemantics(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	defer h.Shutdown()

	// 计算目标：maxmemory = 当前 used + 10MB；1% 限额 ≈ limitBase/100，
	// 队列内存取 limit1 + 512KB（> 1% 限额，且 < 5% 限额）。
	used := infoSectionField(t, h, state, "memory", "used_memory")
	limitBase := used + 10*1024*1024
	limit1 := limitBase / 100
	queueBytesTarget := limit1 + 512*1024
	count := int(queueBytesTarget/(10*1024)) + 1

	// maxmemory=0 时百分比配置禁用：大客户端不应被驱逐。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "5%"))
	big := newMaxMemClientsPeer(t, h, "127.0.0.1:1031")
	queueMaxMemClientsMulti(t, h, big.state, count, 10*1024)
	time.Sleep(250 * time.Millisecond)
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "stats", "evicted_clients"))
	expectMaxMemClientsPeerAlive(t, big.peer)

	// 设 maxmemory：5% 限额（≈5×limit1）大于队列 → 仅 CONFIG SET maxmemory 不驱逐。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory", strconv.FormatInt(limitBase, 10)))
	time.Sleep(250 * time.Millisecond)
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "stats", "evicted_clients"))
	expectMaxMemClientsPeerAlive(t, big.peer)

	// 切到 1% 限额：队列内存 > limit1 → 驱逐。
	queueBytes := int64(0)
	for _, tc := range big.state.commands {
		queueBytes += int64(64 + len(tc.Command))
		for _, a := range tc.Args {
			queueBytes += int64(len(a))
		}
	}
	if queueBytes <= limit1 {
		t.Fatalf("test setup: queued %d bytes must exceed 1%% limit %d", queueBytes, limit1)
	}
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "1%"))
	waitMaxMemClientsEvicted(t, h, state, 1)
	expectMaxMemClientsPeerClosed(t, big.peer)
}

// TestMaxmemoryClientsDisabledByDefault 覆盖默认禁用：0 时大客户端不被驱逐。
func TestMaxmemoryClientsDisabledByDefault(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	big := newMaxMemClientsPeer(t, h, "127.0.0.1:1041")
	queueMaxMemClientsMulti(t, h, big.state, 100, 10*1024)
	time.Sleep(250 * time.Millisecond)
	assert.Equal(t, int64(0), infoSectionField(t, h, state, "stats", "evicted_clients"))
	expectMaxMemClientsPeerAlive(t, big.peer)
}

// TestMaxmemoryClientsStartupConfig 覆盖启动配置 InitRuntimeConfig 生效。
func TestMaxmemoryClientsStartupConfig(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	defer h.Shutdown()

	h.InitRuntimeConfig(map[string]string{"maxmemory-clients": "200mb"})
	arr, ok := adminExec(t, h, state, "CONFIG", "GET", "maxmemory-clients").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))
	assert.Equal(t, "209715200", string(arr.Args[1]))
}

// TestMaxmemoryClientsLifecycle 覆盖后台驱逐 goroutine 在 Shutdown 后可退出（无泄漏）。
func TestMaxmemoryClientsLifecycle(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "maxmemory-clients", "1mb"))
	done := make(chan struct{})
	go func() {
		h.Shutdown()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Handler.Shutdown did not return (client eviction goroutine leaked)")
	}
}
