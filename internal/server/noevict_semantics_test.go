package server

import (
	"net"
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// TestExceedsOutputBufferLimitNoEvictNotExempt 验证 C1b-C：Redis 8.2.1 实测
// CLIENT NO-EVICT 不豁免输出缓冲超限断连（它只豁免 maxmemory-clients 的客户端驱逐）。
func TestExceedsOutputBufferLimitNoEvictNotExempt(t *testing.T) {
	h, _ := setupTestHandler(t)
	defer h.Db.Close()
	h.OutputBufferLimit = 100

	// 超限：无论是否 NO-EVICT 都必须断开。
	assert.True(t, h.exceedsOutputBufferLimit(true, 150))
	assert.True(t, h.exceedsOutputBufferLimit(true, 150))
	// 未超限 / 未追踪：不断开。
	assert.True(t, !h.exceedsOutputBufferLimit(true, 100))
	assert.True(t, !h.exceedsOutputBufferLimit(false, 150))
}

// TestTrackingBackpressureClosesEvenWithNoEvict 验证 tracking 失效推送队列满时，
// 即使该客户端 CLIENT NO-EVICT ON 也照样断连（对齐 Redis 8.2.1 实测 flags=tBe
// 的客户端仍被 "scheduled to be closed ASAP" 断开）。
func TestTrackingBackpressureClosesEvenWithNoEvict(t *testing.T) {
	h, _ := setupTestHandler(t)
	c1, c2 := net.Pipe()
	defer c2.Close()

	reader := trackingTestClient(h, 0)
	reader.noEvict.Store(true)
	h.registerConnection(reader, c1, "127.0.0.1:1")
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})

	for range trackingOutQueueSize + 10 {
		h.trackingInvalidateWrite(writer, []string{"k"})
	}
	_, _, _, _, closed, _ := h.trackingReg().stats()
	assert.True(t, closed > 0)
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 1)
	_, err := c2.Read(buf)
	assert.True(t, err != nil)
}
