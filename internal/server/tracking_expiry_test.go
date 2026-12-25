package server

import (
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// waitTrackingPush 轮询等待 push，超时返回 nil（替代固定 sleep）。
func waitTrackingPush(t *testing.T, st *connState, timeout time.Duration) *proto.Push {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case p := <-st.trackingOut:
			return p
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
	return nil
}

func assertNoTrackingPush(t *testing.T, st *connState, window time.Duration) {
	t.Helper()
	if p := waitTrackingPush(t, st, window); p != nil {
		t.Fatalf("unexpected tracking push: %s", p.String())
	}
}

// TestTrackingTTLExpiryInvalidates 验证 C1b 工作包 B 核心语义：
// 被追踪 key 带 TTL、客户端不再访问，到期后仍收到一次 invalidate；
// NOLOOP 客户端也收到（过期不是该客户端自己的写）。
func TestTrackingTTLExpiryInvalidates(t *testing.T) {
	h, _ := setupTestHandler(t)
	t.Cleanup(h.stopTrackingExpiry)

	reader := trackingTestClient(h, 1)
	reader.trackingNoLoop = true
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))

	assert.NoError(t, h.Db.SetWithTTL("ttl:k", "v", 600*time.Millisecond))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("ttl:k")})

	push := waitTrackingPush(t, reader, 4*time.Second)
	if push == nil {
		t.Fatal("expected invalidate push after TTL expiry, got none")
	}
	assert.Equal(t, []string{"ttl:k"}, pushKeys(t, push))

	ok, err := h.Db.Exists("ttl:k")
	assert.NoError(t, err)
	assert.True(t, !ok)

	// 只推一次（到期后不再重复）。
	assertNoTrackingPush(t, reader, 600*time.Millisecond)
}

// TestTrackingTTLExpiryCancelledByOverwrite 验证覆写无 TTL 后旧定时器失效。
func TestTrackingTTLExpiryCancelledByOverwrite(t *testing.T) {
	h, _ := setupTestHandler(t)
	t.Cleanup(h.stopTrackingExpiry)

	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	assert.NoError(t, h.Db.SetWithTTL("ttl:ow", "v", 600*time.Millisecond))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("ttl:ow")})

	// 覆写为无 TTL + 写失效（写路径刷新调度：TTL=-1 → 取消）。
	assert.NoError(t, h.Db.Set("ttl:ow", "v2"))
	h.trackingInvalidateWrite(writer, []string{"ttl:ow"})
	p := waitTrackingPush(t, reader, 2*time.Second)
	if p == nil {
		t.Fatal("expected write invalidation push")
	}
	assert.Equal(t, []string{"ttl:ow"}, pushKeys(t, p))
	assertNoTrackingPush(t, reader, 1500*time.Millisecond)
}

// TestTrackingTTLExpiryCancelledByPersist 验证 PERSIST 后旧定时器失效。
func TestTrackingTTLExpiryCancelledByPersist(t *testing.T) {
	h, _ := setupTestHandler(t)
	t.Cleanup(h.stopTrackingExpiry)

	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	assert.NoError(t, h.Db.SetWithTTL("ttl:p", "v", 600*time.Millisecond))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("ttl:p")})

	persisted, err := h.Db.Persist("ttl:p")
	assert.NoError(t, err)
	assert.True(t, persisted)
	h.trackingInvalidateWrite(writer, []string{"ttl:p"})
	p := waitTrackingPush(t, reader, 2*time.Second)
	if p == nil {
		t.Fatal("expected write invalidation push")
	}
	assert.Equal(t, []string{"ttl:p"}, pushKeys(t, p))
	assertNoTrackingPush(t, reader, 1500*time.Millisecond)
}

// TestTrackingTTLExpiryDELNoDuplicate 验证 DEL 立即失效后，到期不再重复推送。
func TestTrackingTTLExpiryDELNoDuplicate(t *testing.T) {
	h, _ := setupTestHandler(t)
	t.Cleanup(h.stopTrackingExpiry)

	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	assert.NoError(t, h.Db.SetWithTTL("ttl:del", "v", 600*time.Millisecond))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("ttl:del")})

	n, err := h.Db.Del("ttl:del")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
	h.trackingInvalidateWrite(writer, []string{"ttl:del"})

	p := waitTrackingPush(t, reader, 2*time.Second)
	if p == nil {
		t.Fatal("expected DEL invalidation push")
	}
	assert.Equal(t, []string{"ttl:del"}, pushKeys(t, p))
	assertNoTrackingPush(t, reader, 1500*time.Millisecond)
}

// TestTrackingTTLExpiryReschedule 验证改长 TTL：旧到期点不推，按新 TTL 到期推一次。
func TestTrackingTTLExpiryReschedule(t *testing.T) {
	h, _ := setupTestHandler(t)
	t.Cleanup(h.stopTrackingExpiry)

	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	assert.NoError(t, h.Db.SetWithTTL("ttl:rs", "v1", 400*time.Millisecond))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("ttl:rs")})

	// 改长为 2s（写失效 + 调度按新 TTL 重排）。
	assert.NoError(t, h.Db.SetWithTTL("ttl:rs", "v2", 2*time.Second))
	h.trackingInvalidateWrite(writer, []string{"ttl:rs"})
	p := waitTrackingPush(t, reader, 2*time.Second)
	if p == nil {
		t.Fatal("expected write invalidation push")
	}
	// 旧到期点（≤1s）不得推。
	assertNoTrackingPush(t, reader, 1200*time.Millisecond)
	// 新 TTL（2s 向上取整）到期前未推、到期后推一次。
	p = waitTrackingPush(t, reader, 3*time.Second)
	if p == nil {
		t.Fatal("expected invalidate push at rescheduled TTL expiry")
	}
	assert.Equal(t, []string{"ttl:rs"}, pushKeys(t, p))
}

// TestTrackingTTLExpiryBCAST 验证 BCAST 客户端：匹配前缀的 key 写入带 TTL 后，
// 到期同样收到 invalidate（无需先读追踪）。
func TestTrackingTTLExpiryBCAST(t *testing.T) {
	h, _ := setupTestHandler(t)
	t.Cleanup(h.stopTrackingExpiry)

	bcaster := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(bcaster, 0, true, []string{"b:"}))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	assert.NoError(t, h.Db.SetWithTTL("b:k", "v", 600*time.Millisecond))
	// 写路径：先推写失效，并按 TTL 登记到期调度（BCAST 前缀匹配）。
	h.trackingInvalidateWrite(writer, []string{"b:k"})
	p := waitTrackingPush(t, bcaster, 2*time.Second)
	if p == nil {
		t.Fatal("expected BCAST write invalidation push")
	}
	assert.Equal(t, []string{"b:k"}, pushKeys(t, p))

	p = waitTrackingPush(t, bcaster, 4*time.Second)
	if p == nil {
		t.Fatal("expected BCAST invalidate push after TTL expiry")
	}
	assert.Equal(t, []string{"b:k"}, pushKeys(t, p))
}

// TestTrackingTTLExpiryFlushClears 验证 FLUSHDB/FLUSHALL 清理过期调度：
// 全库失效（invalidate + null）后，旧 key 的到期不再重复推送。
func TestTrackingTTLExpiryFlushClears(t *testing.T) {
	h, _ := setupTestHandler(t)
	t.Cleanup(h.stopTrackingExpiry)

	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))

	assert.NoError(t, h.Db.SetWithTTL("ttl:fl", "v", 600*time.Millisecond))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("ttl:fl")})

	assert.NoError(t, h.Db.FlushDB())
	h.trackingFlushAll()
	p := waitTrackingPush(t, reader, 2*time.Second)
	if p == nil {
		t.Fatal("expected flush invalidate null push")
	}
	assert.Equal(t, 0, len(pushKeys(t, p))) // invalidate + null
	assertNoTrackingPush(t, reader, 1500*time.Millisecond)
}
