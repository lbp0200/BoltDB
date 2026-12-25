package server

import (
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// trackingTestClient 构造一个 RESP3 tracking 接收方连接。
func trackingTestClient(h *Handler, id int64) *connState {
	st := &connState{
		respVersion: 3,
		clientInfo:  &ClientInfo{ID: id},
	}
	st.tracking.Store(true)
	return st
}

func drainPushes(ch chan *proto.Push) []*proto.Push {
	var out []*proto.Push
	for {
		select {
		case p := <-ch:
			out = append(out, p)
		default:
			return out
		}
	}
}

func pushKeys(t *testing.T, p *proto.Push) []string {
	t.Helper()
	assert.Equal(t, 2, len(p.Elems))
	name, ok := p.Elems[0].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "invalidate", string(*name))
	arr, ok := p.Elems[1].(*proto.NestedArray)
	if !ok {
		return nil // flush null
	}
	keys := make([]string, 0, len(arr.Elems))
	for _, e := range arr.Elems {
		bs, ok := e.(*proto.BulkString)
		assert.True(t, ok)
		keys = append(keys, string(*bs))
	}
	return keys
}

func TestTrackingDefaultModeReadThenInvalidate(t *testing.T) {
	h, _ := setupTestHandler(t)
	// 读方：默认模式，先 GET k1（追踪），另一个连接 SET k1 → 收到失效。
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k1")})
	h.trackingInvalidateWrite(writer, []string{"k1"})

	pushes := drainPushes(reader.trackingOut)
	assert.Equal(t, 1, len(pushes))
	assert.Equal(t, []string{"k1"}, pushKeys(t, pushes[0]))
	// 写方（未追踪 k1）不收到。
	assert.Equal(t, 0, len(drainPushes(writer.trackingOut)))
}

func TestTrackingNonexistentKeyAlsoTracked(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	// GET 不存在的 key 也追踪（之后 SET 该 key 会收到失效）。
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("nokey")})
	h.trackingInvalidateWrite(writer, []string{"nokey"})
	assert.Equal(t, 1, len(drainPushes(reader.trackingOut)))
}

func TestTrackingMultiKeySinglePush(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	h.trackingReadKeys(reader, "MGET", [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	h.trackingInvalidateWrite(writer, []string{"a", "b"})
	pushes := drainPushes(reader.trackingOut)
	// Redis 实测：多 key 写逐 key 各推一条独立 push（不是合并）。
	assert.Equal(t, 2, len(pushes))
	assert.Equal(t, []string{"a"}, pushKeys(t, pushes[0]))
	assert.Equal(t, []string{"b"}, pushKeys(t, pushes[1]))
}

func TestTrackingBCASTPrefix(t *testing.T) {
	h, _ := setupTestHandler(t)
	// BCAST + PREFIX user:：任何匹配写都广播（无需先读）。
	bcaster := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(bcaster, 0, true, []string{"user:"}))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	h.trackingInvalidateWrite(writer, []string{"user:1"})
	assert.Equal(t, 1, len(drainPushes(bcaster.trackingOut)))

	// 非匹配前缀不推。
	h.trackingInvalidateWrite(writer, []string{"other:1"})
	assert.Equal(t, 0, len(drainPushes(bcaster.trackingOut)))
}

func TestTrackingNoLoop(t *testing.T) {
	h, _ := setupTestHandler(t)
	// NOLOOP：自己的写不推给自己。
	self := trackingTestClient(h, 1)
	self.trackingNoLoop = true
	assert.True(t, h.trackingRegisterOn(self, 0, false, nil))
	h.trackingReadKeys(self, "GET", [][]byte{[]byte("k")})
	h.trackingInvalidateWrite(self, []string{"k"})
	assert.Equal(t, 0, len(drainPushes(self.trackingOut)))

	// 但若 key 先被他人改过，本连接再写仍会收到（本地缓存可能还是旧值）。
	other := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(other, 0, false, nil))
	h.trackingInvalidateWrite(other, []string{"k"}) // 他人写 → self 收到并标 dirty
	assert.Equal(t, 1, len(drainPushes(self.trackingOut)))
	h.trackingReadKeys(self, "GET", [][]byte{[]byte("k")})
	h.trackingInvalidateWrite(self, []string{"k"}) // 自己再写 → 因 dirtyByOther 仍收到
	assert.Equal(t, 1, len(drainPushes(self.trackingOut)))
}

func TestTrackingRedirectRESP2Dropped(t *testing.T) {
	h, _ := setupTestHandler(t)
	// RESP2 无 REDIRECT → 不推送（但仍注册）。
	r2 := trackingTestClient(h, 1)
	r2.respVersion = 2
	assert.True(t, h.trackingRegisterOn(r2, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))
	h.trackingReadKeys(r2, "GET", [][]byte{[]byte("k")})
	h.trackingInvalidateWrite(writer, []string{"k"})
	assert.Equal(t, 0, len(drainPushes(r2.trackingOut)))
}

func TestTrackingRedirectToRESP3Target(t *testing.T) {
	h, _ := setupTestHandler(t)
	// RESP2 发起方 + REDIRECT 到 RESP3 目标 → 目标收到，发起方不收到。
	origin := trackingTestClient(h, 1)
	origin.respVersion = 2
	target := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(target, 0, false, nil))
	assert.True(t, h.trackingRegisterOn(origin, 2, false, nil)) // redirect → id 2
	writer := trackingTestClient(h, 3)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	h.trackingReadKeys(origin, "GET", [][]byte{[]byte("k")})
	h.trackingInvalidateWrite(writer, []string{"k"})
	assert.Equal(t, 1, len(drainPushes(target.trackingOut)))
	assert.Equal(t, 0, len(drainPushes(origin.trackingOut)))
}

func TestTrackingFlushAllNull(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})
	h.trackingFlushAll()
	pushes := drainPushes(reader.trackingOut)
	assert.Equal(t, 1, len(pushes))
	// invalidate + null（keys 为 null）。
	_, isNull := pushes[0].Elems[1].(*proto.Null)
	assert.True(t, isNull)
}

func TestTrackingUnregisterClears(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})
	clients, keys, items, _, _, _ := h.trackingReg().stats()
	assert.Equal(t, 1, clients)
	assert.Equal(t, 1, keys)
	assert.Equal(t, 1, items)

	h.trackingUnregisterOff(reader)
	clients, keys, items, _, _, _ = h.trackingReg().stats()
	assert.Equal(t, 0, clients)
	assert.Equal(t, 0, keys)
	assert.Equal(t, 0, items)

	// 注销后再写不推。
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))
	h.trackingInvalidateWrite(writer, []string{"k"})
	assert.Equal(t, 0, len(drainPushes(reader.trackingOut)))
}

func TestTrackingOptInCaching(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	reader.trackingOptIn = true
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	// OPTIN：无 caching yes → 不追踪。
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})
	h.trackingInvalidateWrite(writer, []string{"k"})
	assert.Equal(t, 0, len(drainPushes(reader.trackingOut)))

	// caching yes → 追踪。
	reader.trackingCaching = 1
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})
	h.trackingInvalidateWrite(writer, []string{"k"})
	assert.Equal(t, 1, len(drainPushes(reader.trackingOut)))
}

func TestTrackingOptOutCachingNo(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	reader.trackingOptOut = true
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))

	// OPTOUT 默认追踪。
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})
	h.trackingInvalidateWrite(writer, []string{"k"})
	assert.Equal(t, 1, len(drainPushes(reader.trackingOut)))

	// caching no → 该次读不追踪（新 key）。
	reader.trackingCaching = -1
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k2")})
	h.trackingInvalidateWrite(writer, []string{"k2"})
	assert.Equal(t, 0, len(drainPushes(reader.trackingOut)))
}

func TestTrackingBackpressureDrop(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})

	// 写超过队列容量 → 丢弃并计数。
	for i := 0; i < trackingOutQueueSize+10; i++ {
		h.trackingInvalidateWrite(writer, []string{"k"})
	}
	_, _, _, _, dropped, _ := h.trackingReg().stats()
	assert.True(t, dropped > 0)
	assert.Equal(t, trackingOutQueueSize, len(drainPushes(reader.trackingOut)))
}

func TestTrackingMaxKeysOverflow(t *testing.T) {
	h, _ := setupTestHandler(t)
	h.trackingReg().setMaxKeys(2)
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	h.trackingReadKeys(reader, "MGET", [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	_, keys, _, _, _, overflows := h.trackingReg().stats()
	assert.Equal(t, 2, keys)
	assert.Equal(t, int64(1), overflows)
}

func TestTrackingReadKeysExtraction(t *testing.T) {
	// 复用 ACL keyRequirements：MGET 读全部、GET 读一个、SET 不算读 key。
	assert.Equal(t, []string{"a", "b"}, readKeysForTracking("MGET", [][]byte{[]byte("a"), []byte("b")}))
	assert.Equal(t, []string{"k"}, readKeysForTracking("GET", [][]byte{[]byte("k")}))
	assert.Equal(t, 0, len(readKeysForTracking("SET", [][]byte{[]byte("k"), []byte("v")})))
	// RENAME 写源+目标。
	assert.Equal(t, []string{"a", "b"}, writeKeysForTracking("RENAME", [][]byte{[]byte("a"), []byte("b")}))
}

func TestTrackingZeroOverheadNoTracking(t *testing.T) {
	h, state := setupTestHandler(t)
	// 未开启 tracking 的连接：读写钩子直接返回，无注册表操作。
	h.trackingReadKeys(state, "GET", [][]byte{[]byte("k")})
	h.trackingInvalidateWrite(state, []string{"k"})
	clients, _, _, _, _, _ := h.trackingReg().stats()
	assert.Equal(t, 0, clients)
}

func TestTrackingINFOStats(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, true, []string{"user:", "order:"}))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})
	clients, _, _, prefixes, _, _ := h.trackingReg().stats()
	assert.Equal(t, 1, clients)
	assert.Equal(t, 2, prefixes)
}

func TestTrackingPushDeliveredViaChannel(t *testing.T) {
	h, _ := setupTestHandler(t)
	reader := trackingTestClient(h, 1)
	assert.True(t, h.trackingRegisterOn(reader, 0, false, nil))
	writer := trackingTestClient(h, 2)
	assert.True(t, h.trackingRegisterOn(writer, 0, false, nil))
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("k")})

	done := make(chan struct{})
	go func() {
		h.trackingInvalidateWrite(writer, []string{"k"})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("invalidate blocked")
	}
	pushes := drainPushes(reader.trackingOut)
	assert.Equal(t, 1, len(pushes))
}
