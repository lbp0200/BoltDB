package server

import (
	"sync"
	"time"
)

// C1b 工作包 B：被追踪 key 的 TTL 自然过期失效（方案
// docs/plans/client-tracking-expiry-replication.md §3）。
//
// 设计：
//   - 只对「客户端关注的 key」（byKey 中有追踪者，或匹配某个 BCAST 前缀）做过期调度，
//     不做全库扫描；无 tracking 客户端时不登记任何定时器（零开销）。
//   - 每个被调度 key 一个 time.AfterFunc 定时器，seq 代际保证旧定时器失效
//     （覆写无 TTL / PERSIST / DEL / 改期 都会重新调度或取消）。
//   - 到期后重新判活：key 已不存在才推 invalidate；仍存活（秒级粒度边界）则按剩余
//     TTL 重排。DEL 已立即推送的，后续到期不得重复推送。
//   - 无独立常驻 goroutine：定时器由 runtime 管理，Handler.Shutdown 时 stop 取消全部
//     定时器并拒绝后续登记。

type trackingExpiry struct {
	h       *Handler
	mu      sync.Mutex
	seq     uint64
	stopped bool
	timers  map[string]*trackingExpiryTimer
}

type trackingExpiryTimer struct {
	deadline time.Time
	seq      uint64
	timer    *time.Timer
}

func newTrackingExpiry(h *Handler) *trackingExpiry {
	return &trackingExpiry{h: h, timers: map[string]*trackingExpiryTimer{}}
}

// schedule 为 key 登记/重置过期定时器（覆盖旧计时器）。
func (e *trackingExpiry) schedule(key string, deadline time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopped {
		return
	}
	e.seq++
	seq := e.seq
	if old := e.timers[key]; old != nil {
		old.timer.Stop()
	}
	entry := &trackingExpiryTimer{deadline: deadline, seq: seq}
	entry.timer = time.AfterFunc(time.Until(deadline), func() {
		e.fire(key, seq)
	})
	e.timers[key] = entry
}

// cancel 取消 key 的过期定时器。
func (e *trackingExpiry) cancel(key string) {
	e.mu.Lock()
	if t := e.timers[key]; t != nil {
		t.timer.Stop()
		delete(e.timers, key)
	}
	e.mu.Unlock()
}

// clear 取消全部定时器（FLUSHDB/FLUSHALL / 无 tracking 客户端）。
func (e *trackingExpiry) clear() {
	e.mu.Lock()
	for k, t := range e.timers {
		t.timer.Stop()
		delete(e.timers, k)
	}
	e.mu.Unlock()
}

// stop 关闭调度器（Handler.Shutdown）：取消全部定时器并拒绝后续登记。
func (e *trackingExpiry) stop() {
	e.mu.Lock()
	e.stopped = true
	for k, t := range e.timers {
		t.timer.Stop()
		delete(e.timers, k)
	}
	e.mu.Unlock()
}

// fire 在定时器到期时触发：代际校验 → 判活 → 推失效或重排。
func (e *trackingExpiry) fire(key string, seq uint64) {
	e.mu.Lock()
	cur := e.timers[key]
	if cur == nil || cur.seq != seq {
		e.mu.Unlock()
		return // 已被取消/重置/清理
	}
	delete(e.timers, key)
	e.mu.Unlock()

	h := e.h
	if h == nil || h.Db == nil {
		return
	}
	tr := h.trackingReg()
	if !tr.hasClients() || !tr.keyHasTrackingInterest(key) {
		return
	}
	exists, err := h.Db.Exists(key)
	if err != nil {
		return
	}
	if exists {
		// 仍存活（秒级粒度/时钟边界）：按剩余 TTL 重排；无 TTL 则不再跟踪。
		if ttl, terr := h.Db.TTL(key); terr == nil && ttl > 0 {
			e.schedule(key, time.Now().Add(time.Duration(ttl)*time.Second))
		}
		return
	}
	tr.invalidate([]string{key}, nil, false)
}

// trackingExpiry 懒初始化过期调度器（零值 Handler 也可用）。
func (h *Handler) trackingExpiry() *trackingExpiry {
	h.trackingExpiryOnce.Do(func() {
		h.trackingExpiryInst = newTrackingExpiry(h)
	})
	return h.trackingExpiryInst
}

// stopTrackingExpiry 在 Handler.Shutdown 时关闭调度器（取消全部定时器）。
func (h *Handler) stopTrackingExpiry() {
	h.trackingExpiryOnce.Do(func() {
		h.trackingExpiryInst = newTrackingExpiry(h)
	})
	h.trackingExpiryInst.stop()
}

// clearTrackingExpiry 清理全部过期调度（FLUSHDB/FLUSHALL / 最后一个 tracking 客户端注销）。
func (h *Handler) clearTrackingExpiry() {
	h.trackingExpiryOnce.Do(func() {
		h.trackingExpiryInst = newTrackingExpiry(h)
	})
	h.trackingExpiryInst.clear()
}

// refreshTrackingExpiry 在读写路径后刷新 keys 的过期调度：
//   - 无 tracking 客户端 / 无 key → 直接返回（零开销）；
//   - key 无追踪兴趣（不在 byKey 且不匹配任何 BCAST 前缀）→ 取消旧定时器；
//   - key 有 TTL（>0）→ 按剩余 TTL 登记/重置定时器；无 TTL（-1）或已不存在（-2）→ 取消。
func (h *Handler) refreshTrackingExpiry(keys []string) {
	if h.Db == nil || len(keys) == 0 {
		return
	}
	tr := h.trackingReg()
	if !tr.hasClients() {
		return
	}
	for _, key := range keys {
		if !tr.keyHasTrackingInterest(key) {
			h.trackingExpiry().cancel(key)
			continue
		}
		ttl, err := h.Db.TTL(key)
		if err != nil || ttl <= 0 {
			h.trackingExpiry().cancel(key)
			continue
		}
		h.trackingExpiry().schedule(key, time.Now().Add(time.Duration(ttl)*time.Second))
	}
}
