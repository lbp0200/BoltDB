package server

import (
	"strings"
	"sync"
	"sync/atomic"

	"github.com/lbp0200/BoltDB/internal/proto"
)

// CLIENT TRACKING 缓存失效通知（C1，方案 docs/plans/client-tracking-invalidation.md）。
//
// 模型：
//   - 默认/OPTIN/OPTOUT：读命令把 key 记入 byKey（key→clients）；写命令使该 key 的
//     追踪者收到 `invalidate [keys...]` push（RESP3）。
//   - BCAST：不按键追踪，任何匹配前缀的写都广播给 BCAST 客户端（无需先读）。
//   - REDIRECT：失效推给指定的目标连接（目标必须 RESP3，否则静默丢弃——Redis 语义）。
//   - NOLOOP：自己的写不通知自己；但若 key 先被他人改过，本连接再写仍会收到
//     （本地缓存可能还是旧值——dirtyByOther 标记对齐 Redis 实测）。
//   - FLUSHDB/FLUSHALL：push `invalidate` + null（客户端清空全部缓存）。
//
// 推送：每个接收方一个 buffered channel；非阻塞发送，队列满丢弃并计数
// （tracking_dropped；Redis 超 output-buffer-limit 断连，此处选择丢弃，已声明偏差）。
// 无 tracking 的连接零开销（registry 为空时直接 return）。

const (
	trackingOutQueueSize   = 128
	trackingMaxPrefixes    = 128
	trackingMaxPrefixBytes = 512
)

// trackingClient 一个参与 tracking 的连接（可能是失效发起方，也可能是接收方）。
type trackingClient struct {
	id    int64
	state *connState
	out   chan *proto.Push
	// redirectID 非 0 表示失效应推给该客户端 ID（REDIRECT）。
	redirectID int64
	// bcastPrefixes 非 nil 表示 BCAST 模式（空前缀 = 全 key）。
	bcastPrefixes []string
	// dirtyByOther：key 被其他客户端写过的标记（NOLOOP 下仍需收到后续失效）。
	dirtyByOther map[string]struct{}
}

// trackingRegistry 管理全部 tracking 连接与 key→client 索引。
type trackingRegistry struct {
	mu       sync.RWMutex
	byKey    map[string]map[*trackingClient]struct{}
	byClient map[*trackingClient]map[string]struct{} // 反索引：注销 O(keys)
	clients  map[int64]*trackingClient               // id → client（REDIRECT 目标解析）
	// 上限与背压计数（INFO stats）。
	dropped       atomic.Int64
	overflows     atomic.Int64
	maxKeys       int // tracking-table-max-keys（默认 1e6）
	totalItems    int // key→client 映射条数
	totalPrefixes int // BCAST 前缀条目数
}

func newTrackingRegistry(maxKeys int) *trackingRegistry {
	if maxKeys <= 0 {
		maxKeys = 1_000_000
	}
	return &trackingRegistry{
		byKey:    map[string]map[*trackingClient]struct{}{},
		byClient: map[*trackingClient]map[string]struct{}{},
		clients:  map[int64]*trackingClient{},
		maxKeys:  maxKeys,
	}
}

// register 在 CLIENT TRACKING ON 时调用。返回是否成功（前缀校验失败返回 false）。
func (tr *trackingRegistry) register(c *trackingClient) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if len(c.bcastPrefixes) > trackingMaxPrefixes {
		return false
	}
	for _, p := range c.bcastPrefixes {
		if len(p) > trackingMaxPrefixBytes {
			return false
		}
	}
	// 重复 ON：先按旧状态注销再登记（幂等，无泄漏）。
	tr.removeLocked(c)
	tr.clients[c.id] = c
	tr.byClient[c] = map[string]struct{}{}
	if c.bcastPrefixes != nil {
		tr.totalPrefixes += len(c.bcastPrefixes)
	}
	return true
}

// unregister 在 TRACKING OFF / 连接关闭 / RESET 时调用。
func (tr *trackingRegistry) unregister(c *trackingClient) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.removeLocked(c)
}

func (tr *trackingRegistry) removeLocked(c *trackingClient) {
	keys, ok := tr.byClient[c]
	if !ok {
		return
	}
	for k := range keys {
		if set := tr.byKey[k]; set != nil {
			delete(set, c)
			if len(set) == 0 {
				delete(tr.byKey, k)
			}
			tr.totalItems--
		}
	}
	delete(tr.byClient, c)
	if c.bcastPrefixes != nil {
		tr.totalPrefixes -= len(c.bcastPrefixes)
	}
	delete(tr.clients, c.id)
}

// trackRead 记录读命令访问的 key（默认/OPTIN/OPTOUT）。
func (tr *trackingRegistry) trackRead(c *trackingClient, keys []string) {
	if len(keys) == 0 {
		return
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tracked, ok := tr.byClient[c]
	if !ok {
		return // 未注册（OFF/已断开）
	}
	for _, k := range keys {
		if _, dup := tracked[k]; dup {
			continue
		}
		if _, exists := tr.byKey[k]; !exists && len(tr.byKey) >= tr.maxKeys {
			tr.overflows.Add(1)
			continue // 达到上限：拒绝新增（Redis 随机淘汰；此处拒绝新增，已声明偏差）
		}
		set := tr.byKey[k]
		if set == nil {
			set = map[*trackingClient]struct{}{}
			tr.byKey[k] = set
		}
		set[c] = struct{}{}
		tracked[k] = struct{}{}
		tr.totalItems++
	}
}

// invalidate 使 keys 失效：推给追踪这些 key 的客户端与匹配的 BCAST 客户端。
// origin 为写命令的发起连接（NOLOOP 判定；过期删除/FLUSHDB 传 nil）。
// flushAll=true 时向所有追踪客户端推 `invalidate`+null。
func (tr *trackingRegistry) invalidate(keys []string, origin *connState, flushAll bool) {
	if tr == nil {
		return
	}
	type outMsg struct {
		c    *trackingClient
		keys []string
	}
	tr.mu.Lock()
	deliveries := map[*trackingClient][]string{}
	if flushAll {
		for c := range tr.byClient {
			deliveries[c] = nil
		}
	} else {
		seen := map[string]struct{}{}
		for _, k := range keys {
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			for c := range tr.byKey[k] {
				deliveries[c] = append(deliveries[c], k)
			}
			for c := range tr.byClient {
				if c.bcastPrefixes == nil {
					continue
				}
				if trackingPrefixMatch(c.bcastPrefixes, k) {
					deliveries[c] = append(deliveries[c], k)
				}
			}
		}
	}
	var out []outMsg
	for c, ks := range deliveries {
		println("invalidate delivery: client", c.id, "keys", len(ks), ks)
		if !flushAll && origin != nil && c.state == origin && c.state.trackingNoLoop {
			// NOLOOP：自己的写不通知自己，但这些 key 若此前被他人改过仍要收到。
			remaining := ks[:0]
			for _, k := range ks {
				if _, dirty := c.dirtyByOther[k]; dirty {
					remaining = append(remaining, k)
					delete(c.dirtyByOther, k)
				}
			}
			ks = remaining
			if len(ks) == 0 {
				continue
			}
		}
		// 标记「被他人改过」：对 NOLOOP 客户端记录 origin 不是自己的 key。
		if origin != nil && c.state != origin {
			for _, k := range ks {
				if c.dirtyByOther == nil {
					c.dirtyByOther = map[string]struct{}{}
				}
				c.dirtyByOther[k] = struct{}{}
			}
		}
		// Redis 实测：多 key 写（DEL m1 m2 m3）逐 key 各推一条独立 push，
		// 不是合并为一条。flushAll 仍推单条 null。
		if flushAll {
			out = append(out, outMsg{c: c, keys: nil})
		} else {
			for _, k := range ks {
				out = append(out, outMsg{c: c, keys: []string{k}})
			}
		}
	}
	tr.mu.Unlock()

	for _, m := range out {
		tr.deliver(m.c, m.keys, flushAll)
	}
}

// deliver 解析 REDIRECT 并非阻塞推送到接收方 out 队列。
func (tr *trackingRegistry) deliver(c *trackingClient, keys []string, flushAll bool) {
	target := c
	if c.redirectID != 0 {
		tr.mu.RLock()
		t := tr.clients[c.redirectID]
		tr.mu.RUnlock()
		if t == nil {
			return // REDIRECT 目标不存在（已断开）→ 丢弃
		}
		target = t
	}
	if target.state == nil || target.state.respVersion != 3 {
		return // RESP2 无 push 帧（REDIRECT 目标必须 RESP3）
	}
	var keysRESP proto.RESP
	if flushAll {
		keysRESP = &proto.Null{} // invalidate + null（全库失效）
	} else {
		elems := make([]proto.RESP, len(keys))
		for i, k := range keys {
			elems[i] = proto.NewBulkString([]byte(k))
		}
		keysRESP = &proto.NestedArray{Elems: elems}
	}
	push := &proto.Push{Elems: []proto.RESP{
		proto.NewBulkString([]byte("invalidate")),
		keysRESP,
	}}
	select {
	case target.out <- push:
	default:
		tr.dropped.Add(1)
	}
}

func trackingPrefixMatch(prefixes []string, key string) bool {
	for _, p := range prefixes {
		if p == "" || strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

// setMaxKeys 在 CONFIG SET tracking-table-max-keys 时更新上限。
func (tr *trackingRegistry) setMaxKeys(n int) {
	if n <= 0 {
		return
	}
	tr.mu.Lock()
	tr.maxKeys = n
	tr.mu.Unlock()
}

// stats 供 INFO 读取。
func (tr *trackingRegistry) stats() (clients, keys, items, prefixes int, dropped, overflows int64) {
	tr.mu.RLock()
	clients = len(tr.byClient)
	keys = len(tr.byKey)
	items = tr.totalItems
	prefixes = tr.totalPrefixes
	tr.mu.RUnlock()
	return clients, keys, items, prefixes, tr.dropped.Load(), tr.overflows.Load()
}
