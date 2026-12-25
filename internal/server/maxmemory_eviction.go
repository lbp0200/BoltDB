package server

import (
	"math/rand/v2"
	"runtime"
	"sort"
	"strconv"
	"sync"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// C2 阶段 2 P2：maxmemory 淘汰策略（近似采样，对齐 Redis 8.2.1 行为）。
//
// 支持：noeviction（C2.1 已有）、allkeys-lru、volatile-lru、allkeys-random、
// volatile-random、volatile-ttl。明确不做 allkeys-lfu / volatile-lfu（CONFIG SET 报错）。
//
// 近似说明：
//   - 候选由 store.SampleKeys 随机起点 Seek 采样（有界成本，不做全库扫描）；
//   - LRU 用有界「热键访问时钟环」（容量固定，不建全量 key 元数据 map），未命中环
//     视为最冷（clock=0）；环满按任意条目淘汰（近似 CLOCK），属于声明偏差；
//   - TTL 过滤/排序用 store.TTL（秒级，与过期存储一致）。
const (
	maxEvictionKeysPerCall = 4096
	maxEvictionBatch       = 64
	evictionLRUShards      = 16
	evictionLRUShardCap    = 100_000 / evictionLRUShards
	evictionDefaultSamples = 5
)

type evictionPolicy int32

const (
	policyNoEviction evictionPolicy = iota
	policyAllkeysLRU
	policyVolatileLRU
	policyAllkeysRandom
	policyVolatileRandom
	policyVolatileTTL
)

func (p evictionPolicy) volatileOnly() bool {
	return p == policyVolatileLRU || p == policyVolatileRandom || p == policyVolatileTTL
}

func (p evictionPolicy) isLRU() bool {
	return p == policyAllkeysLRU || p == policyVolatileLRU
}

func parseEvictionPolicy(s string) (evictionPolicy, bool) {
	switch s {
	case "noeviction":
		return policyNoEviction, true
	case "allkeys-lru":
		return policyAllkeysLRU, true
	case "volatile-lru":
		return policyVolatileLRU, true
	case "allkeys-random":
		return policyAllkeysRandom, true
	case "volatile-random":
		return policyVolatileRandom, true
	case "volatile-ttl":
		return policyVolatileTTL, true
	default:
		return policyNoEviction, false
	}
}

func (p evictionPolicy) name() string {
	switch p {
	case policyAllkeysLRU:
		return "allkeys-lru"
	case policyVolatileLRU:
		return "volatile-lru"
	case policyAllkeysRandom:
		return "allkeys-random"
	case policyVolatileRandom:
		return "volatile-random"
	case policyVolatileTTL:
		return "volatile-ttl"
	default:
		return "noeviction"
	}
}

// lruShard 是热键访问时钟环的一个分片：key → 最近访问时钟（uint32 单调递增）。
type lruShard struct {
	mu    sync.Mutex
	clock map[string]uint32
}

// lruRing 是有界近似 LRU 访问记录（不保存全量 key 元数据）。
type lruRing struct {
	shards [evictionLRUShards]lruShard
}

func newLRURing() *lruRing {
	return &lruRing{}
}

func lruShardIndex(key string) uint32 {
	var h uint32 = 2166136261
	for i := range len(key) {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h % evictionLRUShards
}

// touch 记录 key 最近访问时钟；分片满时任意淘汰一条旧记录（近似 CLOCK）。
func (r *lruRing) touch(key string, clock uint32) {
	sh := &r.shards[lruShardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.clock == nil {
		sh.clock = make(map[string]uint32, 64)
	}
	if _, exists := sh.clock[key]; !exists && len(sh.clock) >= evictionLRUShardCap {
		for old := range sh.clock {
			delete(sh.clock, old)
			break
		}
	}
	sh.clock[key] = clock
}

// clockOf 返回 key 的最近访问时钟；未在环中返回 0（视为最冷）。
func (r *lruRing) clockOf(key string) uint32 {
	sh := &r.shards[lruShardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.clock[key]
}

func (r *lruRing) remove(key string) {
	sh := &r.shards[lruShardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	delete(sh.clock, key)
}

// ensureLRURing 惰性创建 LRU 环。
func (h *Handler) ensureLRURing() *lruRing {
	h.lruOnce.Do(func() {
		h.lruRing = newLRURing()
	})
	return h.lruRing
}

// evictionLRUActive 报告当前策略是否需要记录访问时钟（热路径快速判断）。
func (h *Handler) evictionLRUActive() bool {
	return evictionPolicy(h.evictionPolicy.Load()).isLRU()
}

// touchEvictionKeys 记录成功命令访问的 key 时钟（仅 LRU 策略下调用）。
func (h *Handler) touchEvictionKeys(keys []string) {
	if len(keys) == 0 || !h.evictionLRUActive() {
		return
	}
	ring := h.ensureLRURing()
	for _, k := range keys {
		ring.touch(k, h.lruClock.Add(1))
	}
}

// maxMemorySamplesFromConfig 返回生效采样数（1..64，默认 5）。
func (h *Handler) maxMemorySamplesFromConfig() int {
	n := evictionDefaultSamples
	if v, err := strconv.Atoi(h.runtimeConfigValue("maxmemory-samples")); err == nil && v >= 1 && v <= 64 {
		n = v
	}
	return n
}

// applyMaxMemoryPolicyConfig 在 maxmemory-policy / maxmemory-samples 变更（含启动配置）
// 后同步策略缓存，并在启用淘汰策略且已超限时立即执行一次淘汰
// （对齐 Redis 8.2.1 实测：CONFIG SET maxmemory/policy 触发同步淘汰）。
func (h *Handler) applyMaxMemoryPolicyConfig() {
	pol, ok := parseEvictionPolicy(h.runtimeConfigValue("maxmemory-policy"))
	if !ok {
		pol = policyNoEviction
	}
	h.evictionPolicy.Store(int32(pol))
	h.evictionSamples.Store(int64(h.maxMemorySamplesFromConfig()))
	if pol != policyNoEviction && h.maxMemoryBytes.Load() > 0 {
		h.maybeEvictForMemory()
	}
}

// maybeEvictForCommand 在写命令/EXEC/脚本入口（processRequest 取 SnapshotMuRLock 之前）
// 尝试淘汰，避免持有快照读锁时写 store。
func (h *Handler) maybeEvictForCommand(cmd string) {
	if h.evictionPolicy.Load() == int32(policyNoEviction) {
		return
	}
	switch cmd {
	case "EXEC", "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
	default:
		if !isWriteCommand(cmd) {
			return
		}
	}
	h.maybeEvictForMemory()
}

// maybeEvictForMemory 在当前内存超限时按策略淘汰直到回到限额以下、无可淘汰 key
// 或达到单次淘汰上限。串行执行（keyEvictMu），内部淘汰删除带 SnapshotMuRLock
// （与写命令同级的 RDB/FULLRESYNC 快照屏障）。
func (h *Handler) maybeEvictForMemory() {
	pol := evictionPolicy(h.evictionPolicy.Load())
	if pol == policyNoEviction || h.maxMemoryBytes.Load() <= 0 || h.Db == nil {
		return
	}
	if !h.memoryOverLimit() {
		return
	}
	h.keyEvictMu.Lock()
	defer h.keyEvictMu.Unlock()
	h.evictForMemoryLocked()
}

// evictForMemoryLocked 调用方必须持有 keyEvictMu。
func (h *Handler) evictForMemoryLocked() {
	if h.maxMemoryBytes.Load() <= 0 {
		return
	}
	pol := evictionPolicy(h.evictionPolicy.Load())
	if pol == policyNoEviction {
		return
	}
	samples := int(h.evictionSamples.Load())
	if samples < 1 || samples > 64 {
		samples = evictionDefaultSamples
	}
	evicted := 0
	batch := 1
	for evicted < maxEvictionKeysPerCall {
		if !h.memoryOverLimit() {
			return
		}
		need := max(samples, batch)
		candidates, err := h.Db.SampleKeys(need, pol.volatileOnly())
		if err != nil || len(candidates) == 0 {
			return
		}
		victims := h.pickEvictionVictims(pol, candidates, batch)
		if len(victims) == 0 {
			return
		}
		n := h.deleteEvictedKeys(victims)
		if n == 0 {
			return
		}
		evicted += n
		// C2.1 口径边界：MemStats.Alloc 在 Go GC 前不会因删除 key 下降；
		// 仅在内存超限的淘汰路径中主动 GC，使下一轮判断反映真实释放量。
		runtime.GC()
		if batch < maxEvictionBatch {
			batch *= 2
		}
	}
}

// pickEvictionVictims 从采样候选中按策略选出最多 batch 个淘汰目标。
func (h *Handler) pickEvictionVictims(
	pol evictionPolicy,
	candidates []string,
	batch int,
) []string {
	if len(candidates) == 0 || batch <= 0 {
		return nil
	}
	// 随机打散：随机策略直接取前 batch；LRU/TTL 排序时同值（同 clock/TTL）
	// 也获得随机的平局顺序，避免固定偏向前缀 key。
	rand.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	if batch > len(candidates) {
		batch = len(candidates)
	}
	switch pol {
	case policyAllkeysRandom, policyVolatileRandom:
		return candidates[:batch]
	case policyAllkeysLRU, policyVolatileLRU:
		ring := h.ensureLRURing()
		type cand struct {
			key   string
			clock uint32
		}
		cs := make([]cand, 0, len(candidates))
		for _, k := range candidates {
			cs = append(cs, cand{key: k, clock: ring.clockOf(k)})
		}
		sort.SliceStable(cs, func(i, j int) bool { return cs[i].clock < cs[j].clock })
		out := make([]string, 0, batch)
		for _, c := range cs[:batch] {
			out = append(out, c.key)
		}
		return out
	case policyVolatileTTL:
		type cand struct {
			key string
			ttl int64
		}
		cs := make([]cand, 0, len(candidates))
		for _, k := range candidates {
			ttl, err := h.Db.TTL(k)
			if err != nil || ttl < 0 {
				continue
			}
			cs = append(cs, cand{key: k, ttl: ttl})
		}
		if len(cs) == 0 {
			return nil
		}
		sort.SliceStable(cs, func(i, j int) bool { return cs[i].ttl < cs[j].ttl })
		if batch > len(cs) {
			batch = len(cs)
		}
		out := make([]string, 0, batch)
		for _, c := range cs[:batch] {
			out = append(out, c.key)
		}
		return out
	default:
		return nil
	}
}

// deleteEvictedKeys 删除一批被淘汰 key（带快照读锁屏障），并完成：
// tracking 失效（含过期调度清理）、主节点 DEL 传播到副本、evicted_keys 计数。
// 返回实际删除的 key（不存在的跳过）。调用方不得持有 connsMu/state.mu。
func (h *Handler) deleteEvictedKeys(keys []string) int {
	if len(keys) == 0 {
		return 0
	}
	deleted := make([]string, 0, len(keys))
	if h.Db != nil {
		h.Db.SnapshotMuRLock()
		for _, k := range keys {
			n, err := h.Db.Del(k)
			if err != nil || n <= 0 {
				continue
			}
			deleted = append(deleted, k)
		}
		h.Db.SnapshotMuRUnlock()
	}
	if len(deleted) == 0 {
		return 0
	}
	if h.evictionLRUActive() {
		ring := h.ensureLRURing()
		for _, k := range deleted {
			ring.remove(k)
		}
	}
	// 与 DEL 写路径一致：失效 tracking 客户端并清理过期调度。
	h.trackingInvalidateWrite(nil, deleted)
	// 主节点淘汰删除传播到副本（Redis 8.2.1 实测：主节点淘汰的 key 在副本同步消失，
	// 副本自身 evicted_keys 不递增；主节点以 DEL 传播）。
	args := make([][]byte, 0, len(deleted)+1)
	args = append(args, []byte("DEL"))
	for _, k := range deleted {
		args = append(args, []byte(k))
	}
	h.propagateCommandResult("DEL", args, proto.NewInteger(int64(len(deleted))))
	h.evictedKeys.Add(int64(len(deleted)))
	logger.Logger.Debug().
		Int("evicted", len(deleted)).
		Msg("maxmemory 淘汰删除 keys")
	return len(deleted)
}
