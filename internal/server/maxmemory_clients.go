package server

import (
	"context"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
)

// C2 阶段 2 P1：maxmemory-clients 客户端内存上限 + 客户端驱逐。
//
// 对齐 Redis 8.2.1（源码 getClientEvictionLimit/evictClients + 本机实测）：
//   - maxmemory-clients 接受字节值或百分比；百分比 = maxmemory * pct / 100
//     （maxmemory=0 时百分比禁用）；
//   - 生效限额钳制下限 128KiB（过小配置会钳到 128KiB，避免无法通信）；
//   - 超限时按客户端内存从大到小驱逐普通连接，跳过 CLIENT NO-EVICT；
//   - 副本连接在复制接管后不进入 h.conns（天然不被驱逐、不计入统计）。
//
// 客户端内存口径为近似估算（非逐字节），见 estimateClientMemory 注释。
const (
	clientEvictionMinLimit      = 128 * 1024
	clientEvictionCheckInterval = 100 * time.Millisecond

	clientBaseMemoryBytes      = 16 * 1024 // 每连接固定估算（状态对象/goroutine/bufio 缓冲，Redis 空闲 ≈17KB）
	clientCommandOverheadBytes = 64
	clientSubscriptionBytes    = 64 // 每条订阅（频道/模式）近似
	clientTrackedKeyBytes      = 64 // 每条被追踪 key/前缀近似
	clientTrackingItemBytes    = 64 // 预览/队列条目近似
)

const (
	maxMemoryClientsErrPrefix = "ERR CONFIG SET failed (possibly related to argument 'maxmemory-clients') - "
	maxMemoryClientsErrMemPct = maxMemoryClientsErrPrefix + "argument must be a memory or percent value"
	maxMemoryClientsErrPct    = maxMemoryClientsErrPrefix + "percentage argument must be less or equal to 100"
)

// canonicalMaxMemoryClientsValue 解析 CONFIG SET maxmemory-clients 的取值并返回
// 规范化存储形式（Redis 对齐：字节 → 十进制字节数；百分比 → "<N>%"）。
// 返回 pctErr=true 表示百分比超 100（专用错误文案），其余非法值走通用错误。
func canonicalMaxMemoryClientsValue(s string) (canonical string, pctErr, ok bool) {
	if digits, isPct := strings.CutSuffix(s, "%"); isPct {
		// 对齐 Redis string2ll：纯十进制数字、拒绝前导零（"05%"）与空串。
		if digits == "" || (len(digits) > 1 && digits[0] == '0') {
			return "", false, false
		}
		for i := range len(digits) {
			if digits[i] < '0' || digits[i] > '9' {
				return "", false, false
			}
		}
		n, err := strconv.ParseInt(digits, 10, 64)
		if err != nil {
			return "", false, false
		}
		if n > 100 {
			return "", true, false
		}
		return strconv.FormatInt(n, 10) + "%", false, true
	}
	bytes, ok := parseMemoryBytes(s)
	if !ok {
		return "", false, false
	}
	return strconv.FormatInt(bytes, 10), false, true
}

// clientEvictionLimit 返回当前生效的客户端内存限额（字节）；0 表示禁用。
func (h *Handler) clientEvictionLimit() int64 {
	raw := h.runtimeConfigValue("maxmemory-clients")
	if raw == "" || raw == "0" {
		return 0
	}
	if pctStr, isPct := strings.CutSuffix(raw, "%"); isPct {
		pct, err := strconv.ParseInt(pctStr, 10, 64)
		if err != nil || pct <= 0 {
			return 0
		}
		maxMem := h.maxMemoryBytes.Load()
		if maxMem <= 0 {
			// Redis getClientEvictionLimit：百分比仅在 maxmemory>0 时生效。
			return 0
		}
		limit := int64(math.MaxInt64)
		if maxMem <= math.MaxInt64/pct {
			limit = maxMem * pct / 100
		}
		if limit < clientEvictionMinLimit {
			limit = clientEvictionMinLimit
		}
		return limit
	}
	bytes, ok := parseMemoryBytes(raw)
	if !ok || bytes <= 0 {
		return 0
	}
	if bytes < clientEvictionMinLimit {
		bytes = clientEvictionMinLimit
	}
	return bytes
}

// commandMemoryBytes 估算一条命令参数内存（命令名 + 各参数字节 + 固定开销）。
func commandMemoryBytes(cmd string, args [][]byte) int64 {
	n := int64(clientCommandOverheadBytes + len(cmd))
	for _, a := range args {
		n += int64(len(a))
	}
	return n
}

// clientMemoryEntry 是驱逐/统计用的单连接内存快照条目。
type clientMemoryEntry struct {
	state      *connState
	conn       net.Conn
	id         int64
	remoteAddr string
	mem        int64
	noEvict    bool
}

// snapshotClientMemory 快照当前活跃（未被驱逐/标记）连接及其估算内存。
// 已标记 evicted 的连接视为已释放（等待 goroutine 清理），不再计入总量/候选。
func (h *Handler) snapshotClientMemory() []clientMemoryEntry {
	type connInfo struct {
		state      *connState
		conn       net.Conn
		id         int64
		remoteAddr string
		evicted    bool
	}
	h.connsMu.RLock()
	infos := make([]connInfo, 0, len(h.conns))
	for state, meta := range h.conns {
		infos = append(infos, connInfo{state, meta.conn, meta.id, meta.remoteAddr, meta.evicted})
	}
	h.connsMu.RUnlock()

	trackingMem := h.trackingReg().snapshotClientMemory()
	entries := make([]clientMemoryEntry, 0, len(infos))
	for _, ci := range infos {
		if ci.evicted {
			continue
		}
		mem := int64(clientBaseMemoryBytes)
		mem += ci.state.argBytes.Load()
		mem += ci.state.multiMemBytes.Load()
		ci.state.mu.Lock()
		sub := ci.state.subscriber
		ci.state.mu.Unlock()
		if sub != nil {
			mem += int64(sub.TotalSubscriptions()) * clientSubscriptionBytes
		}
		mem += trackingMem[ci.state]
		entries = append(entries, clientMemoryEntry{
			state:      ci.state,
			conn:       ci.conn,
			id:         ci.id,
			remoteAddr: ci.remoteAddr,
			mem:        mem,
			noEvict:    ci.state.noEvict.Load(),
		})
	}
	return entries
}

// clientMemoryTotals 返回 INFO memory 的 mem_clients_normal/mem_clients_slaves。
// BoltDB 复制接管连接不进入 h.conns，slaves 恒 0（已声明简化）。
func (h *Handler) clientMemoryTotals() (normal, slaves int64) {
	for _, e := range h.snapshotClientMemory() {
		normal += e.mem
	}
	return normal, 0
}

// markConnEvicted 在连接表内原子标记已被驱逐（CAS 语义，防重复驱逐/重复计数）。
func (h *Handler) markConnEvicted(state *connState) bool {
	h.connsMu.Lock()
	defer h.connsMu.Unlock()
	meta, ok := h.conns[state]
	if !ok || meta.evicted {
		return false
	}
	meta.evicted = true
	state.closingFlag.Store(true)
	return true
}

// closeEvictedClient 关闭被驱逐连接（cancel 连接上下文 + Close）。
// 调用方不得持有 connsMu。
func (h *Handler) closeEvictedClient(e clientMemoryEntry, limit int64) {
	var cancel context.CancelFunc
	e.state.mu.Lock()
	cancel = e.state.cancel
	e.state.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if e.conn != nil {
		_ = e.conn.Close()
	}
	h.evictedClients.Add(1)
	logger.Logger.Warn().
		Int64("client_id", e.id).
		Str("remote_addr", e.remoteAddr).
		Int64("client_mem_bytes", e.mem).
		Int64("limit", limit).
		Msg("Evicting client: maxmemory-clients exceeded")
}

// evictClientsIfNeeded 检查客户端内存总量，超限按内存降序驱逐普通连接
// （跳过 CLIENT NO-EVICT），直到回到限额以下或无更多可驱逐连接。
func (h *Handler) evictClientsIfNeeded() {
	limit := h.clientEvictionLimit()
	if limit <= 0 {
		return
	}
	entries := h.snapshotClientMemory()
	var total int64
	for _, e := range entries {
		total += e.mem
	}
	if total < limit {
		h.evictOverLogged.Store(false)
		return
	}
	sort.SliceStable(entries, func(i, j int) bool { return entries[i].mem > entries[j].mem })
	for _, e := range entries {
		if total < limit {
			break
		}
		if e.noEvict || e.state == nil || e.conn == nil {
			continue
		}
		if !h.markConnEvicted(e.state) {
			continue
		}
		h.closeEvictedClient(e, limit)
		total -= e.mem
	}
	if total >= limit {
		// 对齐 Redis "Over client maxmemory after evicting all evictable clients"
		// （仅剩 NO-EVICT/不可驱逐连接时告警；状态稳定期间只记一次，避免每 100ms 刷屏）。
		if h.evictOverLogged.CompareAndSwap(false, true) {
			logger.Logger.Warn().
				Int64("client_memory", total).
				Int64("limit", limit).
				Msg("Over client maxmemory after evicting all evictable clients")
		}
		return
	}
	h.evictOverLogged.Store(false)
}

// clientEvictionLoop 周期检查客户端内存（对齐 Redis beforeSleep/clientsCron 的实时驱逐语义）。
func (h *Handler) clientEvictionLoop(stop, wake <-chan struct{}) {
	ticker := time.NewTicker(clientEvictionCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-wake:
		case <-ticker.C:
		}
		h.evictClientsIfNeeded()
	}
}

// ensureClientEvictor 惰性启动驱逐 goroutine（仅当限额 > 0 且未关闭时）。
func (h *Handler) ensureClientEvictor() {
	if h.shuttingDown.Load() != 0 {
		return
	}
	h.evictorMu.Lock()
	defer h.evictorMu.Unlock()
	if h.evictorStop != nil {
		return
	}
	stop := make(chan struct{})
	wake := make(chan struct{}, 1)
	h.evictorStop = stop
	h.evictorWake = wake
	h.wg.Go(func() { h.clientEvictionLoop(stop, wake) })
}

// stopClientEviction 停止驱逐 goroutine（Shutdown 调用；可重复调用）。
func (h *Handler) stopClientEviction() {
	h.evictorMu.Lock()
	stop := h.evictorStop
	h.evictorStop = nil
	h.evictorWake = nil
	h.evictorMu.Unlock()
	if stop != nil {
		close(stop)
	}
}

// wakeClientEvictor 立即唤醒一次检查（CONFIG 变更后）。
func (h *Handler) wakeClientEvictor() {
	h.evictorMu.Lock()
	wake := h.evictorWake
	h.evictorMu.Unlock()
	if wake != nil {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

// clientMemoryConfigChanged 在 maxmemory / maxmemory-clients 变更（含启动配置）后
// 同步驱逐器状态：限额 > 0 启用命令参数记账并启动/唤醒驱逐 goroutine；否则关闭记账。
func (h *Handler) clientMemoryConfigChanged() {
	if h.clientEvictionLimit() > 0 {
		h.maxMemClientsEnabled.Store(true)
		h.ensureClientEvictor()
		h.wakeClientEvictor()
		return
	}
	h.maxMemClientsEnabled.Store(false)
}
