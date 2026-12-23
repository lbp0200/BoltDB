package server

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"
)

// slowlogEntry 是单条慢日志（Redis SLOWLOG 语义的最小可用子集）。
type slowlogEntry struct {
	id         int64
	timestamp  int64 // unix seconds
	duration   int64 // microseconds
	args       [][]byte
	clientAddr string
	clientName string
}

const (
	defaultSlowlogThreshold = 10000 // microseconds (10ms), Redis 默认
	defaultSlowlogMaxLen    = 128
	maxSlowlogArgLen        = 128
	maxSlowlogArgs          = 32
)

// slowlogState 维护内存慢日志环形缓冲与阈值配置。
// threshold/maxLen 用 atomic 存储，供每命令热路径无锁预判（绝大多数命令不达阈值）。
type slowlogState struct {
	mu        sync.Mutex
	threshold atomic.Int64 // 微秒；0 = 记录所有，<0 = 禁用（与 Redis 一致）
	maxLen    atomic.Int64
	nextID    int64
	entries   []slowlogEntry // 新→旧
}

func newSlowlogState() *slowlogState {
	s := &slowlogState{}
	s.threshold.Store(defaultSlowlogThreshold)
	s.maxLen.Store(defaultSlowlogMaxLen)
	return s
}

func (s *slowlogState) setThreshold(us int64) {
	s.threshold.Store(us)
}

func (s *slowlogState) setMaxLen(n int) {
	n = max(n, 0)
	s.maxLen.Store(int64(n))
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) > n {
		s.entries = s.entries[:n]
	}
}

func (s *slowlogState) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = nil
}

func (s *slowlogState) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

func (s *slowlogState) get(n int) []slowlogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n <= 0 || n > len(s.entries) {
		n = len(s.entries)
	}
	out := make([]slowlogEntry, n)
	copy(out, s.entries[:n])
	return out
}

// EnsureSlowlog 保证 Handler.slowlog 非空（兼容手写 &Handler{} 的零星测试与 main 构造）。
func (h *Handler) EnsureSlowlog() {
	h.slowlogOnce.Do(func() {
		if h.slowlog == nil {
			h.slowlog = newSlowlogState()
		}
	})
}

// ApplySlowlogConfig 以启动 TOML 配置覆盖 slowlog 阈值/长度（nil 保持出厂默认）。
// 供 main 加载 [server] slowlog-log-slower-than / slowlog-max-len 后调用。
func (h *Handler) ApplySlowlogConfig(thresholdUS, maxLen *int64) {
	sl := h.ensureSlowlog()
	if thresholdUS != nil {
		sl.setThreshold(*thresholdUS)
	}
	if maxLen != nil {
		sl.setMaxLen(int(*maxLen))
	}
}

// EnsureStartTime 保证 Handler.startTime 非零（用于 INFO uptime 真值）。
func (h *Handler) EnsureStartTime() {
	h.startTimeOnce.Do(func() {
		if h.startTime.IsZero() {
			h.startTime = time.Now()
		}
	})
}

func (h *Handler) ensureSlowlog() *slowlogState {
	h.slowlogOnce.Do(func() {
		if h.slowlog == nil {
			h.slowlog = newSlowlogState()
		}
	})
	return h.slowlog
}

func (h *Handler) uptimeSeconds() int64 {
	if h.startTime.IsZero() {
		return 0
	}
	return int64(time.Since(h.startTime).Seconds())
}

func (h *Handler) ensureRunID() string {
	h.runIDOnce.Do(func() {
		if h.runID == "" {
			// 40 hex chars like Redis run_id
			var b [20]byte
			if _, err := rand.Read(b[:]); err != nil {
				// fallback to uuid
				u := uuid.New().String()
				h.runID = hex.EncodeToString([]byte(u))[:40]
				return
			}
			h.runID = hex.EncodeToString(b[:])
		}
	})
	return h.runID
}

func (h *Handler) rdbChangesSinceLastSave() int64 {
	return h.rdbChanges.Load()
}

func (h *Handler) bumpRdbChanges() {
	h.rdbChanges.Add(1)
}

func (h *Handler) recordKeyspaceHit() {
	h.keyspaceHits.Add(1)
}

func (h *Handler) recordKeyspaceMiss() {
	h.keyspaceMisses.Add(1)
}

// recordKeyspaceLookup mirrors redis lookupKeyRead stats: one hit when the key
// exists, one miss otherwise. The lookup happens before the type check, so
// WRONGTYPE paths still count as a hit (verified against redis-server 8.2.1).
// Call sites must invoke this only after argument parsing succeeds, matching
// redis where syntax errors return before any lookup.
func (h *Handler) recordKeyspaceLookup(key string) {
	if exists, err := h.Db.Exists(key); err == nil {
		if exists {
			h.recordKeyspaceHit()
		} else {
			h.recordKeyspaceMiss()
		}
	}
}

func (h *Handler) recordKeyspaceLookups(keys []string) {
	for _, k := range keys {
		h.recordKeyspaceLookup(k)
	}
}

// expired_keys 仅统计 immediate-expiry 分支（见 docs/plans/TODO.md 决策记录）：
// EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT 在 TTL<=0 或时间戳已过时立即删除的成功路径。
// Badger 自然到期（SET EX/PX 后的 lazy 过期）不计入该值，DBSIZE/未命中已能反映。
func (h *Handler) recordExpired() {
	h.expiredKeys.Add(1)
}

// opsBucket 是 INFO instantaneous_ops_per_sec 的按秒计数桶。
// cur 为 sec 这一秒的命令数；prev 为上一秒（rollover 时的 cur 快照）。
type opsBucket struct {
	sec  int64
	cur  atomic.Int64
	prev atomic.Int64
}

// recordOps 计入一次命令。无锁快路径：仅每秒 rollover 时取一次 opsMu；
// 跨秒瞬间可能丢恰好一次的计数（纯统计，可接受）。
func (h *Handler) recordOps() {
	now := time.Now().Unix()
	b := h.opsBucket.Load()
	if b == nil || b.sec != now {
		h.rollOpsBucket(now)
		b = h.opsBucket.Load()
	}
	b.cur.Add(1)
}

func (h *Handler) rollOpsBucket(now int64) {
	h.opsMu.Lock()
	defer h.opsMu.Unlock()
	b := h.opsBucket.Load()
	if b != nil && b.sec == now {
		return
	}
	nb := &opsBucket{sec: now}
	if b != nil && now-b.sec <= 1 {
		nb.prev.Store(b.cur.Load())
	}
	h.opsBucket.Store(nb)
}

func (h *Handler) instantaneousOps() int64 {
	b := h.opsBucket.Load()
	if b == nil {
		return 0
	}
	switch time.Now().Unix() - b.sec {
	case 0:
		return b.cur.Load() + b.prev.Load()
	case 1:
		return b.cur.Load()
	default:
		return 0
	}
}

// maybeSlowlogOptions holds parameters for maybeSlowlog.
type maybeSlowlogOptions struct {
	Start      time.Time
	State      *connState
	Cmd        string
	Args       [][]byte
	RemoteAddr string
}

// maybeSlowlog 在命令耗时超过 SLOWLOG 阈值时记录慢日志。
// 先用原子阈值/上限做无锁预判（默认 10ms 阈值下几乎所有命令直接返回），
// 命中后才取时钟、拿 state.mu 读 clientInfo 并构造参数拷贝。
func (h *Handler) maybeSlowlog(opts maybeSlowlogOptions) {
	start := opts.Start
	state := opts.State
	cmd := opts.Cmd
	args := opts.Args
	remoteAddr := opts.RemoteAddr
	sl := h.ensureSlowlog()
	th := sl.threshold.Load()
	if th < 0 || sl.maxLen.Load() == 0 {
		return
	}
	elapsed := time.Since(start)
	if elapsed.Microseconds() < th {
		return
	}
	clientName := ""
	if state != nil && state.clientInfo != nil {
		state.mu.Lock()
		clientName = state.clientInfo.Name
		state.mu.Unlock()
	}
	sl.add(addOptions{
		Duration:   elapsed,
		Cmd:        cmd,
		Args:       args,
		ClientAddr: remoteAddr,
		ClientName: clientName,
	})
}

// addOptions holds parameters for add.
type addOptions struct {
	Duration   time.Duration
	Cmd        string
	Args       [][]byte
	ClientAddr string
	ClientName string
}

// add 记录一条慢日志，需在命令执行后调用。
// add 记录一条慢命令。cmd 非空时作为首元素拼到 args 前（热路径不在调用方
// 预先构造 fullArgs——绝大多数命令没超阀值，不应为 SLOWLOG 分配而买单）。
func (s *slowlogState) add(opts addOptions) {
	duration := opts.Duration
	cmd := opts.Cmd
	args := opts.Args
	clientAddr := opts.ClientAddr
	clientName := opts.ClientName
	us := duration.Microseconds()
	th := s.threshold.Load()
	if th < 0 || s.maxLen.Load() == 0 || us < th {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// 锁内再读一次（CONFIG SET 可并发修改阈值/上限）。
	th = s.threshold.Load()
	maxLen := int(s.maxLen.Load())
	if th < 0 || maxLen == 0 || us < th {
		return
	}
	// 截断参数前先做敏感参数脱敏（AUTH/HELLO AUTH/MIGRATE AUTH/ACL SETUSER 等）。
	if cmd != "" {
		args = redactArgs(cmd, args)
	} else if len(args) > 0 {
		cmdName := strings.ToUpper(string(args[0]))
		merged := make([][]byte, 0, len(args))
		merged = append(merged, args[0])
		merged = append(merged, redactArgs(cmdName, args[1:])...)
		args = merged
	}
	// 截断参数，避免大 bulk 撑爆内存。
	n := len(args)
	if cmd != "" {
		n++
	}
	copied := make([][]byte, 0, min(n, maxSlowlogArgs))
	appendCopy := func(a []byte) {
		b := make([]byte, len(a))
		copy(b, a)
		if len(b) > maxSlowlogArgLen {
			b = b[:maxSlowlogArgLen]
		}
		copied = append(copied, b)
	}
	if cmd != "" {
		appendCopy([]byte(cmd))
	}
	for _, a := range args {
		if len(copied) >= maxSlowlogArgs {
			break
		}
		appendCopy(a)
	}
	e := slowlogEntry{
		id:         s.nextID,
		timestamp:  time.Now().Unix(),
		duration:   us,
		args:       copied,
		clientAddr: clientAddr,
		clientName: clientName,
	}
	s.nextID++
	s.entries = append([]slowlogEntry{e}, s.entries...)
	if len(s.entries) > maxLen {
		s.entries = s.entries[:maxLen]
	}
}
