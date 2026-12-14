package server

import (
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"

	"github.com/google/uuid"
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
type slowlogState struct {
	mu        sync.Mutex
	threshold int64 // 微秒；0 = 记录所有，<0 = 禁用（与 Redis 一致）
	maxLen    int
	nextID    int64
	entries   []slowlogEntry // 新→旧
}

func newSlowlogState() *slowlogState {
	return &slowlogState{
		threshold: defaultSlowlogThreshold,
		maxLen:    defaultSlowlogMaxLen,
	}
}

func (s *slowlogState) setThreshold(us int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.threshold = us
}

func (s *slowlogState) setMaxLen(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxLen = max(n, 0)
	if len(s.entries) > s.maxLen {
		s.entries = s.entries[:s.maxLen]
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

func (h *Handler) recordOps() {
	sec := time.Now().Unix()
	h.opsMu.Lock()
	defer h.opsMu.Unlock()
	// keep only last 2 seconds for instantaneous calc
	if len(h.opsTimestamps) > 0 && h.opsTimestamps[len(h.opsTimestamps)-1] == sec {
		h.opsCounts[len(h.opsCounts)-1]++
		return
	}
	h.opsTimestamps = append(h.opsTimestamps, sec)
	h.opsCounts = append(h.opsCounts, 1)
	if len(h.opsTimestamps) > 2 {
		h.opsTimestamps = h.opsTimestamps[1:]
		h.opsCounts = h.opsCounts[1:]
	}
}

func (h *Handler) instantaneousOps() int64 {
	now := time.Now().Unix()
	h.opsMu.Lock()
	defer h.opsMu.Unlock()
	var total int64
	for i, ts := range h.opsTimestamps {
		if now-ts <= 1 {
			total += h.opsCounts[i]
		}
	}
	return total
}

// add 记录一条慢日志，需在命令执行后调用。
// add 记录一条慢命令。cmd 非空时作为首元素拼到 args 前（热路径不在调用方
// 预先构造 fullArgs——绝大多数命令没超阀值，不应为 SLOWLOG 分配而买单）。
func (s *slowlogState) add(duration time.Duration, cmd string, args [][]byte, clientAddr, clientName string) {
	us := duration.Microseconds()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.threshold < 0 {
		return
	}
	if s.maxLen == 0 {
		return
	}
	if us < s.threshold {
		return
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
	if len(s.entries) > s.maxLen {
		s.entries = s.entries[:s.maxLen]
	}
}
