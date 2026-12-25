package server

import (
	"net"
	"strconv"
	"strings"
	"unsafe"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// installReplicationApplyObserver 在 handler 开始服务连接时注册副本 apply 回调。
//
// C1b：副本经复制流执行主节点命令走 internal/replication 的 executeReplicatedCommand
// 直写 store，绕过 processRequest 的 tracking 钩子——必须由回调补发失效。
// 仅在 handler 开始服务连接时安装一次；Replication 为 nil 时不消耗 Once。
func (h *Handler) installReplicationApplyObserver() {
	if h.Replication == nil {
		return
	}
	h.replObserverOnce.Do(func() {
		h.Replication.SetApplyObserver(trackingApplyObserver{h: h})
	})
}

// trackingApplyObserver 是 replication.ApplyObserver 的 server 实现：
// 复用唯一命令目录（writeKeysForTracking）提取写 key，origin=nil（主节点写入源，
// NOLOOP 语义与 Redis 副本一致：副本上的 tracking 客户端全部收到失效）。
type trackingApplyObserver struct{ h *Handler }

func (o trackingApplyObserver) OnReplicatedCommand(args [][]byte) {
	h := o.h
	tr := h.trackingReg()
	if !tr.hasClients() || len(args) == 0 {
		return
	}
	cmd := strings.ToUpper(string(args[0]))
	switch cmd {
	case "FLUSHDB", "FLUSHALL":
		h.trackingFlushAll()
		return
	}
	if keys := writeKeysForTracking(cmd, args[1:]); len(keys) > 0 {
		tr.invalidate(keys, nil, false)
		h.refreshTrackingExpiry(keys)
	}
}

// OnDatasetReplaced：FULLRESYNC 整体替换数据集 → 全库失效（invalidate + null）。
func (o trackingApplyObserver) OnDatasetReplaced() {
	tr := o.h.trackingReg()
	if !tr.hasClients() {
		return
	}
	o.h.trackingFlushAll()
}

// trackingReg 懒初始化 registry（Handler.trackingOnce，零值 &Handler{} 也可用，
// 无需改 main/测试的构造点，也避免早先 sync.Map 方案在测试里泄漏 Handler 引用）。
func (h *Handler) trackingReg() *trackingRegistry {
	h.trackingOnce.Do(func() {
		tr := newTrackingRegistry(h.trackingTableMaxKeys())
		tr.closeClient = h.closeTrackingClient
		h.tracking = tr
	})
	return h.tracking
}

// closeTrackingClient 在失效推送队列溢出时关闭目标连接（对齐 Redis 输出缓冲超限：
// "scheduled to be closed ASAP for overcoming of output buffer limits"）。
// 客户端重连后本地缓存重建，避免静默丢失效导致永久陈旧。
func (h *Handler) closeTrackingClient(tc *trackingClient) {
	st := tc.state
	if st == nil {
		return
	}
	var conn net.Conn
	h.connsMu.RLock()
	if meta := h.conns[st]; meta != nil {
		conn = meta.conn
	}
	h.connsMu.RUnlock()
	st.mu.Lock()
	cancel := st.cancel
	st.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}
	logger.Logger.Warn().
		Int64("client_id", tc.id).
		Msg("tracking 失效推送队列溢出，断开客户端连接（对齐 Redis 输出缓冲超限）")
}

func (h *Handler) trackingTableMaxKeys() int {
	if v := h.runtimeConfigValue("tracking-table-max-keys"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 1_000_000
}

// trackingRegisterOn 在 CLIENT TRACKING ON 成功后注册本连接到 registry。
// 每次 ON 重建 trackingClient（覆盖旧模式），由 registry.register 负责先注销旧的。
func (h *Handler) trackingRegisterOn(state *connState, redirectID int64, bcast bool, prefixes []string) bool {
	tr := h.trackingReg()
	state.trackingMu.Lock()
	defer state.trackingMu.Unlock()
	if state.trackingOut == nil {
		state.trackingOut = make(chan *proto.Push, trackingOutQueueSize)
	}
	// clientInfo 在真实连接上由 initConnection 设置；测试手写 connState 时
	// 为 nil——用 state 指针地址作为唯一 ID，保证注册可用（不影响 REDIRECT，
	// 因为 REDIRECT 需要显式 client id）。
	var id int64
	if state.clientInfo != nil {
		id = state.clientInfo.ID
	} else {
		id = int64(uintptr(unsafe.Pointer(state)))
	}
	var bcastPrefixes []string
	if bcast {
		bcastPrefixes = prefixes
		if bcastPrefixes == nil {
			bcastPrefixes = []string{}
		}
	}
	c := &trackingClient{
		id:            id,
		state:         state,
		out:           state.trackingOut,
		redirectID:    redirectID,
		bcastPrefixes: bcastPrefixes,
		dirtyByOther:  map[string]struct{}{},
	}
	if !tr.register(c) {
		return false
	}
	state.trackingClient = c
	return true
}

// trackingUnregisterOff 在 TRACKING OFF / 连接关闭 / RESET 时注销。
func (h *Handler) trackingUnregisterOff(state *connState) {
	state.trackingMu.Lock()
	c := state.trackingClient
	state.trackingClient = nil
	state.trackingMu.Unlock()
	if c == nil {
		return
	}
	tr := h.trackingReg()
	tr.unregister(c)
	if !tr.hasClients() {
		// 最后一个 tracking 客户端注销：清理全部过期调度（无 tracking 零开销）。
		h.clearTrackingExpiry()
	}
}

// trackingReadKeys 在成功读命令后记录 key（默认/OPTIN/OPTOUT）。
// cachingOnce 是「上一条 CLIENT CACHING YES/NO 的一次性标志」。
func (h *Handler) trackingReadKeys(state *connState, cmd string, args [][]byte) {
	if !state.tracking.Load() || state.trackingBcast {
		return
	}
	// OPTIN：仅当 cachingOnce=yes；OPTOUT：排除 cachingOnce=no。
	if state.trackingOptIn && state.trackingCaching <= 0 {
		return
	}
	if state.trackingOptOut && state.trackingCaching < 0 {
		return
	}
	c := state.currentTrackingClient()
	if c == nil {
		return
	}
	keys := readKeysForTracking(cmd, args)
	if len(keys) == 0 {
		return
	}
	h.trackingReg().trackRead(c, keys)
	// C1b-B：被追踪 key 若带 TTL，登记过期调度（到期推 invalidate）。
	h.refreshTrackingExpiry(keys)
}

// trackingInvalidateWrite 在成功写命令后使 keys 失效。
func (h *Handler) trackingInvalidateWrite(state *connState, keys []string) {
	if len(keys) == 0 {
		return
	}
	h.trackingReg().invalidate(keys, state, false)
	// C1b-B：写后刷新过期调度（SET 带 TTL / EXPIRE 改期 → 重排；
	// SET 无 TTL / PERSIST / DEL → 取消旧定时器，避免到期误推）。
	h.refreshTrackingExpiry(keys)
}

// trackingFlushAll 在 FLUSHDB/FLUSHALL 后推送全库失效。
func (h *Handler) trackingFlushAll() {
	h.trackingReg().invalidate(nil, nil, true)
	// C1b-B：全库失效同时清理过期调度。
	h.clearTrackingExpiry()
}

func (s *connState) currentTrackingClient() *trackingClient {
	s.trackingMu.Lock()
	defer s.trackingMu.Unlock()
	return s.trackingClient
}

// readKeysForTracking 复用 ACL 唯一命令目录提取读 key（与 GETKEYSANDFLAGS 同源）。
func readKeysForTracking(cmd string, args [][]byte) []string {
	catalog := getACLCatalog()
	leaf, recognized, unknownSub := catalog.resolveACLLeaf(cmd, args)
	if !recognized || unknownSub {
		return nil
	}
	reqs := catalog.keyRequirements(leaf, args)
	keys := make([]string, 0, len(reqs))
	for _, r := range reqs {
		if r.NeedWrite && !r.NeedRead {
			continue // 只追踪读 key（写 key 由写路径失效处理）
		}
		keys = append(keys, r.Key)
	}
	return keys
}

// writeKeysForTracking 复用同一目录提取写 key（RENAME 源+目标、DEL 多 key、COPY 目标等）。
func writeKeysForTracking(cmd string, args [][]byte) []string {
	catalog := getACLCatalog()
	leaf, recognized, unknownSub := catalog.resolveACLLeaf(cmd, args)
	if !recognized || unknownSub {
		return nil
	}
	reqs := catalog.keyRequirements(leaf, args)
	keys := make([]string, 0, len(reqs))
	for _, r := range reqs {
		if r.NeedWrite || r.NeedRead {
			keys = append(keys, r.Key)
		}
	}
	return keys
}
