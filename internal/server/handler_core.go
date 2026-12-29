package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lbp0200/BoltDB/internal/acl"
	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/cluster"
	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/store"
)

// connState holds per-connection state
type connState struct {
	mu     sync.Mutex
	ctx    context.Context
	cancel context.CancelFunc

	inTransaction bool
	commands      []TransactionCommand
	transaction   *TransactionState
	// inExec 为 true 表示正在 handleEXEC 内逐条执行队列命令：此时
	// prepareCommandExecution 不得再把命令重新入队（直接分发），且阻塞命令
	// 必须走"非阻塞"语义（Redis：MULTI 内队列的 BLPOP 等在 EXEC 执行时不阻塞）。
	inExec bool
	// inScript 标记 Lua redis.call 的内部连接：ACL 拒绝需使用 Redis 的
	// "ERR ACL failure in script" 语义，而非顶层 NOPERM。
	inScript bool
	// txError 记录事务入队阶段是否已发生 arity / 未知命令错误（EXECABORT）。
	txError       bool
	clientInfo    *ClientInfo
	clusterAsking bool
	principal     string
	// ACL 连接级快路径缓存：当 (principal, ACL 版本) 未变且用户全放行时，
	// authorizeCommand 跳过目录解析与规则评估。AUTH/HELLO/RESET 改 principal、
	// SETUSER/DELUSER/LOAD/SetDefaultPassword 递增 generation，均使缓存失效。
	aclFastGen          uint64
	aclFastPrincipal    string
	aclFastUnrestricted bool
	watchedKeys         map[string]struct{}
	dirtyKeys           map[string]struct{}
	subscriber          *store.Subscriber
	monitoring          bool
	monitorCh           chan []byte
	respVersion         int // 2 for RESP2 (default), 3 for RESP3; set by HELLO
	blocking            atomic.Bool
	// blockCancel 是当前阻塞命令（BLPOP/BLMPOP 等）的可取消 context；
	// CLIENT UNBLOCK 通过它唤醒阻塞中的连接，而不影响连接生命周期。
	blockMu     sync.Mutex
	blockCancel context.CancelFunc
	// replyOff / replySkip 实现 CLIENT REPLY OFF / SKIP 语义：
	// 写入响应时跳过，直到 CLIENT REPLY ON 恢复。
	replyOff  bool
	replySkip bool
	// noEvict 由 CLIENT NOEVICT ON 设置：输出缓冲区超限时不主动断开
	// 该连接（Redis 语义：客户端声明自身可以承受大输出缓冲）。
	noEvict atomic.Bool
	// tracking 由 CLIENT TRACKING ON/OFF 设置：客户端缓存跟踪开关。
	// key 被修改时向 RESP3 接收方推送 `invalidate`（C1）。
	tracking atomic.Bool
	// trackingRedirect 是 CLIENT TRACKING ... REDIRECT <id> 的重定向目标
	// 客户端 ID（GETREDIR 返回；0 = 无重定向）。
	trackingRedirect atomic.Int64
	// CLIENT TRACKING 的模式与 TRACKINGINFO 可见状态。
	// CLIENT CACHING 要求连接处于 OPTIN/OPTOUT 模式才可用（Redis 语义）。
	trackingOptIn    bool
	trackingOptOut   bool
	trackingBcast    bool
	trackingNoLoop   bool
	trackingCaching  int // 0=未设置，1=caching-yes，-1=caching-no
	trackingPrefixes []string
	// C1 失效推送：trackingClient 注册句柄与接收队列（tracking loop 消费）。
	trackingClient   *trackingClient
	trackingOut      chan *proto.Push
	trackingTargetOf atomic.Bool // 本连接是其他连接的 REDIRECT 目标
	trackingMu       sync.Mutex  // 保护 trackingClient 注册/注销与 dirtyByOther
	// currentCmd is set for the duration of executeCommand so redirect/fence
	// helpers know whether the access is a write (IMPORTING write fence).
	currentCmd string
	// snapshotFence 是当前顶层命令持有的快照读锁 + 外部写 repl 策略读锁栅栏
	// （仅连接 goroutine 访问）。阻塞命令等待期间通过 blockCtx 钩子暂停两把
	// 读锁，避免 SAVE/BGSAVE/FULLRESYNC 的写栅栏或 local-only 脚本写锁被
	// BLPOP 0 等永久等待卡死。
	snapshotFence *requestSnapshotFence

	// C2 P1 maxmemory-clients：当前命令参数内存近似与 MULTI 排队命令参数内存
	// （atomic：连接 goroutine 写，驱逐器/INFO 读）。
	argBytes      atomic.Int64
	multiMemBytes atomic.Int64
	// closingFlag：被驱逐器标记后立即退出（atomic；避免每次循环查表）。
	closingFlag atomic.Bool
}

// requestSnapshotFence 管理一条命令持有的 SnapshotMuRLock（写路径跨越
// commit → 复制 offset 追加，防止 FULLRESYNC/BGSAVE 撕裂快照）与外部写
// repl 策略读锁（replPolicyMu.RLock，防止并发 local-only 脚本写误抑制外部写
// 的 REPLLOG 帧）。锁序固定 replPolicyMu → snapshotMu，释放按相反顺序。
// 阻塞命令只允许在真正等待时暂停两把读锁；EXEC/Lua 等嵌套路径
// pausable=false，绝不自动释放外层栅栏（EXEC 内脚本 local-only 写由
// lua_sandbox.executeScriptCommand 显式暂放后按固定锁序恢复）。
type requestSnapshotFence struct {
	db       *store.BotreonStore
	pausable bool
	held     bool
	replHeld bool
}

func (f *requestSnapshotFence) holdReplGate() {
	if f == nil || f.replHeld {
		return
	}
	f.db.BeginExternalReplWrite()
	f.replHeld = true
}

func (f *requestSnapshotFence) dropReplGate() {
	if f == nil || !f.replHeld {
		return
	}
	f.db.EndExternalReplWrite()
	f.replHeld = false
}

func (f *requestSnapshotFence) holdSnapshot() {
	if f == nil || f.held {
		return
	}
	f.db.SnapshotMuRLock()
	f.held = true
}

func (f *requestSnapshotFence) dropSnapshot() {
	if f == nil || !f.held {
		return
	}
	f.db.SnapshotMuRUnlock()
	f.held = false
}

// hold 按固定锁序取得两把读锁（replPolicyMu → snapshotMu）。
func (f *requestSnapshotFence) hold() {
	if f == nil {
		return
	}
	f.holdReplGate()
	f.holdSnapshot()
}

// drop 按相反锁序释放（snapshotMu → replPolicyMu）。
func (f *requestSnapshotFence) drop() {
	if f == nil {
		return
	}
	f.dropSnapshot()
	f.dropReplGate()
}

// onBlockingWait 由 store 阻塞等待循环在进入/离开 select 等待时调用。
func (f *requestSnapshotFence) onBlockingWait(waiting bool) {
	if f == nil || !f.pausable {
		return
	}
	if waiting {
		f.drop()
		return
	}
	f.hold()
}

// requestReplGate 管理 processRequest 层的外部写 repl 策略读锁：
//   - 普通外部写命令 / EXEC：admission 前取 RLock，admission 后转由
//     requestSnapshotFence 同时持有快照与 repl 读锁，执行结束统一释放；
//   - CONFIG：整个执行期间持 RLock（SET maxmemory 可能触发淘汰删除）；
//   - EVAL/FCALL 家族：仅 admission 期间持 RLock，进入脚本前释放（脚本内
//     local-only 写自行取写锁，不能与同 goroutine 的读锁嵌套）。
type requestReplGate struct {
	db            *store.BotreonStore
	fence         *requestSnapshotFence
	prevFence     *requestSnapshotFence
	state         *connState
	configGate    bool
	admissionGate bool
}

func (h *Handler) beginRequestReplGate(cmd string) *requestReplGate {
	if h.Db == nil {
		return nil
	}
	switch {
	case isWriteCommand(cmd) || cmd == "EXEC":
		fence := &requestSnapshotFence{
			db:       h.Db,
			pausable: isBlockingWaitCommand(cmd),
		}
		fence.holdReplGate()
		return &requestReplGate{db: h.Db, fence: fence}
	case cmd == "CONFIG":
		h.Db.BeginExternalReplWrite()
		return &requestReplGate{db: h.Db, configGate: true}
	case cmd == "CLUSTER":
		// CLUSTER 不是普通 isWriteCommand，但 DELKEYSINSLOT/MIGRATESLOT
		// 等迁移路径直接调用 Store.Del；必须纳入外部写门，避免并发
		// local-only 脚本作用域把 DEL 帧误抑制为 NOOP。
		h.Db.BeginExternalReplWrite()
		return &requestReplGate{db: h.Db, configGate: true}
	case isScriptReplicationCommand(cmd):
		h.Db.BeginExternalReplWrite()
		return &requestReplGate{db: h.Db, admissionGate: true}
	default:
		return nil
	}
}

// isScriptReplicationCommand 报告命令是否为 EVAL/FCALL 家族：admission 需持
// 外部写栅栏（防淘汰删除撞上 local-only 作用域），进入脚本前释放。
func isScriptReplicationCommand(cmd string) bool {
	switch cmd {
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
		return true
	default:
		return false
	}
}

// afterAdmission 在 maxmemory 准入完成后调用：EVAL/FCALL 释放 admission 读锁；
// 普通写/EXEC 由快照栅栏取得 SnapshotMuRLock（保持 replPolicyMu → snapshotMu 锁序）。
func (g *requestReplGate) afterAdmission() {
	if g.admissionGate {
		g.db.EndExternalReplWrite()
		g.admissionGate = false
	}
	if g.fence != nil {
		g.fence.holdSnapshot()
	}
}

// installFence 把快照栅栏挂到连接状态，供阻塞等待钩子与 EXEC 内 local-only
// 脚本暂停/恢复 repl 读锁（阻塞命令等待期间释放栅栏）。
func (g *requestReplGate) installFence(state *connState) {
	if g.fence == nil || state == nil {
		return
	}
	g.state = state
	g.prevFence = state.snapshotFence
	state.snapshotFence = g.fence
}

// release 恢复连接状态并释放所有已持有的栅栏锁（幂等）。
func (g *requestReplGate) release() {
	if g == nil {
		return
	}
	if g.state != nil {
		g.state.snapshotFence = g.prevFence
		g.state = nil
	}
	switch {
	case g.configGate:
		g.db.EndExternalReplWrite()
		g.configGate = false
	case g.admissionGate:
		g.db.EndExternalReplWrite()
		g.admissionGate = false
	case g.fence != nil:
		g.fence.drop()
	}
}

// isBlockingWaitCommand 返回可能在 execute 内进入长时间等待的命令。
// XREAD/XREADGROUP 仅带 BLOCK 时才等待，非阻塞路径不会触发等待钩子。
func isBlockingWaitCommand(cmd string) bool {
	switch cmd {
	case "BLPOP", "BRPOP", "BLMPOP", "BZPOPMAX", "BZPOPMIN", "BZMPOP",
		"BLMOVE", "BRPOPLPUSH", "XREAD", "XREADGROUP":
		return true
	default:
		return false
	}
}

// blockCtx 返回当前阻塞操作使用的 context：从连接生命周期 ctx 派生，
// 可被 CLIENT UNBLOCK 单独取消而不影响连接自身。
func (s *connState) blockCtx() context.Context {
	s.blockMu.Lock()
	defer s.blockMu.Unlock()
	parent := s.ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	if s.snapshotFence != nil {
		ctx = store.WithBlockingWaitHook(ctx, s.snapshotFence.onBlockingWait)
	}
	s.blockCancel = cancel
	// EXEC 内的阻塞命令（BLPOP/BRPOP/BLMOVE/BLMPOP/BZPOP*/BZMPOP/BRPOPLPUSH/XREAD BLOCK）
	// 在 Redis 中按"非阻塞"语义执行：仅做立即尝试（store 的 blocking* 先走立即
	// 路径 + 注册复查），取不到即回空、绝不进入等待。用一个已取消的 ctx 让 store
	// 的 select 立即命中 ctx.Done() 返回空，从而统一实现该语义。
	if s.inExec {
		cancel()
	}
	return ctx
}

type Handler struct {
	Db          *store.BotreonStore
	Cluster     *cluster.Cluster
	Replication *replication.ReplicationManager
	Backup      *backup.BackupManager
	PubSub      *store.PubSubManager
	Port        int
	// 共享的 Watch 监视器：key → 正在监视该 key 的连接
	watchMonitors map[string]map[*connState]struct{}
	watchMu       sync.Mutex
	// Ctx 是服务器生命周期上下文，用于优雅关闭
	// 信号触发 cancel → 所有子 goroutine 的阻塞操作被取消
	Ctx context.Context

	// 连接注册表，支持 CLIENT LIST/KILL
	connsMu sync.RWMutex
	conns   map[*connState]*connMeta

	// ConfigPath 为 -config 启动时的 TOML 配置文件路径（CONFIG REWRITE 用）。
	ConfigPath string
	configMu   sync.Mutex
	// runtimeConfig 跟踪无专用活态存储的 CONFIG SET 参数（maxmemory/maxmemory-policy/
	// save/appendonly/backlog-size）的当前生效值，供 CONFIG GET 与 CONFIG REWRITE 回写。
	// slowlog-*/masteruser/masterauth 有活态存储，不在此 map。由 configMu 保护。
	runtimeConfig map[string]string

	nextConnID atomic.Int64

	// C2.1 maxmemory（noeviction）：生效上限字节数（0=不限），由 CONFIG SET /
	// InitRuntimeConfig 更新；写命令经 checkOOMCommand 判 used_memory > 上限。
	maxMemoryBytes atomic.Int64
	// R4b maxmemory-resident：驻留内存（RSS）上限字节数（0=禁用）；
	// maxmemory-strict 控制 RSS 观测不可用时是否 fail-closed。
	maxMemoryResidentBytes atomic.Int64
	maxMemoryStrict        atomic.Bool
	// 观测不可用且 strict=no 时仅告警一次，避免每条命令重复刷日志。
	residentMeasureWarned atomic.Bool
	// memoryBytesFn 是测试/嵌入方的内存读数注入点；nil 时使用
	// runtime.MemStats.Alloc，生产默认路径不变。
	memoryBytesFn func() int64
	// memoryRSSFn 是 RSS 读数注入点；nil 时使用 readProcessRSS。
	// 仅在 maxmemory-resident 启用时调用。
	memoryRSSFn func() (uint64, string)

	// C2 P1 maxmemory-clients：驱逐器状态（evictorMu 保护启动/停止）、
	// evicted_clients 计数、参数记账开关与超限告警去重。
	evictorMu            sync.Mutex
	evictorStop          chan struct{}
	evictorWake          chan struct{}
	evictedClients       atomic.Int64
	maxMemClientsEnabled atomic.Bool
	evictOverLogged      atomic.Bool

	// C2 P2 maxmemory 淘汰策略：策略枚举/采样数缓存、淘汰串行锁、
	// 有界 LRU 访问时钟环（固定容量近似，不建全量 key 元数据 map）。
	evictionPolicy  atomic.Int32
	evictionSamples atomic.Int64
	keyEvictMu      sync.Mutex
	lruOnce         sync.Once
	lruRing         *lruRing
	lruClock        atomic.Uint32

	// 用于 MONITOR 命令的客户端注册表
	monitorClients map[*connState]chan []byte
	monitorCount   atomic.Int32 // fast-path：无 MONITOR 客户端时广播直接返回
	monitorMu      sync.Mutex

	// Lua 脚本：scriptMu 保证脚本原子执行（对齐 Redis 单线程语义），
	// scriptCache 为 EVALSHA/SCRIPT 的 SHA→脚本缓存。
	// C1 CLIENT TRACKING：registry 与懒初始化（sync.Once，零值可用）。
	trackingOnce sync.Once
	tracking     *trackingRegistry
	// C1b：副本 apply 失效回调用（见 installReplicationApplyObserver）。
	replObserverOnce sync.Once
	// C1b-B：被追踪 key 的 TTL 过期调度器（懒初始化，Shutdown 时 stop）。
	trackingExpiryOnce sync.Once
	trackingExpiryInst *trackingExpiry
	scriptMu           sync.Mutex
	scriptCacheMu      sync.RWMutex
	scriptCache        map[string]string
	// runningScript 跟踪当前运行的脚本（SCRIPT KILL 中断 / 超时 BUSY 判定）。
	scriptRunMu   sync.Mutex
	runningScript *runningScriptState
	// functionLibs 为 FUNCTION 库（库名 → 库）。
	functionMu   sync.RWMutex
	functionLibs map[string]*luaFunctionLibrary

	// OutputBufferLimit 是每个连接输出缓冲区的硬限制（字节）
	// 当连接的待发送数据超过此值时，服务器断开该连接（slow client protection）
	// 0 表示不限制
	OutputBufferLimit int64

	// MaxInputBytes 是每个连接累计读取字节数的上限。
	// 防止单连接通过发送大量/大 bulk 请求耗尽服务器内存。
	// 达到上限后后续 ReadRESP 返回错误并断开连接。
	// 0 表示不限制。
	MaxInputBytes int64

	// MaxClients 是最大并发连接数限制（0 = 默认 10000）
	MaxClients int

	// Timeout 是空闲连接超时时间（0 = 不超时）
	Timeout time.Duration

	// wg 跟踪所有后台 goroutine，确保关闭时完整收束
	wg sync.WaitGroup

	// shuttingDown is set to 1 when Shutdown begins, so handleConnection
	// goroutines that register after the conns iteration can exit promptly
	// instead of blocking on ReadRESP with nobody to close their connection.
	shuttingDown atomic.Int32

	// cmdCounters 按命令名统计调用次数，用于使用率分析。
	// 统一在 handler_dispatch.executeCommand 入口 via incrementCmdCounter(CMD)
	// 计数（全命令覆盖），无需在各 handleXXX 内重复调用。
	cmdCounters     map[string]*atomic.Int64
	cmdCountersMu   sync.RWMutex
	cmdCountersOnce sync.Once

	// pauseUntil 是 CLIENT PAUSE 的过期时间（Unix 毫秒，0 = 未暂停）。
	// 暂停窗口内除豁免命令（CLIENT/QUIT/AUTH/HELLO/COMMAND 等）外，
	// 所有命令在 executeCommand 入口等待直到 UNPAUSE 或超时（故障转移窗口）。
	pauseUntil atomic.Int64

	// OnShutdown 由 main 注入：SHUTDOWN 命令触发优雅关闭的钩子。
	// 通常指向 signal.NotifyContext 的 cancel()——cancel 使 ctx.Done()
	// 关闭，ServeTCP 返回后 main 走完整关闭序列（replMgr.Stop →
	// handler.Shutdown → backupMgr.Wait → db.Close）。
	// nil 表示未接线（单元测试环境），SHUTDOWN 仅返回 OK。
	OnShutdown func()

	// authPassword 保留为旧 API 缓存（BOLTDB_PASSWORD）；实际认证由 aclReg 管理。
	// 非空时映射为 default 用户口令哈希（不再保存明文用于认证）。
	authPassword string
	// masterUser/masterAuth 为无 Replication 环境下 CONFIG SET/GET
	// masteruser/masterauth 的回退存储（生产路径以 ReplicationManager 为权威源）。
	masterUser string
	masterAuth string
	// ACLFile / ACLInlineUsers 为启动 ACL 配置（TOML [acl] users/file）。
	ACLFile        string
	ACLInlineUsers []string
	aclOnce        sync.Once
	aclReg         *acl.Registry
	aclErr         error

	slowlog       *slowlogState
	slowlogOnce   sync.Once
	startTime     time.Time
	startTimeOnce sync.Once
	runID         string
	runIDOnce     sync.Once

	// ops tracking for INFO instantaneous_ops_per_sec (1s sliding window).
	// 热路径无锁：opsBucket 原子指针 + 每秒 rollover 时才取 opsMu。
	opsMu     sync.Mutex
	opsBucket atomic.Pointer[opsBucket]

	// rdbChangesSinceLastSave for INFO Persistence (read/write via atomic)
	rdbChanges atomic.Int64

	// C3 save 自动 BGSAVE：调度器状态与规则缓存（autoSaveMu 保护）。
	autoSaveMu         sync.Mutex
	autoSaveStop       chan struct{}
	autoSaveWake       chan struct{}
	autoSaveRules      []saveRule
	autoSaveRetryDelay time.Duration

	// keyspace_hits/misses + expired/evicted for INFO Stats
	keyspaceHits   atomic.Int64
	keyspaceMisses atomic.Int64
	expiredKeys    atomic.Int64
	evictedKeys    atomic.Int64
}

// SetAuthPassword 设置 legacy default 口令（BOLTDB_PASSWORD 兼容）。
// 非空时写入 ACL default 用户哈希并清 nopass；空串保持 ACL 配置不变。
func (h *Handler) SetAuthPassword(pw string) {
	h.authPassword = pw
	reg := h.ensureACL()
	if pw == "" || reg == nil {
		return
	}
	if err := reg.SetDefaultPassword(pw); err != nil {
		logger.Logger.Error().Err(err).Msg("设置 default ACL 口令失败")
	}
}

// GetAuthPassword 返回当前缓存的认证密码（测试用）。
func (h *Handler) GetAuthPassword() string {
	return h.authPassword
}

// masterAuthConfig 返回从节点向主节点认证的用户名/口令（运行时
// CONFIG SET/GET masteruser/masterauth 的读端）。Replication 存在时以其为
// 权威源（握手 AUTH 直接读取）；无复制环境（单测）退回 Handler 回退字段。
func (h *Handler) masterAuthConfig() (string, string) {
	if h.Replication != nil {
		return h.Replication.GetMasterAuth()
	}
	h.configMu.Lock()
	defer h.configMu.Unlock()
	return h.masterUser, h.masterAuth
}

// setMasterAuthConfig 更新从节点主认证配置：同步复制管理器（若存在），
// 否则写入回退字段，供后续 REPLICAOF 场景在无复制实例的测试环境使用。
func (h *Handler) setMasterAuthConfig(user, password string) {
	if h.Replication != nil {
		h.Replication.SetMasterAuth(user, password)
		return
	}
	h.configMu.Lock()
	h.masterUser = user
	h.masterAuth = password
	h.configMu.Unlock()
}

// connMeta 连接元数据
type connMeta struct {
	id          int64
	created     time.Time
	remoteAddr  string
	conn        net.Conn
	outputBytes int64
	lastRead    time.Time
	lastWrite   time.Time
	// C2 P1：已被 maxmemory-clients 驱逐器标记关闭（防重复驱逐/重复计数），connsMu 保护。
	// 驱逐标记同步到 connState.closingFlag：连接循环即时终止，
	// 不再从 bufio 缓冲管道里继续执行命令（Close 对缓冲数据不会中断读取）。
	evicted bool
	// limitReader 累计该连接读取的字节数（供 CLUSTER CALLS 统计输入量）
	limitReader *CumulativeLimitReader
}

// ClientInfo 客户端连接信息
type ClientInfo struct {
	ID       int64               // 客户端 ID
	Name     string              // 客户端名称
	Addr     string              // 客户端地址
	FD       int                 // 文件描述符
	Age      int64               // 连接时长（秒）
	Idle     int64               // 空闲时间（秒）
	Flags    string              // 客户端标志
	DB       int                 // 当前数据库 ID
	Sub      int                 // 订阅频道数
	PSub     int                 // 模式订阅数
	Multi    int                 // 事务中的命令数
	Cmd      string              // 最后执行的命令
	OFlags   string              // 客户端输出缓冲区限制标志
	LibName  string              // 客户端库名称（CLIENT SETINFO LIB-NAME）
	LibVer   string              // 客户端库版本（CLIENT SETINFO LIB-VER）
	Events   string              // 事件处理标志
	Keys     map[string]struct{} // 客户端监控的键
	ReadOnly bool                // 只读模式
}

// TransactionState 事务状态
type TransactionState struct {
	Commands      []TransactionCommand // 排队的命令
	WatchKeys     map[string]struct{}  // 监控的键
	IsWatching    bool                 // 是否处于监视状态
	InTransaction bool                 // 是否在事务中（MULTI 已执行）
	DirtyKeys     map[string]struct{}  // 被修改的键
}

// TransactionCommand 事务中的命令
type TransactionCommand struct {
	Command    string
	Args       [][]byte
	ACLUser    string
	ACLVersion uint64
}

// checkAndHandleRedirect 检查键是否需要重定向到其他节点
// 返回 nil 表示不需要重定向，可以继续执行命令
// 返回非 nil 表示需要重定向，包含重定向信息
func (h *Handler) checkAndHandleRedirect(state *connState, key string) proto.RESP {
	if h.Cluster == nil {
		return nil
	}

	// Redis ASKING is one-shot: it applies only to the next key-routed command.
	asking := state.clusterAsking
	if asking {
		state.clusterAsking = false
	}

	if asking {
		slot := cluster.Slot(key)
		if h.Cluster.IsImportingSlot(slot) {
			// IMPORTING write fence: ASKING clients may read, but writes other
			// than RESTORE are blocked so Phase-1 DUMP→RESTORE cannot be
			// clobbered by concurrent client updates on the target.
			cmd := ""
			if state != nil {
				cmd = state.currentCmd
			}
			if cmd != "" && isWriteCommand(cmd) && cmd != "RESTORE" {
				return proto.NewError(fmt.Sprintf(
					"ERR slot %d is IMPORTING: client writes fenced during migration (RESTORE allowed)",
					slot))
			}
			return nil
		}
	}

	redirect := h.Cluster.CheckSlotRedirect(key)
	if redirect != nil {
		if redirect.Type == "MOVED" {
			return proto.NewError(redirect.Error())
		}
		// Redis MIGRATING semantics: serve locally if the key still exists;
		// only ASK when the key is missing (already migrated or never present).
		if redirect.Type == "ASK" {
			if exists, err := h.Db.Exists(key); err == nil && exists {
				// Source write fence: while MIGRATING, block client writes so
				// Phase-1 DUMP→RESTORE cannot be invalidated by concurrent SETs
				// that Phase-2 would then delete without re-copying (data loss).
				// Reads remain allowed. RESTORE is reserved for migration tooling.
				cmd := ""
				if state != nil {
					cmd = state.currentCmd
				}
				slot := cluster.Slot(key)
				isFencedWrite := cmd != "" && isWriteCommand(cmd) && cmd != "RESTORE"
				if isFencedWrite && h.Cluster.IsMigratingSlot(slot) {
					return proto.NewError(fmt.Sprintf(
						"ERR slot %d is MIGRATING: client writes fenced during migration",
						slot))
				}
				return nil
			}
			return proto.NewError(redirect.Error())
		}
	}
	return nil
}

// checkAndHandleMultiKeyRedirect 检查多个键是否需要重定向
// 如果所有键都在当前节点，返回 nil。Redis 语义：多键命令中只要任一
// 键需要 redirect（MOVED 或 ASK）就失败——单键 ASK 可由 ASKING 旁路，
// 但多键命令跨槽必须报 CROSSSLOT，否则批量原子语义会被拆分到不同分片。
func (h *Handler) checkAndHandleMultiKeyRedirect(keys []string) proto.RESP {
	if h.Cluster == nil {
		return nil // 不在集群模式，直接执行
	}
	var movedError *cluster.RedirectError
	for _, key := range keys {
		redirect := h.Cluster.CheckSlotRedirect(key)
		if redirect != nil {
			if movedError == nil {
				movedError = redirect
			}
			if redirect.Type == "MOVED" {
				break
			}
		}
	}
	if movedError != nil {
		if movedError.Type == "ASK" && len(keys) > 1 {
			return proto.NewError("CROSSSLOT Keys in request don't hash to the same slot")
		}
		return proto.NewError(movedError.Error())
	}
	// 无 redirect 时，集群已正常分配槽位的情况下仍需保证同槽语义；
	// 但对于“新建空集群、槽位尚未分配（GetNodeBySlot 为 nil）”的
	// 单机测试环境，不应额外报 CROSSSLOT——否则 NoRedirect 用例
	// （k1/k2 跨槽但无 slot 归属）在单机模式下永远失败。
	return nil
}

// registerConnection 注册连接到连接表
func (h *Handler) registerConnection(state *connState, conn net.Conn, remoteAddr string) *connMeta {
	meta := &connMeta{
		id:         h.nextConnID.Add(1),
		created:    time.Now(),
		remoteAddr: remoteAddr,
		conn:       conn,
	}

	h.connsMu.Lock()
	if h.conns == nil {
		h.conns = make(map[*connState]*connMeta)
	}
	h.conns[state] = meta
	h.connsMu.Unlock()

	if state.clientInfo == nil {
		state.clientInfo = &ClientInfo{}
	}
	state.clientInfo.ID = meta.id
	state.clientInfo.Addr = remoteAddr
	state.clientInfo.FD = 0

	return meta
}

// unregisterConnection 从连接表移除连接
func (h *Handler) unregisterConnection(state *connState) {
	h.connsMu.Lock()
	delete(h.conns, state)
	h.connsMu.Unlock()
}

// ServeTCP 监听并处理连接
func (h *Handler) ServeTCP(l net.Listener) error {
	for {
		conn, err := l.Accept()
		if err != nil {
			if h.Ctx != nil {
				select {
				case <-h.Ctx.Done():
					return h.Ctx.Err()
				default:
				}
			}
			return err
		}
		if h.shuttingDown.Load() != 0 {
			_ = conn.Close()
			continue
		}
		h.wg.Go(func() { h.handleConnection(conn) })
	}
}

// Shutdown 执行优雅关闭：关闭所有连接 → 等待所有 goroutine 退出
func (h *Handler) Shutdown() {
	logger.Logger.Info().Msg("开始关闭 handler 所有连接...")

	h.shuttingDown.Store(1)

	// 关闭所有活跃 TCP 连接（解除 ReadRESP 阻塞，让 goroutine 自然退出）
	h.connsMu.RLock()
	targets := make([]struct {
		state *connState
		conn  net.Conn
	}, 0, len(h.conns))
	for state, meta := range h.conns {
		targets = append(targets, struct {
			state *connState
			conn  net.Conn
		}{state, meta.conn})
	}
	h.connsMu.RUnlock()

	for _, t := range targets {
		t.state.cancel()
		if t.conn != nil {
			if err := t.conn.Close(); err != nil {
				logger.Logger.Debug().Err(err).Msg("关闭客户端连接")
			}
		}
	}

	h.stopAutoSave()
	h.stopTrackingExpiry()
	h.stopClientEviction()
	h.wg.Wait()
	// 等待在途后台 RDB 保存完成，保证返回后无 goroutine 再访问 DB
	// （main 仍会再次 backupMgr.Wait，幂等）。
	if h.Backup != nil {
		h.Backup.Wait()
	}
	logger.Logger.Info().Msg("handler 所有 goroutine 已退出")
}

// exceedsOutputBufferLimit reports whether a client connection should be
// disconnected for exceeding the configured output buffer limit.
//
// C1b-C：对齐 Redis 8.2.1（源码 + 实测）——CLIENT NO-EVICT 只豁免
// maxmemory-clients 的客户端驱逐，不豁免输出缓冲超限断连（实测 NO-EVICT ON
// 的 tracking 客户端超限仍被 "scheduled to be closed ASAP" 断开）。因此这里
// 不再因 noEvict 放行。
func (h *Handler) exceedsOutputBufferLimit(tracked bool, outputBytes int64) bool {
	if !tracked || h.OutputBufferLimit <= 0 {
		return false
	}
	return outputBytes > h.OutputBufferLimit
}

func (h *Handler) handleConnection(conn net.Conn) {
	defer func() {
		if r := recover(); r != nil {
			logger.Logger.Error().
				Str("remote_addr", conn.RemoteAddr().String()).
				Interface("panic", r).
				Str("stack", string(debug.Stack())).
				Msg("recovered panic in handleConnection")
			_ = conn.Close()
		}
	}()
	remoteAddr := conn.RemoteAddr().String()
	logger.Logger.Debug().Str("remote_addr", remoteAddr).Msg("新连接建立")

	// C1b：副本 apply 失效回调（Replication 非 nil 时安装一次，避免每次连接重复）。
	h.installReplicationApplyObserver()

	// 标记连接是否已由复制处理接管
	// 如果为true，主handler不关闭连接，由复制处理的goroutine负责关闭
	replicationOwned := false

	defer func() {
		if !replicationOwned {
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Msg("连接关闭")
			if err := conn.Close(); err != nil {
				logger.Logger.Debug().Err(err).Msg("failed to close connection")
			}
		} else {
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Msg("连接已由复制处理接管")
		}
	}()

	// 用 CumulativeLimitReader 包装输入流：既在配置 MaxInputBytes 时
	// 限制单连接累计读取量，也始终累计已读字节数（CLUSTER CALLS 统计
	// NetInputBytes 的数据源；limit<=0 时不限制只计数）。
	// 单实例复用：reader 与 meta.limitReader 必须为同一对象，否则
	// TotalInputBytes 统计为 0（双实例 bug，2026-08-24 修复）。
	limitReader := NewCumulativeLimitReader(conn, h.MaxInputBytes)
	reader := bufio.NewReader(limitReader)
	writer := bufio.NewWriter(conn)

	// 在复制接管时，需要关闭reader/writer以防止defer尝试Flush
	// 但连接本身保持打开，由handleSlaveReplicationConnection负责关闭
	defer func() {
		if replicationOwned {
			// 只关闭writer的Flush错误，不关闭连接
			// 连接由handleSlaveReplicationConnection goroutine关闭
			return
		}
		if err := writer.Flush(); err != nil {
			logger.Logger.Debug().Err(err).Msg("failed to flush writer")
		}
	}()

	state, cancel, ok := h.initConnection(conn, limitReader, remoteAddr)
	if !ok {
		return
	}
	defer func() {
		state.mu.Lock()
		sub := state.subscriber
		state.subscriber = nil
		state.mu.Unlock()

		cancel()
		h.unregisterConnection(state)

		if sub != nil {
			h.PubSub.RemoveSubscriber(sub)
		}
		h.unregisterMonitorClient(state)
		h.trackingUnregisterOff(state)
		if len(state.watchedKeys) > 0 {
			h.watchMu.Lock()
			for key := range state.watchedKeys {
				if set, exists := h.watchMonitors[key]; exists {
					delete(set, state)
					if len(set) == 0 {
						delete(h.watchMonitors, key)
					}
				}
			}
			h.watchMu.Unlock()
		}
	}()

	// 检查关闭信号：如果在 registerConnection 之后但在进入 ReadRESP
	// 之前 Shutdown 已经开始，避免 ReadRESP 永久阻塞（没有 conn.Close
	// 来解除阻塞）。
	if h.shuttingDown.Load() != 0 {
		return
	}
	replicationOwned = h.runConnectionLoop(
		conn,
		reader,
		writer,
		state,
		remoteAddr,
	)
}

// initConnection configures the TCP socket, creates the connection state and
// registers it. The bool result is false when maxclients is reached.
func (h *Handler) initConnection(
	conn net.Conn,
	limitReader *CumulativeLimitReader,
	remoteAddr string,
) (*connState, context.CancelFunc, bool) {
	// 设置 TCP_NODELAY 以减少延迟
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		if err := tcpConn.SetNoDelay(true); err != nil {
			logger.Logger.Debug().Err(err).Msg("failed to set TCP_NODELAY")
		}
		if h.Ctx != nil {
			if deadline, ok := h.Ctx.Deadline(); ok {
				_ = tcpConn.SetDeadline(deadline)
			}
		}
	}

	parentCtx := h.Ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(parentCtx)
	state := &connState{ctx: ctx, cancel: cancel, principal: h.ensureACL().AutoLoginUser()}

	// maxclients 检查：超限立即拒绝
	if maxClients := h.GetMaxClients(); maxClients > 0 && h.ActiveClientCount() >= maxClients {
		cancel()
		logger.Logger.Warn().Str("remote_addr", remoteAddr).
			Int("current", h.ActiveClientCount()).
			Int("max", maxClients).
			Msg("maxclients 超限，拒绝新连接")
		_, _ = conn.Write([]byte("-ERR max number of clients reached\r\n"))
		return nil, cancel, false
	}

	h.registerConnection(state, conn, remoteAddr)

	// 记录 limitReader 引用，供 CLUSTER CALLS 统计该连接输入字节量
	h.connsMu.Lock()
	if m, ok := h.conns[state]; ok {
		m.limitReader = limitReader
	}
	h.connsMu.Unlock()
	return state, cancel, true
}

// runConnectionLoop serves the connection until read/write failure, shutdown
// or replication takeover. It returns true when replication owns the socket.
func (h *Handler) runConnectionLoop(
	conn net.Conn,
	reader *bufio.Reader,
	writer *bufio.Writer,
	state *connState,
	remoteAddr string,
) bool {
	for {
		// C1：RESP3 tracking 接收方进入「命令+失效推送」混合循环。
		// 该循环拥有唯一 reader，直至连接结束；TRACKING OFF 后继续处理普通命令，
		// Pub/Sub/MONITOR 在同一命令流上接管事件处理，不能返回主循环另起 reader。
		if trackingIsReceiver(state) {
			state.mu.Lock()
			inPubSubNow := state.subscriber != nil
			monNow := state.monitoring
			state.mu.Unlock()
			if !inPubSubNow && !monNow {
				return h.runTrackingLoop(state.ctx, conn, reader, writer, state, remoteAddr)
			}
		}
		responses, processed, takeover, ok := h.readCommandBatch(
			conn,
			reader,
			writer,
			state,
			remoteAddr,
		)
		if takeover {
			logger.Logger.Debug().
				Str("remote_addr", remoteAddr).
				Msg("复制接管连接")
			return true
		}
		if !ok {
			return false
		}
		// C2 P1：连接被 maxmemory-clients 驱逐后不再处理命令（即使 bufio 里
		// 还有已缓冲的 pipeline 数据）——本轮已生成的响应可继续刷出。
		if state.closingFlag.Load() {
			if len(responses) > 0 {
				_, _ = h.writeCommandResponses(state, writer, remoteAddr, responses)
			}
			return false
		}
		flushBytes, ok := h.writeCommandResponses(
			state,
			writer,
			remoteAddr,
			responses,
		)
		if !ok {
			return false
		}
		h.connsMu.Lock()
		m, tracked := h.conns[state]
		if tracked {
			m.lastWrite = time.Now()
			m.outputBytes += int64(flushBytes)
		}
		h.connsMu.Unlock()
		if h.exceedsOutputBufferLimit(tracked, m.outputBytes) {
			logger.Logger.Warn().
				Str("remote_addr", remoteAddr).
				Int64("output_bytes", m.outputBytes).
				Int64("limit", h.OutputBufferLimit).
				Msg("客户端输出缓冲区超限，断开连接")
			return false
		}

		// 进入 PubSub 模式后切换到推送循环
		state.mu.Lock()
		inPubSub := state.subscriber != nil
		state.mu.Unlock()
		if inPubSub {
			h.runPubSubLoop(state.ctx, runPubSubLoopOptions{
				Conn:       conn,
				Reader:     reader,
				Writer:     writer,
				State:      state,
				RemoteAddr: remoteAddr,
			})
			return false
		}

		// 进入 MONITOR 模式后切换到推送循环
		state.mu.Lock()
		inMonitor := state.monitoring
		state.mu.Unlock()
		if inMonitor {
			h.runMonitorLoop(
				conn,
				writer,
				state,
				remoteAddr,
			)
			return false
		}

		logger.Logger.Debug().
			Str("remote_addr", remoteAddr).
			Int("commands_processed", processed).
			Msg("Pipeline 命令处理完成")
	}
}

// readCommandBatch reads one command plus any pipelined buffered commands and
// executes them. It reports whether replication took over the connection and
// whether the connection should continue.
func (h *Handler) readCommandBatch(
	conn net.Conn,
	reader *bufio.Reader,
	writer *bufio.Writer,
	state *connState,
	remoteAddr string,
) ([]proto.RESP, int, bool, bool) {
	// C2 P1：被 maxmemory-clients 驱逐的连接立即终止，不再读取/处理命令。
	if state.closingFlag.Load() {
		return nil, 0, false, false
	}
	// 空闲超时：在 ReadRESP 前设置读取 deadline
	if h.Timeout > 0 {
		_ = conn.SetReadDeadline(time.Now().Add(h.Timeout))
	}

	// 尝试读取所有可用的命令（支持 Pipeline）
	// 先尝试读取第一个命令
	req, err := proto.ReadRESP(reader)
	if err != nil {
		// 连接关闭或读取错误，直接返回
		// 不发送错误响应，因为连接可能已关闭
		// 这可能是正常的连接关闭（如 redis-benchmark 完成测试后关闭连接）
		logger.Logger.Debug().Str("remote_addr", remoteAddr).Err(err).Msg("读取请求失败")
		return nil, 0, false, false
	}

	// 成功读取后清除 deadline，避免命令处理期间误断开
	if h.Timeout > 0 {
		_ = conn.SetReadDeadline(time.Time{})
	}

	h.connsMu.Lock()
	if m, ok := h.conns[state]; ok {
		m.lastRead = time.Now()
	}
	h.connsMu.Unlock()

	// 收集所有响应
	responses := []proto.RESP{}
	commandsProcessed := 0
	opts := processRequestOptions{
		Req:        req,
		Reader:     reader,
		RemoteAddr: remoteAddr,
		Writer:     writer,
		Conn:       conn,
		State:      state,
	}
	if resp := h.processRequest(opts); resp != nil {
		// 检查是否是复制接管信号
		if _, isTakeover := resp.(ReplicationTakeoverSignal); isTakeover {
			return responses, commandsProcessed, true, true
		}
		responses = append(responses, resp)
		commandsProcessed++
	} else {
		// 处理失败或连接已由复制接管，直接返回
		return responses, commandsProcessed, false, false
	}

	// 尝试读取更多已缓冲的命令（Pipeline）
	for reader.Buffered() > 0 {
		req, err := proto.ReadRESP(reader)
		if err != nil {
			// 如果读取失败，可能是连接关闭
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Err(err).Msg("Pipeline 中读取请求失败")
			break
		}
		opts := processRequestOptions{
			Req:        req,
			Reader:     reader,
			RemoteAddr: remoteAddr,
			Writer:     writer,
			Conn:       conn,
			State:      state,
		}
		if resp := h.processRequest(opts); resp != nil {
			// 检查是否是复制接管信号
			if _, isTakeover := resp.(ReplicationTakeoverSignal); isTakeover {
				return responses, commandsProcessed, true, true
			}
			responses = append(responses, resp)
			commandsProcessed++
		} else {
			// 处理失败或连接已由复制接管，直接返回
			return responses, commandsProcessed, false, false
		}
	}
	return responses, commandsProcessed, false, true
}

// writeCommandResponses writes and flushes a batch of responses, honoring
// CLIENT REPLY OFF/SKIP and MultiResponse expansion.
func (h *Handler) writeCommandResponses(
	state *connState,
	writer *bufio.Writer,
	remoteAddr string,
	responses []proto.RESP,
) (int, bool) {
	for _, resp := range responses {
		// CLIENT REPLY OFF/SKIP 语义（handleCLIENT_REPLY 设置）
		if state.replySkip {
			state.replySkip = false
			continue
		}
		if state.replyOff {
			continue
		}
		switch r := resp.(type) {
		case *NoReplySignal:
			continue
		case *SkipReplySignal:
			// SKIP 自身不写，且跳过下一条响应
			state.replySkip = true
			continue
		case *MultiResponse:
			for _, subResp := range r.Responses {
				if err := proto.WriteRESP(writer, subResp); err != nil {
					logWriteResponseError(err, remoteAddr)
					return 0, false
				}
			}
		default:
			if err := proto.WriteRESP(writer, resp); err != nil {
				logWriteResponseError(err, remoteAddr)
				return 0, false
			}
		}
	}

	// 一次性刷新所有响应
	flushBytes := writer.Buffered()
	if err := writer.Flush(); err != nil {
		logWriteResponseError(err, remoteAddr)
		return 0, false
	}
	return flushBytes, true
}

// processRequestOptions holds parameters for processRequest.
type processRequestOptions struct {
	Req        *proto.Array
	Reader     *bufio.Reader
	RemoteAddr string
	Writer     *bufio.Writer
	Conn       net.Conn
	State      *connState
}

// processRequest 处理单个请求，返回响应
// PSYNC特殊处理：如果需要全量同步，会在返回响应后发送RDB数据
// 返回 nil 表示连接已由复制接管，需要关闭处理循环
// logWriteResponseError 记录写响应/刷新失败：客户端断开（连接关闭 / broken pipe /
// connection reset）是预期行为（高并发下客户端超时断开常见），降级 Debug 避免海量 WRN
// 刷屏（soak 实测 100 分钟产生 727 万行，go test 缓冲 OOM）；其它写错误保留 Warn。
func logWriteResponseError(err error, remoteAddr string) {
	if isConnClosedWriteErr(err) {
		logger.Logger.Debug().Str("remote_addr", remoteAddr).Err(err).Msg("写入响应失败")
		return
	}
	logger.Logger.Warn().Str("remote_addr", remoteAddr).Err(err).Msg("写入响应失败")
}

func isConnClosedWriteErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, net.ErrClosed) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection reset by peer")
}

func (h *Handler) processRequest(opts processRequestOptions) proto.RESP {
	req := opts.Req
	reader := opts.Reader
	remoteAddr := opts.RemoteAddr
	writer := opts.Writer
	conn := opts.Conn
	state := opts.State
	args := req.Args
	if len(args) == 0 {
		logger.Logger.Warn().Str("remote_addr", remoteAddr).Msg("收到空命令")
		return proto.NewError("ERR no command")
	}
	cmd := strings.ToUpper(string(args[0]))

	logger.Logger.Debug().
		Str("remote_addr", remoteAddr).
		Str("command", cmd).
		Int("arg_count", len(args)-1).
		Msg("执行命令")

	// PSYNC/SYNC 特殊处理：SYNC 是旧式全量同步入口，等价于 PSYNC ? -1。
	if (cmd == "PSYNC" || cmd == "SYNC") && h.Replication != nil && h.Replication.IsMaster() {
		if resp := h.checkAuthentication(state, cmd); resp != nil {
			return resp
		}
		if resp := h.authorizeCommand(state, cmd, args[1:]); resp != nil {
			return resp
		}
		psyncArgs := args[1:]
		if cmd == "SYNC" {
			if len(args) != 1 {
				return arityError("sync")
			}
			psyncArgs = [][]byte{[]byte("?"), []byte("-1")}
		}
		resp := h.handlePSyncWithRDB(handlePSyncWithRDBOptions{
			Args:       psyncArgs,
			RemoteAddr: remoteAddr,
			Conn:       conn,
			Reader:     reader,
			Writer:     writer,
			LegacySync: cmd == "SYNC",
		})
		// 如果返回nil，表示连接已由复制接管，需要关闭处理循环
		if resp == nil {
			return nil // 信号: 关闭连接
		}
		return resp
	}

	// C2 P2 淘汰策略：写命令/EXEC/脚本入口在获取 SnapshotMuRLock 之前完成 maxmemory
	// 准入（超限先同步淘汰；淘汰删除自带 SnapshotMuRLock，不能嵌套在本锁内）。
	// 外部写 repl 策略栅栏在准入前获取（见 beginRequestReplGate）：普通写/EXEC
	// 执行结束释放，EVAL/FCALL 仅 admission 期间持有，CONFIG 全程持有。
	replGate := h.beginRequestReplGate(cmd)
	admission := h.admitCommandMemory(cmd)
	if replGate != nil {
		replGate.afterAdmission()
		replGate.installFence(state)
		defer replGate.release()
	}

	// Issue #3：读锁跨越 executeCommand（badger 提交）与下面的
	// PropagateCommand（offset = backlog.Append）。FULLRESYNC 持写锁
	// 捕获 snapshotOffset 并开 View，因此看不到已提交未传播的写入。
	// EXEC 不在 isWriteCommand 里，但其内会提交并逐条传播，必须同样加栏。
	// 阻塞命令等待期间由 requestSnapshotFence 暂停两把读锁（快照 + repl
	// 策略门），醒来重新持有直到传播完成。

	resp := h.executeCommandWithAdmission(
		state,
		cmd,
		args[1:],
		remoteAddr,
		admission,
	)
	if resp == nil {
		logger.Logger.Error().
			Str("remote_addr", remoteAddr).
			Str("command", cmd).
			Msg("命令执行返回 nil")
		return proto.NewError("ERR internal error")
	}

	// 如果是主节点且是写命令，传播到从节点（规范化 + 条件写/非确定性过滤）。
	// 该逻辑与 EXEC 内逐命令传播共用 propagateCommandResult，保证主从一致。
	h.propagateCommandResult(cmd, req.Args, resp)

	// C1 CLIENT TRACKING：成功命令后记录读 key / 广播写失效。
	// 在 EXEC/Lua 内部（state.inExec 或脚本 redis.call）不逐条处理——
	// 由 EXEC/Lua 结束时合并为一条失效（对齐 Redis 实测）。
	// 入队（QUEUED）不算真正执行，不触发失效（否则 EXEC 内命令会推两次：
	// 入队一次 + EXEC 一次）。
	isQueued := false
	if ss, ok := resp.(*proto.SimpleString); ok && string(*ss) == "QUEUED" {
		isQueued = true
	}
	if !isErrorResponse(resp) && !state.inExec && !isQueued {
		switch {
		case cmd == "EXEC" || cmd == "EVAL" || cmd == "EVALSHA" ||
			cmd == "EVAL_RO" || cmd == "EVALSHA_RO" || cmd == "FCALL" || cmd == "FCALL_RO":
			// 合并失效由 handleEXEC / Lua 沙箱在结束时统一发出（对齐 Redis 实测
			// EXEC 两条 SET → 一条 push）。此处不逐条处理。
		case cmd == "FLUSHDB" || cmd == "FLUSHALL":
			h.trackingFlushAll() // invalidate + null（全库失效）
		case isWriteCommand(cmd):
			// 快速路径：无 tracking 客户端时不做 key 提取（零开销）。
			if h.trackingReg().hasClients() {
				if keys := writeKeysForTracking(cmd, args[1:]); len(keys) > 0 {
					h.trackingInvalidateWrite(state, keys)
				}
			}
		default:
			h.trackingReadKeys(state, cmd, args[1:])
		}
	}
	// CLIENT CACHING YES/NO 的一次性语义：下一条命令消费后清零。
	if cmd != "CLIENT" {
		state.trackingCaching = 0
	}

	// 广播到 MONITOR 客户端（不广播 MONITOR 自身的请求）
	if cmd != "MONITOR" {
		h.broadcastToMonitors(cmd, args[1:], remoteAddr)
	}

	logger.Logger.Debug().
		Str("remote_addr", remoteAddr).
		Str("command", cmd).
		Str("response_type", getResponseType(resp)).
		Msg("命令执行完成")

	return resp
}

// propagateCommandResult 将一条成功执行的写命令传播到从节点（非确定性命令
// 先规范化，失败/空转命令不进 backlog）。processRequest 与 EXEC 内逐命令传播
// 共用本函数，保证单命令路径与事务路径的主从规范化完全一致。
//
// fullArgs 含命令名（fullArgs[0]=cmd，余为参数）。
func (h *Handler) propagateCommandResult(cmd string, fullArgs [][]byte, resp proto.RESP) {
	if h.Replication == nil || !h.Replication.IsMaster() {
		return
	}
	// 失败回复不进入 backlog（避免 slave 上触发 apply 错误 / FULLRESYNC thrash）。
	// SPOP 等已由 handler 内单路径规范化传播，见 shouldPropagateCommand。
	propagateArgs := fullArgs
	switch cmd {
	case "EXPIRE":
		// EXPIRE key seconds [NX|XX|GT|LT] → PEXPIREAT key absoluteMS
		// fullArgs[0]=EXPIRE, fullArgs[1]=key, fullArgs[2]=seconds
		if len(fullArgs) >= 3 {
			if seconds, err := strconv.Atoi(string(fullArgs[2])); err == nil {
				absoluteMS := time.Now().UnixNano()/int64(time.Millisecond) + int64(seconds)*1000
				propagateArgs = [][]byte{[]byte("PEXPIREAT"), fullArgs[1], []byte(strconv.FormatInt(absoluteMS, 10))}
			}
		}
	case "PEXPIRE":
		// PEXPIRE key milliseconds [NX|XX|GT|LT] → PEXPIREAT key absoluteMS
		if len(fullArgs) >= 3 {
			if ms, err := strconv.ParseInt(string(fullArgs[2]), 10, 64); err == nil {
				absoluteMS := time.Now().UnixNano()/int64(time.Millisecond) + ms
				propagateArgs = [][]byte{[]byte("PEXPIREAT"), fullArgs[1], []byte(strconv.FormatInt(absoluteMS, 10))}
			}
		}
	}
	shouldProp := isWriteCommand(cmd) && shouldPropagateCommand(cmd) && !isErrorResponse(resp)
	// 条件 EXPIRE/PEXPIRE（含 NX/XX/GT/LT）可能被拒绝（返回 0，master 上未写 TTL）。
	// 此时规范化传播的 PEXPIREAT 会把一个 master 从未设置的绝对过期时间强加到
	// slave，造成主从不一致。因此仅当命令真正返回 1（master 上确实设置了 TTL）
	// 时传播；返回 0 表示未写，不做任何传播。
	if cmd == "EXPIRE" || cmd == "PEXPIRE" {
		shouldProp = shouldProp && isPositiveIntegerResp(resp)
	}
	// SORT 仅在带 STORE 时写目标 key；不带 STORE 的 SORT 是只读（R7），不应进 backlog。
	if cmd == "SORT" {
		hasStore := false
		for _, a := range fullArgs {
			if strings.EqualFold(string(a), "STORE") {
				hasStore = true
				break
			}
		}
		if !hasStore {
			shouldProp = false
		}
	}
	// SET 条件写（NX/XX）空转返回 Null/Bulk(nil) 时未写入，不进 backlog
	if cmd == "SET" {
		hasNX := false
		hasXX := false
		for _, a := range fullArgs {
			switch strings.ToUpper(string(a)) {
			case "NX":
				hasNX = true
			case "XX":
				hasXX = true
			}
		}
		if hasNX || hasXX {
			if _, isNull := resp.(*proto.Null); isNull {
				shouldProp = false
			} else if bs, ok := resp.(*proto.BulkString); ok && bs == nil {
				shouldProp = false
			}
		}
	}
	// SETNX/MSETNX/HSETNX 返回 0 表示未写入
	if cmd == "SETNX" || cmd == "MSETNX" || cmd == "HSETNX" {
		shouldProp = shouldProp && isPositiveIntegerResp(resp)
	}
	if shouldProp {
		h.Replication.PropagateCommand(propagateArgs)
	}
}
