package server

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/store"
)

// handleROLE 实现 Redis ROLE 的完整数组形状：
//   - master: [master, offset, [[replica-ip, replica-port, offset], ...]]
//   - slave:  [slave, master-ip, master-port, link-state, offset]
//
// BoltDB 的复制水位为 ts 域；offset 字段沿用该水位。主侧副本端口目前取
// 复制 TCP 连接的对端端口（REPLCONF LISTENING-PORT 尚未持久到副本元数据）。
func (h *Handler) handleROLE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return arityError("role")
	}
	if h.Replication == nil || h.Replication.GetRole() == replication.RoleMaster {
		offset := int64(0)
		replicas := &proto.NestedArray{Elems: []proto.RESP{}}
		if h.Replication != nil {
			offset = h.Replication.GetMasterReplOffset()
			replicas = roleMasterReplicas(h.Replication.GetSlaves())
		}
		return &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte(replication.RoleMaster)),
			proto.NewInteger(offset),
			replicas,
		}}
	}

	masterAddr := h.Replication.GetMasterAddr()
	masterHost := ""
	masterPort := "6379"
	if masterAddr != "" {
		if host, port, err := net.SplitHostPort(masterAddr); err == nil {
			masterHost = host
			masterPort = port
		} else {
			masterHost = masterAddr
		}
	}
	linkState := h.Replication.GetSlaveLinkState()
	// #nosec G115 —— ts 单调小步增长，远低于 MaxInt64。
	offset := int64(h.Replication.GetSlaveLastAppliedTS())
	if linkState != "connected" && offset == 0 {
		offset = -1
	}
	return &proto.NestedArray{Elems: []proto.RESP{
		proto.NewBulkString([]byte(replication.RoleSlave)),
		proto.NewBulkString([]byte(masterHost)),
		proto.NewBulkString([]byte(masterPort)),
		proto.NewBulkString([]byte(linkState)),
		proto.NewInteger(offset),
	}}
}

func roleMasterReplicas(slaves []*replication.SlaveConnection) *proto.NestedArray {
	rows := &proto.NestedArray{Elems: make([]proto.RESP, 0, len(slaves))}
	for _, slave := range slaves {
		host, port, err := net.SplitHostPort(slave.Addr)
		if err != nil {
			host = slave.Addr
			port = "0"
		}
		// #nosec G115 —— 与主侧相同，副本确认水位为 ts 域。
		ackOffset := int64(slave.GetReplAckTS())
		rows.Elems = append(rows.Elems, &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte(host)),
			proto.NewBulkString([]byte(port)),
			proto.NewInteger(ackOffset),
		}})
	}
	return rows
}

// handleHELLO 实现 HELLO 命令（含 AUTH / SETNAME 选项）。
func (h *Handler) handleHELLO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	protoLevel := 2
	if len(args) >= 1 {
		level, err := strconv.Atoi(string(args[0]))
		if err != nil || level < 2 || level > 3 {
			return proto.NewError("ERR Protocol version is not supported")
		}
		protoLevel = level
	}
	hasAuth := false
	authUser := ""
	authPass := ""
	setName := ""
	hasSetName := false
	for i := 1; i < len(args); {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "AUTH":
			if i+2 >= len(args) {
				return proto.NewError("ERR Syntax error in HELLO option 'AUTH'")
			}
			hasAuth = true
			authUser = string(args[i+1])
			authPass = string(args[i+2])
			i += 3
		case "SETNAME":
			if i+1 >= len(args) {
				return proto.NewError("ERR Syntax error in HELLO option 'SETNAME'")
			}
			name := string(args[i+1])
			for _, r := range name {
				if r <= ' ' || r == 0x7f {
					return proto.NewError("ERR Client names cannot contain spaces, newlines or special characters.")
				}
			}
			setName = name
			hasSetName = true
			i += 2
		default:
			return proto.NewError("ERR Syntax error in HELLO option '" + string(args[i]) + "'")
		}
	}
	if hasAuth {
		outcome := h.ensureACL().Authenticate(authUser, authPass)
		if !outcome.OK {
			h.logFailedAuth(state, authUser)
			return proto.NewError("WRONGPASS invalid username-password pair or user is disabled.")
		}
	}
	if h.currentUser(state) == nil {
		return proto.NewError("NOAUTH HELLO must be called with the client already authenticated, " +
			"otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client " +
			"and select the RESP protocol version at the same time")
	}
	state.mu.Lock()
	if hasAuth {
		state.principal = authUser
	}
	state.respVersion = protoLevel
	if hasSetName {
		if state.clientInfo == nil {
			state.clientInfo = &ClientInfo{}
		}
		state.clientInfo.Name = setName
	}
	id := int64(0)
	if state.clientInfo != nil {
		id = state.clientInfo.ID
	}
	state.mu.Unlock()
	role := "master"
	if h.Replication != nil {
		role = h.Replication.GetRole()
	}
	mode := "standalone"
	if h.Cluster != nil {
		mode = "cluster"
	}
	elements := []proto.RESP{
		proto.NewBulkString([]byte("server")),
		proto.NewBulkString([]byte("boltdb")),
		proto.NewBulkString([]byte("version")),
		proto.NewBulkString([]byte(Version)),
		proto.NewBulkString([]byte("proto")),
		proto.NewInteger(int64(protoLevel)),
		proto.NewBulkString([]byte("id")),
		proto.NewInteger(id),
		proto.NewBulkString([]byte("mode")),
		proto.NewBulkString([]byte(mode)),
		proto.NewBulkString([]byte("role")),
		proto.NewBulkString([]byte(role)),
		proto.NewBulkString([]byte("modules")),
		&proto.NestedArray{Elems: []proto.RESP{}},
	}
	if protoLevel == 3 {
		return &proto.Map{Elems: elements}
	}
	return &proto.NestedArray{Elems: elements}
}

// handleSAVE 实现 SAVE 命令（同步 RDB 保存；与 BGSAVE 互斥，对齐 Redis 8.2.1）。
func (h *Handler) handleSAVE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return arityError("save")
	}
	if h.Backup == nil {
		return proto.NewError("ERR backup not enabled")
	}
	base := h.rdbChanges.Load()
	if err := h.Backup.Save(); err != nil {
		if errors.Is(err, backup.ErrBackgroundSaveInProgress) {
			return proto.NewError("ERR Background save already in progress")
		}
		logger.Logger.Error().Err(err).Msg("SAVE failed")
		return proto.NewError("ERR")
	}
	// 成功同步保存：扣减保存前基线（保留并发写入期间的脏计数）。
	if base > 0 {
		h.rdbChanges.Add(-base)
	}
	return proto.OK
}

// handleBGSAVE 实现 BGSAVE [SCHEDULE] 命令（对齐 Redis 8.2.1）：
//   - 仅接受无参或 SCHEDULE；其余语法报 ERR syntax error；
//   - 已有后台保存进行中报 "Background save already in progress"；
//   - 事务 EXEC 内（非活动子进程）按 Redis 返回 "Background saving scheduled"。
func (h *Handler) handleBGSAVE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.Backup == nil {
		return proto.NewError("ERR backup not enabled")
	}
	if len(args) > 1 {
		return proto.NewError("ERR syntax error")
	}
	if len(args) == 1 && !strings.EqualFold(string(args[0]), "SCHEDULE") {
		return proto.NewError("ERR syntax error")
	}
	if state != nil && state.inExec && !h.Backup.Stats().InProgress {
		// Redis in_exec：置 rdb_bgsave_scheduled 并立即返回 scheduled；
		// BoltDB 无子进程 but 立即异步启动，行为等价。
		if err := h.startBackgroundSave(); err != nil {
			return handleBGSAVEError(err)
		}
		return proto.NewSimpleString("Background saving scheduled")
	}
	if err := h.startBackgroundSave(); err != nil {
		return handleBGSAVEError(err)
	}
	return proto.NewSimpleString("Background saving started")
}

// handleLASTSAVE 实现 LASTSAVE 命令
func (h *Handler) handleLASTSAVE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return arityError("lastsave")
	}
	if h.Backup == nil {
		return proto.NewError("ERR backup not enabled")
	}
	lastSave := h.Backup.LastSave()
	return proto.NewInteger(lastSave)
}

// handleDBSIZE 实现 DBSIZE 命令
func (h *Handler) handleDBSIZE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return arityError("dbsize")
	}
	n, err := h.Db.DBSize()
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.NewInteger(n)
}

// handleTIME 实现 TIME 命令
func (h *Handler) handleTIME(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return arityError("time")
	}
	sec, usec, err := h.Db.Time()
	if err != nil {
		return wrapStoreError(err)
	}
	return &proto.Array{Args: [][]byte{
		[]byte(strconv.FormatInt(sec, 10)),
		[]byte(strconv.FormatInt(usec, 10)),
	}}
}

// handleFLUSHDB 实现 FLUSHDB 命令
func (h *Handler) handleFLUSHDB(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// FLUSHDB 会使所有 WATCH 的 key 失效：标记所有受监视 key 为脏，
	// 使后续 EXEC 按 Redis 语义返回空（WatchError）。
	h.markAllWatchDirty()
	err := h.Db.FlushDB()
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.OK
}

// handleFLUSHALL 实现 FLUSHALL 命令
func (h *Handler) handleFLUSHALL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	h.markAllWatchDirty()
	err := h.Db.FlushDB()
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.OK
}

// handleSELECT 实现 SELECT 命令
func (h *Handler) handleSELECT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// BoltDB is a single-database implementation
	// Always return OK regardless of the database number
	if len(args) != 1 {
		return arityError("select")
	}
	idx, err := strconv.Atoi(string(args[0]))
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	// BoltDB 是单 DB 实现，但沿用既有约定 maxSupportedDBIndex（0..15 合法，
	// 与 SELECT/COPY/SWAPDB 校验一致）：合法索引返回 OK（数据不分库），越界报错。
	if idx < 0 || idx >= maxSupportedDBIndex {
		return proto.NewError("ERR DB index is out of range")
	}
	return proto.OK
}

// handleMOVE 实现 MOVE 命令
func (h *Handler) handleMOVE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// BoltDB is a single-database implementation
	// MOVE always returns 0 (key was not moved)
	if len(args) != 2 {
		return arityError("move")
	}
	// #nosec G115 - result is always 0 for single-db implementation
	return proto.NewInteger(0)
}

// handleWAIT 实现 WAIT 命令：阻塞直到至少 numreplicas 个从节点的
// ReplAckOffset >= 当前 master offset，或超时。返回已确认的从节点数。
func (h *Handler) handleWAIT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return arityError("wait")
	}
	numReplicas, ok := parseRedisInteger(args[0])
	if !ok {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	timeoutMs, ok := parseRedisInteger(args[1])
	if !ok {
		return proto.NewError("ERR timeout is not an integer or out of range")
	}
	if numReplicas < 0 {
		numReplicas = 0
	}
	if timeoutMs < 0 {
		return proto.NewError("ERR timeout is negative")
	}

	if h.Replication == nil || !h.Replication.IsMaster() {
		return proto.NewInteger(0)
	}

	// ts 域等待判据（feed-only——S2 backlog 退役）：主侧目标 = ts 水位
	// （GetMasterReplOffset 返回 ts）——从侧确认面同域比较（GetReplAckTS——
	// S2 ACK-ts applied 语义）。字节 offset 判据随 backlog 环移除。
	targetOffset := h.Replication.GetMasterReplOffset()
	deadline := time.Now().Add(time.Duration(timeoutMs) * time.Millisecond)

	for {
		acked := int64(0)
		for _, slave := range h.Replication.GetSlaves() {
			// #nosec G115——targetOffset 由非负 ts 装入 int64
			if slave.GetReplAckTS() >= uint64(targetOffset) {
				acked++
			}
		}
		if numReplicas == 0 || acked >= numReplicas {
			return proto.NewInteger(acked)
		}
		if timeoutMs == 0 || time.Now().After(deadline) {
			return proto.NewInteger(acked)
		}
		// Short poll; Redis blocks on slave ACKs — this is a bounded approximation.
		sleep := 10 * time.Millisecond
		if remaining := time.Until(deadline); remaining > 0 && remaining < sleep {
			sleep = remaining
		}
		time.Sleep(sleep)
	}
}

// handleSLOWLOG 实现 SLOWLOG 命令
func (h *Handler) handleSLOWLOG(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return arityError("slowlog")
	}
	subCommand := strings.ToUpper(string(args[0]))
	sl := h.ensureSlowlog()
	switch subCommand {
	case "GET":
		n := 128
		if len(args) >= 2 {
			v, err := strconv.Atoi(string(args[1]))
			if err != nil || v < -1 {
				return proto.NewError("ERR count should be greater than or equal to -1")
			}
			n = v
		}
		entries := sl.get(n)
		elems := make([]proto.RESP, 0, len(entries))
		for _, e := range entries {
			// Redis SLOWLOG entry: [id, timestamp, duration, [args], clientAddr, clientName]
			argsArr := make([][]byte, len(e.args))
			copy(argsArr, e.args)
			elems = append(elems, &proto.NestedArray{Elems: []proto.RESP{
				proto.NewInteger(e.id),
				proto.NewInteger(e.timestamp),
				proto.NewInteger(e.duration),
				&proto.Array{Args: argsArr},
				proto.NewBulkString([]byte(e.clientAddr)),
				proto.NewBulkString([]byte(e.clientName)),
			}})
		}
		return &proto.NestedArray{Elems: elems}
	case "LEN":
		return proto.NewInteger(int64(sl.len()))
	case "RESET":
		sl.reset()
		return proto.OK
	case "HELP":
		return &proto.Array{Args: [][]byte{
			[]byte("SLOWLOG GET [count] - returns top <count> entries from the slowlog"),
			[]byte("SLOWLOG LEN - returns the length of the slowlog"),
			[]byte("SLOWLOG RESET - clears the slowlog"),
			[]byte("SLOWLOG HELP - shows this help message"),
		}}
	default:
		return proto.NewError("ERR unknown subcommand '" + string(args[0]) + "'. Try SLOWLOG HELP.")
	}
}

// memoryStatsRESP 返回 Redis MEMORY STATS 的标准字段与数值类型。
// BadgerDB 指标当前以 0 占位，但协议形态不再把所有值都伪装成字符串。
func memoryStatsRESP(state *connState) proto.RESP {
	fields := []struct {
		name     string
		floating bool
	}{
		{name: "peak.allocated"},
		{name: "total.allocated"},
		{name: "startup.allocated"},
		{name: "replication.backlog"},
		{name: "replica.fullsync.buffer"},
		{name: "clients.slaves"},
		{name: "clients.normal"},
		{name: "cluster.links"},
		{name: "aof.buffer"},
		{name: "lua.caches"},
		{name: "functions.caches"},
		{name: "script.VMs"},
		{name: "db.0"},
		{name: "overhead.db.hashtable.lut"},
		{name: "overhead.db.hashtable.rehashing"},
		{name: "overhead.total"},
		{name: "db.dict.rehashing.count"},
		{name: "keys.count"},
		{name: "keys.bytes-per-key"},
		{name: "dataset.bytes"},
		{name: "dataset.percentage", floating: true},
		{name: "peak.percentage", floating: true},
		{name: "allocator.allocated"},
		{name: "allocator.active"},
		{name: "allocator.resident"},
		{name: "allocator.muzzy"},
		{name: "allocator-fragmentation.ratio", floating: true},
		{name: "allocator-fragmentation.bytes"},
		{name: "allocator-rss.ratio", floating: true},
		{name: "allocator-rss.bytes"},
		{name: "rss-overhead.ratio", floating: true},
		{name: "rss-overhead.bytes"},
		{name: "fragmentation", floating: true},
		{name: "fragmentation.bytes"},
	}
	resp3 := state.respVersion == 3
	elems := make([]proto.RESP, 0, len(fields)*2)
	for _, field := range fields {
		elems = append(elems, proto.NewBulkString([]byte(field.name)))
		if field.name == "db.0" {
			dbElems := []proto.RESP{
				proto.NewBulkString([]byte("overhead.hashtable.main")), proto.NewInteger(0),
				proto.NewBulkString([]byte("overhead.hashtable.expires")), proto.NewInteger(0),
			}
			if resp3 {
				elems = append(elems, &proto.Map{Elems: dbElems})
			} else {
				elems = append(elems, &proto.NestedArray{Elems: dbElems})
			}
			continue
		}
		if field.floating {
			if resp3 {
				elems = append(elems, &proto.Double{Value: 0})
			} else {
				elems = append(elems, proto.NewBulkString([]byte("0")))
			}
			continue
		}
		elems = append(elems, proto.NewInteger(0))
	}
	if resp3 {
		return &proto.Map{Elems: elems}
	}
	return &proto.NestedArray{Elems: elems}
}

// handleMEMORY 实现 MEMORY 命令
func (h *Handler) handleMEMORY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return arityError("memory")
	}
	subCommand := strings.ToUpper(string(args[0]))
	switch subCommand {
	case "USAGE":
		// MEMORY USAGE key [SAMPLES count]
		if len(args) < 2 {
			return arityError("memory|usage")
		}
		key := string(args[1])
		// 可选 SAMPLES count：Redis 语义下影响近似采样数；BoltDB 的
		// MemoryUsage 为精确估算，SAMPLES 不改变结果，但必须校验格式。
		if len(args) > 2 {
			if !strings.EqualFold(string(args[2]), "SAMPLES") || len(args) < 4 {
				return proto.NewError("ERR syntax error")
			}
			if _, err := strconv.Atoi(string(args[3])); err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
		}
		// Estimate memory usage - use key type size approximation
		size, err := h.Db.MemoryUsage(key)
		if err != nil {
			if errors.Is(err, store.ErrKeyNotFound) {
				if state.respVersion == 3 {
					return &proto.Null{}
				}
				return proto.NewBulkString(nil)
			}
			return wrapStoreError(err)
		}
		return proto.NewInteger(size)
	case "DOCTOR":
		// MEMORY DOCTOR 返回纯文本报告（bulk string）。
		return textReportRESP(state, "Sam, I detected a few issues in this Redis instance memory implants:\n\n * BoltDB uses BadgerDB for storage; memory is managed by the BadgerDB engine.\n")
	case "HELP":
		return &proto.Array{Args: [][]byte{
			[]byte("MEMORY USAGE key [SAMPLES count] - estimate memory usage of key"),
			[]byte("MEMORY DOCTOR - reports memory usage details"),
			[]byte("MEMORY STATS - returns memory usage statistics"),
			[]byte("MEMORY MALLOC-STATS - returns malloc statistics"),
			[]byte("MEMORY PURGE - attempts to purge dirty pages"),
			[]byte("MEMORY HELP - shows this help message"),
		}}
	case "STATS":
		return memoryStatsRESP(state)
	case "MALLOC-STATS":
		// MEMORY MALLOC-STATS - plain-text dump; empty (BadgerDB manages
		// its own allocator).
		return textReportRESP(state, "")
	case "PURGE":
		// MEMORY PURGE - no-op; BadgerDB handles page reclamation itself.
		return proto.OK
	default:
		return unknownSubcommand(string(args[0]), "MEMORY")
	}

	// ==================== MODULE ====================
}

// handleAUTH 实现 AUTH password 与 AUTH username password。
func (h *Handler) handleAUTH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 || len(args) > 2 {
		return proto.NewError("ERR syntax error")
	}
	username := "default"
	if len(args) == 2 {
		username = string(args[0])
	}
	password := string(args[len(args)-1])
	outcome := h.ensureACL().Authenticate(username, password)
	if len(args) == 1 && outcome.UserExists && outcome.DefaultUser && outcome.NoPass {
		return proto.NewError("ERR AUTH <password> called without any password configured for the default user. " +
			"Are you sure your configuration is correct?")
	}
	if !outcome.OK {
		h.logFailedAuth(state, username)
		return proto.NewError("WRONGPASS invalid username-password pair or user is disabled.")
	}
	state.mu.Lock()
	state.principal = username
	state.mu.Unlock()
	return proto.NewSimpleString("OK")
}

// handleDEBUG 实现 DEBUG 命令
func (h *Handler) handleDEBUG(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return arityError("debug")
	}
	subcommand := strings.ToUpper(string(args[0]))
	switch subcommand {
	case "SLEEP":
		if len(args) < 2 {
			return arityError("debug|sleep")
		}
		duration, err := strconv.ParseFloat(string(args[1]), 64)
		if err != nil || duration < 0 {
			return proto.NewError("ERR invalid sleep duration")
		}
		time.Sleep(time.Duration(duration * float64(time.Second)))
		return proto.OK
	case "OBJECT":
		if len(args) < 2 {
			return arityError("debug|object")
		}
		key := string(args[1])
		keyType, err := h.Db.Type(key)
		if err != nil {
			return wrapStoreError(err)
		}
		ttl, err := h.Db.TTL(key)
		if err != nil {
			return wrapStoreError(err)
		}
		info := fmt.Sprintf(
			"Key: %s; Type: %s; TTL: %ds",
			key,
			keyType,
			ttl,
		)
		return proto.NewBulkString([]byte(info))
	case "SEGFAULT":
		return proto.NewError("ERR DEBUG SEGFAULT requested (simulated)")
	case "ERROR":
		if len(args) < 2 {
			return arityError("debug|error")
		}
		message := string(args[1])
		return proto.NewError("ERR " + message)
	case "SET-ACTIVE-EXPIRE":
		// DEBUG SET-ACTIVE-EXPIRE <0|1> — enable/disable active expiration (testing only)
		return proto.OK
	case "GC":
		// DEBUG GC [discardRatio] — run BadgerDB value log garbage collection,
		// rewriting vlog files that are at least discardRatio (default 0.5)
		// garbage. Returns the number of vlog files rewritten.
		discardRatio := 0.5
		if len(args) >= 2 {
			r, err := strconv.ParseFloat(string(args[1]), 64)
			if err != nil || r < 0 || r > 1 {
				return proto.NewError("ERR invalid discard ratio (must be 0.0-1.0)")
			}
			discardRatio = r
		}
		// Force a full compaction first: GC picks vlog files based on discard
		// stats that the LSM only records during compaction. Without this,
		// files whose tombstones never met their data in a compaction (e.g.
		// after a FLUSHDB with few remaining L0 tables) are never rewritten.
		if err := h.Db.GetDB().Flatten(1); err != nil {
			return wrapStoreError(err)
		}
		rewritten, err := h.Db.RunValueLogGC(discardRatio)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(rewritten))
	default:
		return proto.NewError(fmt.Sprintf("ERR unknown DEBUG subcommand '%s'", subcommand))
	}
}

// handleRESET 实现 RESET 命令（Redis 6.2+）：
// 丢弃 MULTI 并清空 WATCH、退订所有 channel/pattern/shard 订阅。
// BoltDB 为单 DB 实现，SELECT 0 无操作。返回 "RESET"。
func (h *Handler) handleRESET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	state.mu.Lock()
	state.inTransaction = false
	state.commands = nil
	state.multiMemBytes.Store(0)
	state.transaction = nil
	state.txError = false
	state.principal = ""
	state.respVersion = 2
	state.replyOff = false
	state.replySkip = false
	state.clusterAsking = false
	if state.clientInfo != nil {
		state.clientInfo.Name = ""
	}
	resetClientTracking(state)
	h.trackingUnregisterOff(state)
	state.mu.Unlock()

	if state.watchedKeys != nil {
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
		state.watchedKeys = make(map[string]struct{})
	}

	// Redis RESET 只退订不关闭连接：清空订阅但保留 subscriber 与其 MessageCh
	// （订阅循环据此继续收发），协议降回 RESP2。
	if state.subscriber != nil && h.PubSub != nil {
		h.PubSub.ClearSubscriptions(state.subscriber)
	}

	return proto.NewSimpleString("RESET")
}

// handleWAITAOF 实现 WAITOF 命令（Redis 7+）：
// WAITAOF numlocal numreplicas timeout，返回 [numlocal, numreplicas]。
// BoltDB 无 AOF，numlocal 恒为 0；复制传播不做逐命令确认，numreplicas 恒为 0。
func (h *Handler) handleWAITAOF(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return arityError("waitaof")
	}
	return &proto.NestedArray{Elems: []proto.RESP{
		proto.NewInteger(0),
		proto.NewInteger(0),
	}}
}

// handleBGREWRITEAOF 实现 BGREWRITEAOF 命令：
// BoltDB 无 AOF，但返回与 Redis 一致的形式化 SimpleString（客户端兼容性）。
func (h *Handler) handleBGREWRITEAOF(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// 实测 Redis 8.2.1 在 appendonly no 时仍返回 "+Background append only file
	// rewriting started"（raw socket 确认）。BoltDB 无 AOF，返回与该参考行为一致的
	// 形式化 SimpleString，而非旧的 "disabled" 错误。
	return proto.NewSimpleString("Background append only file rewriting started")
}
