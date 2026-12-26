package server

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
)

// pauseExempt 报告命令是否在 CLIENT PAUSE 窗口内豁免（不被阻塞等待）。
// 连接/认证/管理类命令必须豁免，否则 CLIENT UNPAUSE 自身无法执行、
// 心跳和认证也会被卡死。
func (h *Handler) pauseExempt(cmd string) bool {
	switch cmd {
	case "CLIENT", "QUIT", "AUTH", "HELLO", "COMMAND", "PING", "SHUTDOWN":
		// SHUTDOWN 是管理命令：即使处于 CLIENT PAUSE 窗口也必须立即
		// 执行，否则暂停期间无法优雅关停服务器。
		return true
	}
	return false
}

// waitPauseWindow 阻塞当前命令直到 CLIENT PAUSE 窗口结束：
// pauseUntil 归零（CLIENT UNPAUSE 调用）或当前时间超过 pauseUntil
// （暂停超时自动恢复）。连接上下文取消（关闭/服务器关闭）时立即返回，
// 避免优雅关闭被暂停窗口拖住。轮询间隔 10ms 保证 UNPAUSE 及时生效。
// 使用 time.NewTimer 避免 time.After 在循环中的 Timer 泄漏（每 10ms 一个
// Timer 直至触发，若 ctx 先取消则 Timer 残留至 GC）。
func (h *Handler) waitPauseWindow(state *connState) {
	for {
		until := h.pauseUntil.Load()
		if until == 0 || time.Now().UnixMilli() >= until {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-state.ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-timer.C:
		}
	}
}

// executeCommand 供测试与未持有快照锁的直接调用：入口先完成淘汰策略下的内准入
// （嵌套路径用 executeCommandWithAdmission 复用外层决定）。
//
//nolint:unused // 仅测试直接调用；生产路径走 executeCommandWithAdmission。
func (h *Handler) executeCommand(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	return h.executeCommandWithAdmission(state, cmd, args, remoteAddr, h.admitCommandMemory(cmd))
}

func (h *Handler) executeCommandWithAdmission(
	state *connState,
	cmd string,
	args [][]byte,
	remoteAddr string,
	admission memoryAdmission,
) proto.RESP {
	if state == nil {
		return proto.NewError("ERR internal error: nil connState")
	}
	if h.maxMemClientsEnabled.Load() {
		// C2 P1：命令执行期间记录参数字节，供 maxmemory-clients 客户端内存估算。
		state.argBytes.Store(commandMemoryBytes(cmd, args))
		defer state.argBytes.Store(0)
	}
	// 脚本超时 BUSY：仅外部客户端命令检查（inExec=true 的 EXEC 内 / 脚本内 redis.call 跳过，
	// 由外层 EXEC/EVAL 命令判定）；SCRIPT KILL / SHUTDOWN / 连接管理命令放行。
	if !state.inExec && h.scriptTimedOut() && !isScriptBusyWhitelist(cmd, args) {
		return proto.NewError("BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.")
	}
	start := time.Now()
	finish := h.trackCommandExecution(
		cmd,
		start,
		state,
		args,
		remoteAddr,
	)
	defer finish()
	resp, reset, rejected := h.prepareCommandExecution(state, cmd, args, admission)
	if rejected {
		return resp
	}
	defer reset()

	resp = h.dispatchCommandGroups(state, cmd, args, remoteAddr)
	h.recordEvictionAccess(cmd, args, resp)
	// C3：rdb_changes_since_last_save 仅统计实际执行成功的写命令（入队/拒绝/失败不计；
	// 与 Redis dirty 语义对齐；为命令级近似，MSET 等多键命令仍计 1）。
	if isWriteCommand(cmd) && !isErrorResponse(resp) {
		h.rdbChanges.Add(1)
	}
	return resp
}

// dispatchCommandGroups 按 A→D 分发命令，未命中走未知命令处理。
func (h *Handler) dispatchCommandGroups(
	state *connState,
	cmd string,
	args [][]byte,
	remoteAddr string,
) proto.RESP {
	if resp, ok := h.dispatchCommandGroupA(
		state,
		cmd,
		args,
		remoteAddr,
	); ok {
		return resp
	}
	if resp, ok := h.dispatchCommandGroupB(
		state,
		cmd,
		args,
		remoteAddr,
	); ok {
		return resp
	}
	if resp, ok := h.dispatchCommandGroupC(
		state,
		cmd,
		args,
		remoteAddr,
	); ok {
		return resp
	}
	if resp, ok := h.dispatchCommandGroupD(
		state,
		cmd,
		args,
		remoteAddr,
	); ok {
		return resp
	}
	return h.handleUnknownCommand(state, cmd, args)
}

// recordEvictionAccess 在 LRU 淘汰策略下记录成功命令访问的 key（读与写 key 均
// 经唯一命令目录提取；QUEUED 入队不算执行；错误响应不记录）。
func (h *Handler) recordEvictionAccess(cmd string, args [][]byte, resp proto.RESP) {
	if !h.evictionLRUActive() || isErrorResponse(resp) {
		return
	}
	if ss, ok := resp.(*proto.SimpleString); ok && string(*ss) == "QUEUED" {
		return
	}
	if keys := writeKeysForTracking(cmd, args); len(keys) > 0 {
		h.touchEvictionKeys(keys)
	}
}

// dispatchConnection dispatches a family of client commands.
func (h *Handler) dispatchConnection(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	// 连接命令
	case "PING":
		// Redis：PING → +PONG；PING msg → $msg；≥2 个参数 → arity 错误。
		switch len(args) {
		case 0:
			return proto.NewSimpleString("PONG")
		case 1:
			return proto.NewBulkString(args[0])
		default:
			return proto.NewError("ERR wrong number of arguments for 'ping' command")
		}

	case "COMMAND":
		return handleCommand(state, args)

	case "QUIT":
		state.cancel()
		return proto.NewSimpleString("OK")

	case "ROLE":
		return h.handleROLE(state, args, remoteAddr)

	case "ECHO":
		if len(args) != 1 {
			return arityError("echo")
		}
		return proto.NewBulkString(args[0])

	case "ACL":
		return h.handleACL(state, args)

	case "CLIENT":
		return h.handleCLIENT(state, args, remoteAddr)
	case "HELLO":
		return h.handleHELLO(state, args, remoteAddr)

	case "AUTH":
		return h.handleAUTH(state, args, remoteAddr)
	case "RESET":
		return h.handleRESET(state, args, remoteAddr)

	case "SELECT":
		return h.handleSELECT(state, args, remoteAddr)

	case "ASKING":
		state.clusterAsking = true
		logger.Logger.Debug().Msg("收到 ASKING 命令")
		return proto.OK

	// ==================== READONLY ====================
	case "READONLY":
		// READONLY - enter read-only mode (for replicas in read-write splitting scenarios)
		// This is primarily used in Redis Cluster for replica nodes
		return proto.NewSimpleString("OK")

	// ==================== READWRITE ====================
	case "READWRITE":
		// READWRITE - exit read-only mode
		return proto.NewSimpleString("OK")

	}
	return nil
}

// dispatchDiagnostics dispatches a family of client commands.
func (h *Handler) dispatchDiagnostics(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	// ==================== LOLWUT ====================
	case "LOLWUT":
		// LOLWUT [VERSION version] - Redis version sanity check
		version := "redis.bolt." + Version
		if len(args) > 0 {
			if !strings.EqualFold(string(args[0]), "VERSION") || len(args) != 2 {
				return proto.NewError("ERR syntax error")
			}
			if _, err := strconv.Atoi(string(args[1])); err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			version = string(args[1])
		}
		// 文本报告在 RESP3 使用 verbatim string，RESP2 使用 bulk string。
		result := fmt.Sprintf("BoltDB %s - A disk-persistent Redis-compatible database", version)
		return textReportRESP(state, result)

	// ==================== LATENCY ====================
	case "LATENCY":
		if len(args) < 1 {
			return arityError("latency")
		}
		subCmd := strings.ToUpper(string(args[0]))
		switch subCmd {
		case "LATEST":
			// LATENCY LATEST - return latest latency samples
			return &proto.Array{Args: [][]byte{}}
		case "RESET":
			// LATENCY RESET [EVENT ...] - reset latency data
			return proto.NewInteger(0)
		case "HELP":
			return &proto.Array{Args: [][]byte{
				[]byte("LATENCY LATEST - returns the latest latency samples"),
				[]byte("LATENCY RESET [EVENT ...] - reset latency data for events"),
				[]byte("LATENCY DOCTOR - analyzes latency issues"),
				[]byte("LATENCY HELP - shows this help message"),
			}}
		case "DOCTOR":
			// LATENCY DOCTOR 返回纯文本报告（bulk string）。
			return textReportRESP(state, "I'm sorry, Dave, I can't do that. Latency monitoring is disabled in this BoltDB instance.")
		case "GRAPH":
			// LATENCY GRAPH <event> - ASCII graph; BoltDB records no
			// samples, so every event errors exactly like Redis does.
			if len(args) != 2 {
				return arityError("latency|graph")
			}
			event := string(args[1])
			return proto.NewError(fmt.Sprintf("No samples available for event '%s'", event))
		case "HISTORY":
			// LATENCY HISTORY <event> - time series; no samples recorded.
			if len(args) != 2 {
				return arityError("latency|history")
			}
			return &proto.Array{Args: [][]byte{}}
		case "HISTOGRAM":
			// LATENCY HISTOGRAM [event ...] - latency percentiles;
			// RESP3 wire is a Map (like Redis 8.2), RESP2 an array.
			// No samples recorded, so both are empty.
			if state.respVersion == 3 {
				return &proto.Map{Elems: []proto.RESP{}}
			}
			return &proto.Array{Args: [][]byte{}}
		default:
			return unknownSubcommand(string(args[0]), "LATENCY")
		}

	case "MODULE":
		if len(args) < 1 {
			return arityError("module")
		}
		subCommand := strings.ToUpper(string(args[0]))
		switch subCommand {
		case "LIST":
			// Return empty array - no modules loaded
			return &proto.Array{Args: [][]byte{}}
		case "LOAD", "LOADEX":
			// BoltDB has no module system — same error Redis gives when
			// the module file cannot be loaded.
			return proto.NewError("ERR Error loading the extension. Please check the server logs.")
		case "UNLOAD":
			return proto.NewError("ERR Error unloading module: no such module with that name")
		case "HELP":
			return &proto.Array{Args: [][]byte{
				[]byte("MODULE LIST - list loaded modules"),
				[]byte("MODULE HELP - shows this help message"),
			}}
		default:
			return unknownSubcommand(string(args[0]), "MODULE")
		}

	case "DEBUG":
		return h.handleDEBUG(state, args, remoteAddr)

	case "MONITOR":
		if len(args) > 0 {
			return arityError("monitor")
		}
		state.mu.Lock()
		state.monitoring = true
		state.mu.Unlock()
		h.registerMonitorClient(state)
		return proto.OK

	case "SLOWLOG":
		return h.handleSLOWLOG(state, args, remoteAddr)

	case "MEMORY":
		return h.handleMEMORY(state, args, remoteAddr)
	case "INFO":
		section := ""
		if len(args) >= 1 {
			section = strings.ToUpper(string(args[0]))
		}
		info := h.buildInfoResponse(section)
		// Redis 8.2.1 实测：INFO 在 RESP2 为 bulk string，RESP3 为 verbatim string
		// （=N\r\ntxt:...），非 Map。
		return textReportRESP(state, info)

	}
	return nil
}

// dispatchAdmin dispatches a family of client commands.
func (h *Handler) dispatchAdmin(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	// 备份命令
	case "SAVE":
		return h.handleSAVE(state, args, remoteAddr)

	case "BGSAVE":
		return h.handleBGSAVE(state, args, remoteAddr)

	case "BGREWRITEAOF":
		return h.handleBGREWRITEAOF(state, args, remoteAddr)

	case "WAITAOF":
		return h.handleWAITAOF(state, args, remoteAddr)

	case "LASTSAVE":
		return h.handleLASTSAVE(state, args, remoteAddr)

	case "DBSIZE":
		return h.handleDBSIZE(state, args, remoteAddr)

	case "TIME":
		return h.handleTIME(state, args, remoteAddr)

	case "FLUSHDB":
		return h.handleFLUSHDB(state, args, remoteAddr)

	case "FLUSHALL":
		return h.handleFLUSHALL(state, args, remoteAddr)

	case "MOVE":
		return h.handleMOVE(state, args, remoteAddr)

	case "WAIT":
		return h.handleWAIT(state, args, remoteAddr)

	case "SHUTDOWN":
		return h.handleSHUTDOWN(state, args, remoteAddr)

	case "MIGRATE":
		return h.handleMIGRATE(state, args, remoteAddr)

	case "CONFIG":
		return h.handleCONFIG(state, args, remoteAddr)

	// Cluster命令
	case "CLUSTER":
		return h.handleCLUSTER(state, args, remoteAddr)
	}
	return nil
}

// dispatchReplication dispatches a family of client commands.
func (h *Handler) dispatchReplication(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	// 复制命令
	case "REPLICAOF", "SLAVEOF":
		if h.Replication == nil {
			return proto.NewError("ERR replication not enabled")
		}
		if len(args) != 2 {
			return arityError(strings.ToLower(cmd))
		}
		host := string(args[0])
		port := string(args[1])
		if strings.EqualFold(host, "NO") && strings.EqualFold(port, "ONE") {
			// 停止复制
			replication.StopSlaveReplication(h.Replication)
			return proto.OK
		}
		portNumber, valid := parseRedisInteger(args[1])
		if !valid || portNumber < 0 || portNumber > 65535 {
			return proto.NewError("ERR Invalid master port")
		}
		// 启动复制
		masterAddr := fmt.Sprintf("%s:%s", host, port)
		if err := replication.StartSlaveReplication(h.Replication, h.Db, masterAddr); err != nil {
			return wrapLogError(err)
		}
		return proto.OK

	// 注意：PSYNC 命令由 processRequest 中的 handlePSyncWithRDB 特殊处理
	// 这里不需要处理，master 节点会在收到 PSYNC 时直接发送 RDB 数据

	case "FAILOVER":
		return h.handleFAILOVER(state, args, remoteAddr)

	case "PSYNC", "SYNC":
		if h.Replication == nil {
			return proto.NewError("ERR replication not enabled")
		}
		if (cmd == "PSYNC" && len(args) < 2) || (cmd == "SYNC" && len(args) != 0) {
			return arityError(strings.ToLower(cmd))
		}
		return proto.NewError("ERR PSYNC is handled by the replication layer")

	case "REPLCONF":
		return h.handleREPLCONF(state, args, remoteAddr)

	}
	return nil
}

// dispatchString dispatches a family of client commands.
func (h *Handler) dispatchString(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "SET":
		return h.handleSET(state, args, remoteAddr)

	case "GET":
		return h.handleGET(state, args, remoteAddr)

	case "GETDEL":
		return h.handleGETDEL(state, args, remoteAddr)

	case "GETEX":
		return h.handleGETEX(state, args, remoteAddr)

	case "SETEX":
		return h.handleSETEX(state, args, remoteAddr)

	case "PSETEX":
		return h.handlePSETEX(state, args, remoteAddr)

	case "SETNX":
		return h.handleSETNX(state, args, remoteAddr)

	case "GETSET":
		return h.handleGETSET(state, args, remoteAddr)

	case "MGET":
		return h.handleMGET(state, args, remoteAddr)

	case "MSET":
		return h.handleMSET(state, args, remoteAddr)

	case "MSETNX":
		return h.handleMSETNX(state, args, remoteAddr)

	case "INCR":
		return h.handleINCR(state, args, remoteAddr)

	case "INCRBY":
		return h.handleINCRBY(state, args, remoteAddr)

	case "DECR":
		return h.handleDECR(state, args, remoteAddr)

	case "DECRBY":
		return h.handleDECRBY(state, args, remoteAddr)

	case "INCRBYFLOAT":
		return h.handleINCRBYFLOAT(state, args, remoteAddr)

	case "APPEND":
		return h.handleAPPEND(state, args, remoteAddr)

	case "STRLEN":
		return h.handleSTRLEN(state, args, remoteAddr)

	case "GETRANGE", "SUBSTR":
		return h.handleGETRANGE(state, args, remoteAddr)

	case "SETRANGE":
		return h.handleSETRANGE(state, args, remoteAddr)

	}
	return nil
}

// dispatchBit dispatches a family of client commands.
func (h *Handler) dispatchBit(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "SETBIT":
		return h.handleSETBIT(state, args, remoteAddr)

	case "GETBIT":
		return h.handleGETBIT(state, args, remoteAddr)

	case "BITCOUNT":
		return h.handleBITCOUNT(state, args, remoteAddr)

	case "BITOP":
		return h.handleBITOP(state, args, remoteAddr)

	case "BITFIELD":
		return h.handleBITFIELD(state, args, remoteAddr)

	case "BITFIELD_RO":
		return h.handleBITFIELD_RO(state, args, remoteAddr)

	case "BITPOS":
		return h.handleBITPOS(state, args, remoteAddr)

	case "BITLEN":
		return h.handleBITLEN(state, args, remoteAddr)

	}
	return nil
}

// dispatchKey dispatches a family of client commands.
func (h *Handler) dispatchKey(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	// 通用键管理命令
	case "UNLINK":
		return h.handleUNLINK(state, args, remoteAddr)

	case "DEL":
		return h.handleDEL(state, args, remoteAddr)

	case "EXISTS":
		return h.handleEXISTS(state, args, remoteAddr)

	case "PFADD":
		return h.handlePFADD(state, args, remoteAddr)

	case "PFCOUNT":
		return h.handlePFCOUNT(state, args, remoteAddr)

	case "PFMERGE":
		return h.handlePFMERGE(state, args, remoteAddr)

	case "PFINFO":
		return h.handlePFINFO(state, args, remoteAddr)

	case "TYPE":
		return h.handleTYPE(state, args, remoteAddr)

	case "DUMP":
		return h.handleDUMP(state, args, remoteAddr)

	case "RESTORE":
		return h.handleRESTORE(state, args, remoteAddr)

	case "RESTORE-ASKING":
		return h.handleRESTORE(state, args, remoteAddr)

	case "OBJECT":
		return h.handleOBJECT(state, args, remoteAddr)

	case "EXPIRE":
		return h.handleEXPIRE(state, args, remoteAddr)

	case "EXPIREAT":
		return h.handleEXPIREAT(state, args, remoteAddr)

	case "PEXPIRE":
		return h.handlePEXPIRE(state, args, remoteAddr)

	case "PEXPIREAT":
		return h.handlePEXPIREAT(state, args, remoteAddr)

	case "TTL":
		return h.handleTTL(state, args, remoteAddr)

	case "PTTL":
		return h.handlePTTL(state, args, remoteAddr)

	case "EXPIRETIME":
		return h.handleEXPIRETIME(state, args, remoteAddr)

	case "PEXPIRETIME":
		return h.handlePEXPIRETIME(state, args, remoteAddr)

	case "PERSIST":
		return h.handlePERSIST(state, args, remoteAddr)

	case "RENAME":
		return h.handleRENAME(state, args, remoteAddr)

	case "RENAMENX":
		return h.handleRENAMENX(state, args, remoteAddr)

	case "COPY":
		return h.handleCOPY(state, args, remoteAddr)

	case "SWAPDB":
		return h.handleSWAPDB(state, args, remoteAddr)

	case "TOUCH":
		return h.handleTOUCH(state, args, remoteAddr)

	case "KEYS":
		return h.handleKEYS(state, args, remoteAddr)

	case "SCAN":
		return h.handleSCAN(state, args, remoteAddr)

	case "RANDOMKEY":
		return h.handleRANDOMKEY(state, args, remoteAddr)
	}
	return nil
}

// dispatchList dispatches a family of client commands.
func (h *Handler) dispatchList(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "LPUSH":
		return h.handleLPUSH(state, args, remoteAddr)

	case "RPUSH":
		return h.handleRPUSH(state, args, remoteAddr)

	case "LPOP":
		return h.handleLPOP(state, args, remoteAddr)

	case "RPOP":
		return h.handleRPOP(state, args, remoteAddr)

	case "LLEN":
		return h.handleLLEN(state, args, remoteAddr)

	case "LINDEX":
		return h.handleLINDEX(state, args, remoteAddr)

	case "LRANGE":
		return h.handleLRANGE(state, args, remoteAddr)

	case "LSET":
		return h.handleLSET(state, args, remoteAddr)

	case "LTRIM":
		return h.handleLTRIM(state, args, remoteAddr)

	case "LINSERT":
		return h.handleLINSERT(state, args, remoteAddr)

	case "LPOS":
		return h.handleLPOS(state, args, remoteAddr)

	case "LCS":
		return h.handleLCS(state, args, remoteAddr)

	case "LREM":
		return h.handleLREM(state, args, remoteAddr)

	case "RPOPLPUSH":
		return h.handleRPOPLPUSH(state, args, remoteAddr)

	case "LMOVE":
		return h.handleLMOVE(state, args, remoteAddr)

	case "BLMOVE":
		return h.handleBLMOVE(state, args, remoteAddr)

	case "LPUSHX":
		return h.handleLPUSHX(state, args, remoteAddr)

	case "RPUSHX":
		return h.handleRPUSHX(state, args, remoteAddr)

	case "BLPOP":
		return h.handleBLPOP(state, args, remoteAddr)

	case "BRPOP":
		return h.handleBRPOP(state, args, remoteAddr)

	case "BRPOPLPUSH":
		return h.handleBRPOPLPUSH(state, args, remoteAddr)

	case "BLMPOP":
		return h.handleBLMPOP(state, args, remoteAddr)
	}
	return nil
}

// dispatchHash dispatches a family of client commands.
func (h *Handler) dispatchHash(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "HSET":
		return h.handleHSET(state, args, remoteAddr)

	case "HGET":
		return h.handleHGET(state, args, remoteAddr)

	case "HDEL":
		return h.handleHDEL(state, args, remoteAddr)

	case "HLEN":
		return h.handleHLEN(state, args, remoteAddr)

	case "HGETALL":
		return h.handleHGETALL(state, args, remoteAddr)

	case "HEXISTS":
		return h.handleHEXISTS(state, args, remoteAddr)

	case "HKEYS":
		return h.handleHKEYS(state, args, remoteAddr)

	case "HVALS":
		return h.handleHVALS(state, args, remoteAddr)

	case "HMSET":
		return h.handleHMSET(state, args, remoteAddr)

	case "HMGET":
		return h.handleHMGET(state, args, remoteAddr)

	case "HSETNX":
		return h.handleHSETNX(state, args, remoteAddr)

	case "HINCRBY":
		return h.handleHINCRBY(state, args, remoteAddr)

	case "HINCRBYFLOAT":
		return h.handleHINCRBYFLOAT(state, args, remoteAddr)

	case "HSTRLEN":
		return h.handleHSTRLEN(state, args, remoteAddr)

	case "HRANDFIELD":
		return h.handleHRANDFIELD(state, args, remoteAddr)
	case "HSCAN":
		return h.handleHSCAN(state, args, remoteAddr)

	case "HEXPIRE":
		return h.handleHEXPIRE(state, args, remoteAddr)
	case "HPEXPIRE":
		return h.handleHPEXPIRE(state, args, remoteAddr)
	case "HEXPIREAT":
		return h.handleHEXPIREAT(state, args, remoteAddr)
	case "HPEXPIREAT":
		return h.handleHPEXPIREAT(state, args, remoteAddr)
	case "HTTL":
		return h.handleHTTL(state, args, remoteAddr)
	case "HPTTL":
		return h.handleHPTTL(state, args, remoteAddr)
	case "HEXPIRETIME":
		return h.handleHEXPIRETIME(state, args, remoteAddr)
	case "HPEXPIRETIME":
		return h.handleHPEXPIRETIME(state, args, remoteAddr)
	case "HPERSIST":
		return h.handleHPERSIST(state, args, remoteAddr)
	case "HGETDEL":
		return h.handleHGETDEL(state, args, remoteAddr)
	case "HSETEX":
		return h.handleHSETEX(state, args, remoteAddr)
	case "HGETEX":
		return h.handleHGETEX(state, args, remoteAddr)
	}
	return nil
}

// dispatchSet dispatches a family of client commands.
func (h *Handler) dispatchSet(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "SADD":
		return h.handleSADD(state, args, remoteAddr)

	case "SREM":
		return h.handleSREM(state, args, remoteAddr)

	case "SCARD":
		return h.handleSCARD(state, args, remoteAddr)

	case "SISMEMBER":
		return h.handleSISMEMBER(state, args, remoteAddr)

	case "SMEMBERS":
		return h.handleSMEMBERS(state, args, remoteAddr)

	case "SPOP":
		return h.handleSPOP(state, args, remoteAddr)

	case "SRANDMEMBER":
		return h.handleSRANDMEMBER(state, args, remoteAddr)

	case "SMOVE":
		return h.handleSMOVE(state, args, remoteAddr)

	case "SINTER":
		return h.handleSINTER(state, args, remoteAddr)

	case "SUNION":
		return h.handleSUNION(state, args, remoteAddr)

	case "SDIFF":
		return h.handleSDIFF(state, args, remoteAddr)

	case "SINTERSTORE":
		return h.handleSINTERSTORE(state, args, remoteAddr)

	case "SMISMEMBER":
		return h.handleSMISMEMBER(state, args, remoteAddr)

	case "SINTERCARD":
		return h.handleSINTERCARD(state, args, remoteAddr)

	case "SUNIONSTORE":
		return h.handleSUNIONSTORE(state, args, remoteAddr)

	case "SDIFFSTORE":
		return h.handleSDIFFSTORE(state, args, remoteAddr)

	case "SSCAN":
		return h.handleSSCAN(state, args, remoteAddr)
	}
	return nil
}

// dispatchZSet dispatches a family of client commands.
func (h *Handler) dispatchZSet(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "ZADD":
		return h.handleZADD(state, args, remoteAddr)

	case "ZREM":
		return h.handleZREM(state, args, remoteAddr)

	case "ZREMRANGEBYRANK":
		return h.handleZREMRANGEBYRANK(state, args, remoteAddr)

	case "ZREMRANGEBYSCORE":
		return h.handleZREMRANGEBYSCORE(state, args, remoteAddr)

	case "ZPOPMAX":
		return h.handleZPOPMAX(state, args, remoteAddr)

	case "ZPOPMIN":
		return h.handleZPOPMIN(state, args, remoteAddr)

	case "BZPOPMAX":
		return h.handleBZPOPMAX(state, args, remoteAddr)

	case "BZPOPMIN":
		return h.handleBZPOPMIN(state, args, remoteAddr)

	case "ZCARD":
		return h.handleZCARD(state, args, remoteAddr)

	case "ZSCORE":
		return h.handleZSCORE(state, args, remoteAddr)

	case "ZRANK":
		return h.handleZRANK(state, args, remoteAddr)

	case "ZREVRANK":
		return h.handleZREVRANK(state, args, remoteAddr)

	case "ZCOUNT":
		return h.handleZCOUNT(state, args, remoteAddr)

	case "ZMSCORE":
		return h.handleZMSCORE(state, args, remoteAddr)

	case "ZRANGE":
		return h.handleZRANGE(state, args, remoteAddr)

	case "ZREVRANGE":
		return h.handleZREVRANGE(state, args, remoteAddr)

	case "ZRANGEBYSCORE":
		return h.handleZRANGEBYSCORE(state, args, remoteAddr)

	case "ZREVRANGEBYSCORE":
		return h.handleZREVRANGEBYSCORE(state, args, remoteAddr)

	case "ZINCRBY":
		return h.handleZINCRBY(state, args, remoteAddr)

	case "ZRANDMEMBER":
		return h.handleZRANDMEMBER(state, args, remoteAddr)

	case "LMPOP":
		return h.handleLMPOP(state, args, remoteAddr)

	case "ZMPOP":
		return h.handleZMPOP(state, args, remoteAddr)

	case "BZMPOP":
		return h.handleBZMPOP(state, args, remoteAddr)

	case "ZUNIONSTORE":
		return h.handleZUNIONSTORE(state, args, remoteAddr)

	case "ZINTERSTORE":
		return h.handleZINTERSTORE(state, args, remoteAddr)

	case "ZDIFFSTORE":
		return h.handleZDIFFSTORE(state, args, remoteAddr)

	case "ZDIFF":
		return h.handleZDIFF(state, args, remoteAddr)

	case "ZINTER":
		return h.handleZINTER(state, args, remoteAddr)

	case "ZINTERCARD":
		return h.handleZINTERCARD(state, args, remoteAddr)

	case "ZUNION":
		return h.handleZUNION(state, args, remoteAddr)

	case "ZLEXCOUNT":
		return h.handleZLEXCOUNT(state, args, remoteAddr)

	case "ZRANGEBYLEX":
		return h.handleZRANGEBYLEX(state, args, remoteAddr)

	case "ZREVRANGEBYLEX":
		return h.handleZREVRANGEBYLEX(state, args, remoteAddr)

	case "ZREMRANGEBYLEX":
		return h.handleZREMRANGEBYLEX(state, args, remoteAddr)

	case "ZSCAN":
		return h.handleZSCAN(state, args, remoteAddr)

	// ==================== ZRANGESTORE ====================
	case "ZRANGESTORE":
		return h.handleZRANGESTORE(state, args, remoteAddr)
	}
	return nil
}

// dispatchPubSub dispatches a family of client commands.
func (h *Handler) dispatchPubSub(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "PUBLISH":
		return h.handlePUBLISH(state, args, remoteAddr)

	case "SPUBLISH":
		return h.handleSPUBLISH(state, args, remoteAddr)

	case "SUBSCRIBE":
		return h.handleSUBSCRIBE(state, args, remoteAddr)

	case "SSUBSCRIBE":
		return h.handleSSUBSCRIBE(state, args, remoteAddr)

	case "PSUBSCRIBE":
		return h.handlePSUBSCRIBE(state, args, remoteAddr)

	case "UNSUBSCRIBE":
		return h.handleUNSUBSCRIBE(state, args, remoteAddr)

	case "SUNSUBSCRIBE":
		return h.handleSUNSUBSCRIBE(state, args, remoteAddr)

	case "PUNSUBSCRIBE":
		return h.handlePUNSUBSCRIBE(state, args, remoteAddr)

	case "PUBSUB":
		return h.handlePUBSUB(state, args, remoteAddr)
	}
	return nil
}

// dispatchTransaction dispatches a family of client commands.
func (h *Handler) dispatchTransaction(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "MULTI":
		return h.handleMULTI(state, args, remoteAddr)

	case "EXEC":
		return h.handleEXEC(state, args, remoteAddr)

	case "DISCARD":
		return h.handleDISCARD(state, args, remoteAddr)

	case "WATCH":
		return h.handleWATCH(state, args, remoteAddr)

	case "UNWATCH":
		return h.handleUNWATCH(state, args, remoteAddr)
	}
	return nil
}

// dispatchGeo dispatches a family of client commands.
func (h *Handler) dispatchGeo(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "GEOADD":
		return h.handleGEOADD(state, args, remoteAddr)

	case "GEOPOS":
		return h.handleGEOPOS(state, args, remoteAddr)

	case "GEOHASH":
		return h.handleGEOHASH(state, args, remoteAddr)

	case "GEODIST":
		return h.handleGEODIST(state, args, remoteAddr)

	case "GEORADIUS":
		return h.handleGEORADIUS(state, args, remoteAddr)

	case "GEORADIUS_RO":
		return h.handleGEORADIUS_RO(state, args, remoteAddr)

	case "GEORADIUSBYMEMBER":
		return h.handleGEORADIUSBYMEMBER(state, args, remoteAddr)

	case "GEORADIUSBYMEMBER_RO":
		return h.handleGEORADIUSBYMEMBER_RO(state, args, remoteAddr)

	case "GEOSEARCH":
		return h.handleGEOSEARCH(state, args, remoteAddr)

	case "GEOSEARCHSTORE":
		return h.handleGEOSEARCHSTORE(state, args, remoteAddr)

	}
	return nil
}

// dispatchStream dispatches a family of client commands.
func (h *Handler) dispatchStream(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	// ==================== Stream commands ====================
	case "XADD":
		return h.handleXADD(state, args, remoteAddr)

	case "XLEN":
		return h.handleXLEN(state, args, remoteAddr)

	case "XREAD":
		return h.handleXREAD(state, args, remoteAddr)

	case "XRANGE":
		return h.handleXRANGE(state, args, remoteAddr)

	case "XREVRANGE":
		return h.handleXREVRANGE(state, args, remoteAddr)

	case "XDEL":
		return h.handleXDEL(state, args, remoteAddr)

	case "XACK":
		return h.handleXACK(state, args, remoteAddr)

	case "XACKDEL":
		return h.handleXACKDEL(state, args, remoteAddr)

	case "XDELEX":
		return h.handleXDELEX(state, args, remoteAddr)

	case "XNACK":
		return h.handleXNACK(state, args, remoteAddr)

	case "XSETID":
		return h.handleXSETID(state, args, remoteAddr)

	case "XCFGSET":
		return h.handleXCFGSET(state, args, remoteAddr)

	case "XGROUP":
		return h.handleXGROUP(state, args, remoteAddr)

	case "XREADGROUP":
		return h.handleXREADGROUP(state, args, remoteAddr)

	case "XCLAIM":
		return h.handleXCLAIM(state, args, remoteAddr)

	case "XAUTOCLAIM":
		return h.handleXAUTOCLAIM(state, args, remoteAddr)

	case "XPENDING":
		return h.handleXPENDING(state, args, remoteAddr)

	case "XINFO":
		return h.handleXINFO(state, args, remoteAddr)

	case "XTRIM":
		return h.handleXTRIM(state, args, remoteAddr)

	}
	return nil
}

// dispatchSort dispatches a family of client commands.
func (h *Handler) dispatchSort(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	// ==================== SORT ====================
	case "SORT":
		return h.handleSORT(state, args, remoteAddr)

	case "SORT_RO":
		return h.handleSORT_RO(state, args, remoteAddr)
	}
	return nil
}

// dispatchJSON dispatches a family of client commands.
func (h *Handler) dispatchJSON(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "JSON.SET":
		return h.handleJSON_SET(state, args, remoteAddr)

	case "JSON.GET":
		return h.handleJSON_GET(state, args, remoteAddr)

	case "JSON.DEL":
		return h.handleJSON_DEL(state, args, remoteAddr)

	case "JSON.TYPE":
		return h.handleJSON_TYPE(state, args, remoteAddr)

	case "JSON.MGET":
		return h.handleJSON_MGET(state, args, remoteAddr)

	case "JSON.ARRAPPEND":
		return h.handleJSON_ARRAPPEND(state, args, remoteAddr)

	case "JSON.ARRLEN":
		return h.handleJSON_ARRLEN(state, args, remoteAddr)

	case "JSON.OBJKEYS":
		return h.handleJSON_OBJKEYS(state, args, remoteAddr)

	case "JSON.NUMINCRBY":
		return h.handleJSON_NUMINCRBY(state, args, remoteAddr)

	case "JSON.NUMMULTBY":
		return h.handleJSON_NUMMULTBY(state, args, remoteAddr)

	case "JSON.CLEAR":
		return h.handleJSON_CLEAR(state, args, remoteAddr)

	case "JSON.DEBUG":
		return h.handleJSON_DEBUG(state, args, remoteAddr)
	}
	return nil
}

// dispatchVector dispatches the Vector Set command family (V*).
func (h *Handler) dispatchVector(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "VADD":
		return h.handleVADD(state, args, remoteAddr)
	case "VREM":
		return h.handleVREM(state, args, remoteAddr)
	case "VSIM":
		return h.handleVSIM(state, args, remoteAddr)
	case "VDIM":
		return h.handleVDIM(state, args, remoteAddr)
	case "VCARD":
		return h.handleVCARD(state, args, remoteAddr)
	case "VEMB":
		return h.handleVEMB(state, args, remoteAddr)
	case "VLINKS":
		return h.handleVLINKS(state, args, remoteAddr)
	case "VINFO":
		return h.handleVINFO(state, args, remoteAddr)
	case "VSETATTR":
		return h.handleVSETATTR(state, args, remoteAddr)
	case "VGETATTR":
		return h.handleVGETATTR(state, args, remoteAddr)
	case "VRANDMEMBER":
		return h.handleVRANDMEMBER(state, args, remoteAddr)
	case "VISMEMBER":
		return h.handleVISMEMBER(state, args, remoteAddr)
	}
	return nil
}

// dispatchTS dispatches a family of client commands.
func (h *Handler) dispatchTS(state *connState, cmd string, args [][]byte, remoteAddr string) proto.RESP {
	switch cmd {
	case "TS.CREATE":
		return h.handleTS_CREATE(state, args, remoteAddr)

	case "TS.ADD":
		return h.handleTS_ADD(state, args, remoteAddr)

	case "TS.GET":
		return h.handleTS_GET(state, args, remoteAddr)

	case "TS.RANGE":
		return h.handleTS_RANGE(state, args, remoteAddr)

	case "TS.DEL":
		return h.handleTS_DEL(state, args, remoteAddr)

	case "TS.INFO":
		return h.handleTS_INFO(state, args, remoteAddr)

	case "TS.LEN":
		return h.handleTS_LEN(state, args, remoteAddr)

	case "TS.MGET":
		return h.handleTS_MGET(state, args, remoteAddr)

	case "TS.REVRANGE":
		return h.handleTS_REVRANGE(state, args, remoteAddr)

	case "TS.MRANGE":
		return h.handleTS_MRANGE(state, args, remoteAddr)

	case "TS.MREVRANGE":
		return h.handleTS_MREVRANGE(state, args, remoteAddr)

	case "TS.QUERYINDEX":
		return h.handleTS_QUERYINDEX(state, args, remoteAddr)

	case "TS.MADD":
		return h.handleTS_MADD(state, args, remoteAddr)

	case "TS.INCRBY":
		return h.handleTS_INCRBY(state, args, remoteAddr)

	case "TS.CREATERULE":
		return h.handleTS_CREATERULE(state, args, remoteAddr)

	case "TS.DELETERULE":
		return h.handleTS_DELETERULE(state, args, remoteAddr)

	}
	return nil
}

func (h *Handler) trackCommandExecution(
	cmd string,
	start time.Time,
	state *connState,
	args [][]byte,
	remoteAddr string,
) func() {
	return func() {
		h.recordOps()
		h.incrementCmdCounter(cmd)
		if cmd == "SLOWLOG" {
			return
		}
		h.maybeSlowlog(maybeSlowlogOptions{
			Start:      start,
			State:      state,
			Cmd:        cmd,
			Args:       args,
			RemoteAddr: remoteAddr,
		})
	}
}

func (h *Handler) prepareCommandExecution(
	state *connState,
	cmd string,
	args [][]byte,
	admission memoryAdmission,
) (proto.RESP, func(), bool) {
	if !h.pauseExempt(cmd) {
		h.waitPauseWindow(state)
	}
	// Redis processCommand 早期阶段：先校验命令存在性与 arity（含容器子命令 leaf），
	// 再认证与 ACL 鉴权。
	if errResp := validateCommandSyntax(cmd, args); errResp != nil {
		return h.rejectCommandForTransaction(state, cmd, errResp), func() {}, true
	}
	if resp := h.checkAuthentication(state, cmd); resp != nil {
		return h.rejectCommandForTransaction(state, cmd, resp), func() {}, true
	}
	authzResp := h.authorizeCommand(state, cmd, args)
	if authzResp != nil {
		return h.rejectCommandForTransaction(state, cmd, authzResp), func() {}, true
	}
	// C2.1/C2 P2 maxmemory：超限时拒绝会增长内存的写命令（对齐 Redis denyoom，
	// 事务内入队期报错并置 dirty；OOM 文案见 oomCommandError）。
	// 淘汰策略的准入已在锁外预决定；noeviction 仍在此按实时内存判定。
	if admission.decided {
		if admission.reject {
			return h.rejectCommandForTransaction(state, cmd, proto.NewError(oomCommandError)), func() {}, true
		}
	} else if oomResp := h.checkOOMCommand(cmd); oomResp != nil {
		return h.rejectCommandForTransaction(state, cmd, oomResp), func() {}, true
	}
	principal := h.currentUsername(state)
	version := h.ensureACL().Generation()
	state.mu.Lock()
	if state.inTransaction && !state.inExec {
		switch cmd {
		case "MULTI", "EXEC", "DISCARD", "WATCH", "RESET", "QUIT":
			// Redis 事务控制/连接命令不排队（WATCH 在 MULTI 内报错误，见 handleWATCH；
			// MULTI 嵌套报错）。PING/SELECT/SUBSCRIBE/UNWATCH 等均正常入队。
		default:
			// 语法校验已在预执行阶段完成；这里只入队。
			state.commands = append(state.commands, TransactionCommand{
				Command:    cmd,
				Args:       args,
				ACLUser:    principal,
				ACLVersion: version,
			})
			state.multiMemBytes.Add(commandMemoryBytes(cmd, args))
			state.mu.Unlock()
			return proto.NewSimpleString("QUEUED"), func() {}, true
		}
	}
	state.currentCmd = cmd
	state.mu.Unlock()
	return nil, func() {
		state.mu.Lock()
		state.currentCmd = ""
		state.mu.Unlock()
	}, false
}

func (h *Handler) handleUnknownCommand(state *connState, cmd string, args [][]byte) proto.RESP {
	state.mu.Lock()
	inTx := state.inTransaction && !state.inExec
	if inTx {
		state.commands = append(state.commands, TransactionCommand{
			Command: cmd,
			Args:    args,
		})
		state.multiMemBytes.Add(commandMemoryBytes(cmd, args))
	}
	state.mu.Unlock()
	if inTx {
		return proto.NewSimpleString("QUEUED")
	}
	// Redis 未知命令错误带参数预览（最多 4 个，每个加引号），与入队校验一致。
	var b strings.Builder
	fmt.Fprintf(&b, "ERR unknown command '%s', with args beginning with: ", cmd)
	n := min(len(args), 4)
	for i := range n {
		fmt.Fprintf(&b, "'%s' ", string(args[i]))
	}
	return proto.NewError(b.String())
}

func (h *Handler) dispatchCommandGroupA(
	state *connState,
	cmd string,
	args [][]byte,
	remoteAddr string) (proto.RESP,
	bool,
) {
	switch cmd {
	case "PING",
		"COMMAND",
		"QUIT",
		"ROLE",
		"ECHO",
		"ACL",
		"CLIENT",
		"HELLO",
		"AUTH",
		"RESET",
		"SELECT",
		"ASKING",
		"READONLY",
		"READWRITE":
		return h.dispatchConnection(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "LOLWUT", "LATENCY", "MODULE", "DEBUG", "MONITOR", "SLOWLOG", "MEMORY", "INFO":
		return h.dispatchDiagnostics(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "SAVE",
		"BGSAVE",
		"BGREWRITEAOF",
		"WAITAOF",
		"LASTSAVE",
		"DBSIZE",
		"TIME",
		"FLUSHDB",
		"FLUSHALL",
		"MOVE",
		"WAIT",
		"SHUTDOWN",
		"MIGRATE",
		"CONFIG",
		"CLUSTER":
		return h.dispatchAdmin(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "REPLICAOF", "SLAVEOF", "FAILOVER", "PSYNC", "SYNC", "REPLCONF":
		return h.dispatchReplication(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "SET",
		"GET",
		"GETDEL",
		"GETEX",
		"SETEX",
		"PSETEX",
		"SETNX",
		"GETSET",
		"MGET",
		"MSET",
		"MSETNX",
		"INCR",
		"INCRBY",
		"DECR",
		"DECRBY",
		"INCRBYFLOAT",
		"APPEND",
		"STRLEN",
		"GETRANGE",
		"SUBSTR",
		"SETRANGE":
		return h.dispatchString(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "SETBIT", "GETBIT", "BITCOUNT", "BITOP", "BITFIELD", "BITFIELD_RO", "BITPOS", "BITLEN":
		return h.dispatchBit(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	}
	return nil, false
}

func (h *Handler) dispatchCommandGroupB(
	state *connState,
	cmd string,
	args [][]byte,
	remoteAddr string) (proto.RESP,
	bool,
) {
	switch cmd {
	case "UNLINK",
		"DEL",
		"EXISTS",
		"PFADD",
		"PFCOUNT",
		"PFMERGE",
		"PFINFO",
		"TYPE",
		"DUMP",
		"RESTORE",
		"RESTORE-ASKING",
		"OBJECT",
		"EXPIRE",
		"EXPIREAT",
		"PEXPIRE",
		"PEXPIREAT",
		"TTL",
		"PTTL",
		"EXPIRETIME",
		"PEXPIRETIME",
		"PERSIST",
		"RENAME",
		"RENAMENX",
		"COPY",
		"SWAPDB",
		"TOUCH",
		"KEYS",
		"SCAN",
		"RANDOMKEY":
		return h.dispatchKey(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "LPUSH",
		"RPUSH",
		"LPOP",
		"RPOP",
		"LLEN",
		"LINDEX",
		"LRANGE",
		"LSET",
		"LTRIM",
		"LINSERT",
		"LPOS",
		"LCS",
		"LREM",
		"RPOPLPUSH",
		"LMOVE",
		"BLMOVE",
		"LPUSHX",
		"RPUSHX",
		"BLPOP",
		"BRPOP",
		"BRPOPLPUSH",
		"BLMPOP":
		return h.dispatchList(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "HSET",
		"HGET",
		"HDEL",
		"HLEN",
		"HGETALL",
		"HEXISTS",
		"HKEYS",
		"HVALS",
		"HMSET",
		"HMGET",
		"HSETNX",
		"HINCRBY",
		"HINCRBYFLOAT",
		"HSTRLEN",
		"HRANDFIELD",
		"HSCAN",
		"HEXPIRE",
		"HPEXPIRE",
		"HEXPIREAT",
		"HPEXPIREAT",
		"HTTL",
		"HPTTL",
		"HEXPIRETIME",
		"HPEXPIRETIME",
		"HPERSIST",
		"HGETDEL",
		"HSETEX",
		"HGETEX":
		return h.dispatchHash(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "SADD",
		"SREM",
		"SCARD",
		"SISMEMBER",
		"SMEMBERS",
		"SPOP",
		"SRANDMEMBER",
		"SMOVE",
		"SINTER",
		"SUNION",
		"SDIFF",
		"SINTERSTORE",
		"SMISMEMBER",
		"SINTERCARD",
		"SUNIONSTORE",
		"SDIFFSTORE",
		"SSCAN":
		return h.dispatchSet(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	}
	return nil, false
}

func (h *Handler) dispatchCommandGroupD(
	state *connState,
	cmd string,
	args [][]byte,
	remoteAddr string) (proto.RESP,
	bool,
) {
	switch cmd {
	case "ZADD",
		"ZREM",
		"ZREMRANGEBYRANK",
		"ZREMRANGEBYSCORE",
		"ZPOPMAX",
		"ZPOPMIN",
		"BZPOPMAX",
		"BZPOPMIN",
		"ZCARD",
		"ZSCORE",
		"ZRANK",
		"ZREVRANK",
		"ZCOUNT",
		"ZMSCORE",
		"ZRANGE",
		"ZREVRANGE",
		"ZRANGEBYSCORE",
		"ZREVRANGEBYSCORE",
		"ZINCRBY",
		"ZRANDMEMBER",
		"LMPOP",
		"ZMPOP",
		"BZMPOP",
		"ZUNIONSTORE",
		"ZINTERSTORE",
		"ZDIFFSTORE",
		"ZDIFF",
		"ZINTER",
		"ZINTERCARD",
		"ZUNION",
		"ZLEXCOUNT",
		"ZRANGEBYLEX",
		"ZREVRANGEBYLEX",
		"ZREMRANGEBYLEX",
		"ZSCAN",
		"ZRANGESTORE":
		return h.dispatchZSet(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "PUBLISH",
		"SPUBLISH",
		"SUBSCRIBE",
		"SSUBSCRIBE",
		"PSUBSCRIBE",
		"UNSUBSCRIBE",
		"SUNSUBSCRIBE",
		"PUNSUBSCRIBE",
		"PUBSUB":
		return h.dispatchPubSub(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	}
	return nil, false
}

func (h *Handler) dispatchCommandGroupC(
	state *connState,
	cmd string,
	args [][]byte,
	remoteAddr string) (proto.RESP,
	bool,
) {
	switch cmd {
	case "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH":
		return h.dispatchTransaction(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "GEOADD",
		"GEOPOS",
		"GEOHASH",
		"GEODIST",
		"GEORADIUS",
		"GEORADIUS_RO",
		"GEORADIUSBYMEMBER",
		"GEORADIUSBYMEMBER_RO",
		"GEOSEARCH",
		"GEOSEARCHSTORE":
		return h.dispatchGeo(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "XADD",
		"XLEN",
		"XREAD",
		"XRANGE",
		"XREVRANGE",
		"XDEL",
		"XACK",
		"XACKDEL",
		"XDELEX",
		"XNACK",
		"XSETID",
		"XCFGSET",
		"XGROUP",
		"XREADGROUP",
		"XCLAIM",
		"XAUTOCLAIM",
		"XPENDING",
		"XINFO",
		"XTRIM":
		return h.dispatchStream(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "SORT", "SORT_RO":
		return h.dispatchSort(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "JSON.SET",
		"JSON.GET",
		"JSON.DEL",
		"JSON.TYPE",
		"JSON.MGET",
		"JSON.ARRAPPEND",
		"JSON.ARRLEN",
		"JSON.OBJKEYS",
		"JSON.NUMINCRBY",
		"JSON.NUMMULTBY",
		"JSON.CLEAR",
		"JSON.DEBUG":
		return h.dispatchJSON(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "TS.CREATE",
		"TS.ADD",
		"TS.GET",
		"TS.RANGE",
		"TS.DEL",
		"TS.INFO",
		"TS.LEN",
		"TS.MGET",
		"TS.REVRANGE",
		"TS.MRANGE",
		"TS.MREVRANGE",
		"TS.QUERYINDEX",
		"TS.MADD",
		"TS.INCRBY",
		"TS.CREATERULE",
		"TS.DELETERULE":
		return h.dispatchTS(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "VADD",
		"VREM",
		"VSIM",
		"VDIM",
		"VCARD",
		"VEMB",
		"VLINKS",
		"VINFO",
		"VSETATTR",
		"VGETATTR",
		"VRANDMEMBER",
		"VISMEMBER":
		return h.dispatchVector(
			state,
			cmd,
			args,
			remoteAddr,
		), true
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "SCRIPT":
		return h.dispatchLua(state, cmd, args, remoteAddr)
	case "FUNCTION", "FCALL", "FCALL_RO":
		return h.dispatchFunction(state, cmd, args, remoteAddr)
	}
	return nil, false
}
