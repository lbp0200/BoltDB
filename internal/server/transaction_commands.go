package server

import (
	"fmt"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
)

// unknownCommandError 构造 Redis 风格未知命令错误（带参数预览，最多 4 个）。
func unknownCommandError(cmd string, args [][]byte) proto.RESP {
	var b strings.Builder
	fmt.Fprintf(&b, "ERR unknown command '%s', with args beginning with: ", cmd)
	n := min(len(args), 4)
	for i := range n {
		fmt.Fprintf(&b, "'%s' ", string(args[i]))
	}
	return proto.NewError(b.String())
}

// checkCommandArity 校验 arity：正数 = 精确参数数（含命令名），负数 = 至少 -arity。
func checkCommandArity(name string, arity, argc int) proto.RESP {
	if arity > 0 {
		if argc != arity {
			return proto.NewError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", name))
		}
		return nil
	}
	if arity < 0 && argc < -arity {
		return proto.NewError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", name))
	}
	return nil
}

// validateQueueCommand 在 MULTI 入队阶段做 Redis 队列期校验：
//   - 未知命令 → "ERR unknown command 'FOOCMD', with args beginning with: 'a' 'b' "
//   - arity 不符 → "ERR wrong number of arguments for '<cmd>' command"（小写）
//
// 返回非 nil 表示入队失败：调用方置 state.txError 且不入队，EXEC 据此回
// EXECABORT（Redis 语义：入队错误 → 整个事务丢弃，一条不执行）。
// 通过则返回 nil，命令正常入队。
func validateQueueCommand(cmd string, args [][]byte) proto.RESP {
	info, known := commandMap[cmd]
	if !known {
		return unknownCommandError(cmd, args)
	}
	return checkCommandArity(strings.ToLower(cmd), info.arity, len(args)+1)
}

// validateCommandSyntax 对齐 Redis processCommand 早期阶段：在认证与 ACL 之前
// 校验命令存在性与 arity（含容器子命令 leaf，例如 acl|setuser）。
// 未知子命令留给原有鉴权/handler 路径报告（保持各自子命令错误文案）。
func validateCommandSyntax(cmd string, args [][]byte) proto.RESP {
	info, known := commandMap[cmd]
	if !known {
		return unknownCommandError(cmd, args)
	}
	lowerCmd := strings.ToLower(cmd)
	if len(args) > 0 && getACLCatalog().containers[lowerCmd] {
		leaf := lowerCmd + "|" + strings.ToLower(string(args[0]))
		if arity, ok := aclLeafArity[leaf]; ok {
			return checkCommandArity(leaf, arity, len(args)+1)
		}
		// 未知子命令：交给原有鉴权/handler 路径。
		return nil
	}
	return checkCommandArity(lowerCmd, info.arity, len(args)+1)
}

// rejectCommandForTransaction 对齐 Redis rejectCommand/execCommandAbort：
// 事务期内任何预执行拒绝（语法/认证/ACL）都置 dirty exec；若被拒绝的命令是
// EXEC，则丢弃事务并返回 "EXECABORT Transaction discarded because of: <原错误>"。
// inExec 为真时（EXEC 逐条执行阶段）不置 dirty，让拒绝作为数组元素返回。
func (h *Handler) rejectCommandForTransaction(state *connState, cmd string, resp proto.RESP) proto.RESP {
	state.mu.Lock()
	inTx := state.inTransaction && !state.inExec
	if inTx {
		state.txError = true
	}
	state.mu.Unlock()
	if cmd != "EXEC" {
		return resp
	}
	h.resetTransaction(state)
	if errResp, ok := resp.(*proto.Error); ok {
		// Redis rejectCommand 传入的错误以 '-' 开头，execCommandAbort 剥离该前缀；
		// 我侧 NOPERM 等消息无前缀， arity/未知命令保留 'ERR ' 前缀，需要规范化掉。
		text := strings.TrimPrefix(string(*errResp), "ERR ")
		return proto.NewError("EXECABORT Transaction discarded because of: " + text)
	}
	return resp
}

// clearConnWatch 清空连接的 WATCH 集合并从全局 watchMonitors 反注册。
// Redis 语义：EXEC（成功或 abort）与 DISCARD 之后，连接的 WATCH 集合被重置。
func (h *Handler) clearConnWatch(state *connState) {
	if state.watchedKeys == nil {
		state.dirtyKeys = nil
		return
	}
	h.watchMu.Lock()
	for key := range state.watchedKeys {
		if set, ok := h.watchMonitors[key]; ok {
			delete(set, state)
			if len(set) == 0 {
				delete(h.watchMonitors, key)
			}
		}
	}
	h.watchMu.Unlock()
	state.watchedKeys = nil
	state.dirtyKeys = nil
}

// handleMULTI 实现 MULTI 命令
func (h *Handler) handleMULTI(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return proto.NewError("ERR wrong number of arguments for 'multi' command")
	}
	if state.inTransaction {
		return proto.NewError("ERR MULTI calls can not be nested")
	}
	state.inTransaction = true
	state.txError = false
	state.commands = make([]TransactionCommand, 0)
	state.multiMemBytes.Store(0)
	return proto.NewSimpleString("OK")
}

// handleEXEC 实现 EXEC 命令
// execWatchDirty aborts EXEC when any WATCHed key was modified.
func (h *Handler) execWatchDirty(state *connState) (proto.RESP, bool) {
	if len(state.watchedKeys) == 0 {
		return nil, false
	}
	h.watchMu.Lock()
	defer h.watchMu.Unlock()
	for watchKey := range state.watchedKeys {
		if _, dirty := state.dirtyKeys[watchKey]; dirty {
			// RESP3: nil array must use the Null type ('_'); redis-py 8's
			// RESP3 parser turns '*-1' into an empty list, which makes
			// pipeline.execute report "Wrong number of response items"
			// instead of raising WatchError.
			if state.respVersion == 3 {
				return &proto.Null{}, true
			}
			return proto.NilArray{}, true
		}
	}
	return nil, false
}

func (h *Handler) handleEXEC(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if !state.inTransaction {
		return proto.NewError("ERR EXEC without MULTI")
	}
	// EXEC 带多余参数：Redis 视为队列期 arity 错误，丢弃整个事务。
	if len(args) != 0 {
		h.resetTransaction(state)
		return proto.NewError("EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command")
	}
	// 入队阶段已发生 arity/未知命令错误 → EXECABORT（事务整体丢弃）。
	if state.txError {
		h.resetTransaction(state)
		return proto.NewError("EXECABORT Transaction discarded because of previous errors.")
	}
	// WATCH 脏 → abort（回 nil array），并清 WATCH。
	if resp, aborted := h.execWatchDirty(state); aborted {
		h.resetTransaction(state)
		return resp
	}
	// C2.1 对齐 Redis 8.2.1 实测：入队时未超限、EXEC 时内存已超限 → 整事务
	// EXECABORT（含任意 OOM 非豁免写命令即中止），不执行任何命令。
	// 淘汰策略下 EXEC 准入已在取 SnapshotMuRLock 前完成（同步淘汰后仍超限则
	// 已拒绝），持锁后不能再按实时 MemStats 复判。
	if evictionPolicy(h.evictionPolicy.Load()) == policyNoEviction {
		for _, tc := range state.commands {
			if h.isOOMCommand(tc.Command) {
				h.resetTransaction(state)
				return proto.NewError("EXECABORT Transaction discarded because of: " + oomCommandError)
			}
		}
	}

	// 逐条经正常分发路径执行（T-01）：复用 dispatchCommand*Group 全量分发，
	// 使事务内支持所有命令（XADD/ZRANGE/GETDEL/SORT/COPY/FLUSHDB/... 等）。
	// inExec 置位使 prepareCommandExecution 不再入队、blocking 命令非阻塞。
	state.inExec = true
	results := make([]proto.RESP, len(state.commands))
	// C1：收集事务内写 key，EXEC 结束合并为一条失效（Redis 实测）。
	var txWriteKeys []string
	for i, tc := range state.commands {
		if denied := h.transactionACLChangedDenial(state, tc); denied != nil {
			results[i] = denied
			continue
		}
		results[i] = h.executeCommandWithAdmission(
			state,
			tc.Command,
			tc.Args,
			remoteAddr,
			h.nestedCommandAdmission(),
		)
		if !isErrorResponse(results[i]) && isWriteCommand(tc.Command) {
			txWriteKeys = append(txWriteKeys, writeKeysForTracking(tc.Command, tc.Args)...)
		}
	}
	state.inExec = false
	if len(txWriteKeys) > 0 {
		h.trackingInvalidateWrite(state, txWriteKeys)
	}

	// 复制传播：逐命令经 propagateCommandResult（与单命令 processRequest 路径
	// 完全一致的规范化与条件写过滤），保证主从一致。store 层 REPLLOG_ 帧已由
	// 各命令的 commitTS 写入，此处仅负责 backlog 域传播。
	for i, tc := range state.commands {
		fullArgs := make([][]byte, 0, len(tc.Args)+1)
		fullArgs = append(fullArgs, []byte(tc.Command))
		fullArgs = append(fullArgs, tc.Args...)
		h.propagateCommandResult(tc.Command, fullArgs, results[i])
	}

	h.resetTransaction(state)
	return &proto.NestedArray{Elems: results}
}

func (h *Handler) transactionACLChangedDenial(state *connState, tc TransactionCommand) proto.RESP {
	reg := h.ensureACL()
	if reg.Generation() == tc.ACLVersion {
		return nil
	}
	catalog := getACLCatalog()
	leaf, recognized, unknownSub := catalog.resolveACLLeaf(tc.Command, tc.Args)
	if !recognized || unknownSub {
		return nil
	}
	user := h.currentUser(state)
	if user == nil {
		return proto.NewError(noAuthMessage)
	}
	if reg.IsUnrestricted(user) {
		return nil
	}
	decision := reg.Evaluate(user, buildACLRequest(leaf, tc.Args))
	if decision.Allowed {
		return nil
	}
	h.logACLEvent(state, decision.Reason, decision.Object, user.Name)
	reason := "no permission to execute the command or subcommand"
	switch decision.Reason {
	case "key":
		reason = "no permission to touch the specified keys"
	case "channel":
		reason = "no permission to access one of the channels"
	}
	return proto.NewError("NOPERM ACLs rules changed between the moment the transaction was accumulated " +
		"and the EXEC call. This command is no longer allowed for the following reason: " + reason)
}

// resetTransaction 退出事务态并清理队列、错误标志与 WATCH 集合。
func (h *Handler) resetTransaction(state *connState) {
	state.inTransaction = false
	state.inExec = false
	state.txError = false
	state.commands = nil
	state.multiMemBytes.Store(0)
	h.clearConnWatch(state)
}

// handleDISCARD 实现 DISCARD 命令
func (h *Handler) handleDISCARD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return proto.NewError("ERR wrong number of arguments for 'discard' command")
	}
	if !state.inTransaction {
		return proto.NewError("ERR DISCARD without MULTI")
	}
	h.resetTransaction(state)
	return proto.NewSimpleString("OK")
}

// handleWATCH 实现 WATCH 命令
func (h *Handler) handleWATCH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'watch' command")
	}
	if state.inTransaction {
		return proto.NewError("ERR WATCH inside MULTI is not allowed")
	}
	if state.watchedKeys == nil {
		state.watchedKeys = make(map[string]struct{})
		state.dirtyKeys = make(map[string]struct{})
	}
	h.watchMu.Lock()
	if h.watchMonitors == nil {
		h.watchMonitors = make(map[string]map[*connState]struct{})
	}
	for _, arg := range args {
		key := string(arg)
		state.watchedKeys[key] = struct{}{}
		if h.watchMonitors[key] == nil {
			h.watchMonitors[key] = make(map[*connState]struct{})
		}
		h.watchMonitors[key][state] = struct{}{}
	}
	h.watchMu.Unlock()
	return proto.NewSimpleString("OK")
}

// handleUNWATCH 实现 UNWATCH 命令
func (h *Handler) handleUNWATCH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return proto.NewError("ERR wrong number of arguments for 'unwatch' command")
	}
	h.clearConnWatch(state)
	if state.watchedKeys == nil {
		state.watchedKeys = make(map[string]struct{})
		state.dirtyKeys = make(map[string]struct{})
	}
	return proto.NewSimpleString("OK")
}
