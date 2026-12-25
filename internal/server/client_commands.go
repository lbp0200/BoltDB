package server

import (
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// handleCLIENT 实现 CLIENT 命令
func (h *Handler) handleCLIENT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return arityError("client")
	}
	subcommand := strings.ToUpper(string(args[0]))
	switch subcommand {
	case "LIST":
		return h.clientListRESP(state)
	case "GETNAME":
		if len(args) != 1 {
			return arityError("client|getname")
		}
		if state.clientInfo != nil && state.clientInfo.Name != "" {
			return proto.NewBulkString([]byte(state.clientInfo.Name))
		}
		if state.respVersion == 3 {
			return &proto.Null{}
		}
		nilResp := proto.NewBulkString(nil)
		return nilResp
	case "SETNAME":
		if len(args) != 2 {
			return arityError("client|setname")
		}
		name := string(args[1])
		// Redis 8.2：名字不能包含空格、换行或特殊控制字符（不再有 128 长度上限）。
		for _, r := range name {
			if r <= ' ' || r == 0x7f {
				return proto.NewError("ERR Client names cannot contain spaces, newlines or special characters.")
			}
		}
		if state.clientInfo == nil {
			state.clientInfo = &ClientInfo{}
		}
		state.clientInfo.Name = name
		return proto.OK
	case "ID":
		if len(args) != 1 {
			return arityError("client|id")
		}
		if state.clientInfo != nil && state.clientInfo.ID > 0 {
			return proto.NewInteger(state.clientInfo.ID)
		}
		return proto.NewInteger(1)
	case "KILL":
		return h.handleClientKill(
			subcommand,
			state,
			args,
			remoteAddr,
		)
	case "PAUSE":
		// CLIENT PAUSE <milliseconds> [WRITE|ALL]
		// 暂停所有客户端（除豁免命令外）的处理，用于故障转移窗口。
		// Redis 语义：暂停期间命令被阻塞直到超时或 CLIENT UNPAUSE。
		if len(args) != 2 && len(args) != 3 {
			return arityError("client|pause")
		}
		if len(args) == 3 {
			mode := strings.ToUpper(string(args[2]))
			if mode != "WRITE" && mode != "ALL" {
				return proto.NewError("ERR syntax error")
			}
		}
		ms, err := strconv.Atoi(string(args[1]))
		if err != nil {
			return proto.NewError("ERR timeout is not an integer or out of range")
		}
		if ms < 0 {
			return proto.NewError("ERR timeout is negative")
		}
		h.pauseUntil.Store(time.Now().Add(time.Duration(ms) * time.Millisecond).UnixMilli())
		return proto.OK
	case "UNPAUSE":
		if len(args) != 1 {
			return arityError("client|unpause")
		}
		h.pauseUntil.Store(0)
		return proto.OK
	case "INFO":
		return h.handleClientInfo(
			subcommand,
			state,
			args,
			remoteAddr,
		)
	case "NO-EVICT":
		if len(args) != 2 {
			return arityError("client|no-evict")
		}
		mode := strings.ToUpper(string(args[1]))
		if mode != "ON" && mode != "OFF" {
			return proto.NewError("ERR syntax error")
		}
		// 对齐 Redis 8.2.1：NO-EVICT 仅豁免 maxmemory-clients 的客户端驱逐
		// （尚未实现），不豁免输出缓冲超限断连；当前只记录标志（CLIENT LIST flags=e）。
		state.noEvict.Store(mode == "ON")
		return proto.OK
	case "TRACKING", "SETINFO", "NO-TOUCH", "CACHING", "GETREDIR", "TRACKINGINFO", "HELP", "REPLY", "UNBLOCK":
		return h.handleClientTracking(
			subcommand,
			state,
			args,
			remoteAddr,
		)
	default:
		return unknownSubcommand(string(args[0]), "CLIENT")
	}

	// String命令
}

// SkipReplySignal 表示该响应自身不写入，并跳过下一条响应
// （CLIENT REPLY SKIP 语义：SKIP 自身回复，下一条命令不回复）。
type SkipReplySignal struct{}

func (s *SkipReplySignal) String() string { return "" }

// handleCLIENT_HELP 实现 CLIENT HELP。
func (h *Handler) handleCLIENT_HELP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return &proto.Array{Args: [][]byte{
		[]byte("CLIENT <subcommand> [<arg> ...]"),
		[]byte("Subcommands:"),
		[]byte("CACHING (YES|NO)"),
		[]byte("GETNAME"),
		[]byte("GETREDIR"),
		[]byte("HELP"),
		[]byte("ID"),
		[]byte("INFO"),
		[]byte("KILL <ip:port>"),
		[]byte("LIST [TYPE <type>]"),
		[]byte("NO-EVICT (ON|OFF)"),
		[]byte("NO-TOUCH (ON|OFF)"),
		[]byte("PAUSE <timeout> [WRITE|ALL]"),
		[]byte("REPLY (ON|OFF|SKIP)"),
		[]byte("SETINFO <attr> <value>"),
		[]byte("SETNAME <name>"),
		[]byte("TRACKING (ON|OFF) [REDIRECT <id>] [BCAST|OPTIN|OPTOUT|NOLOOP]"),
		[]byte("TRACKINGINFO"),
		[]byte("UNBLOCK <clientid> [TIMEOUT|ERROR]"),
		[]byte("UNPAUSE"),
	}}
}

// handleCLIENT_REPLY 实现 CLIENT REPLY ON|OFF|SKIP。
func (h *Handler) handleCLIENT_REPLY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return arityError("client|reply")
	}
	switch strings.ToUpper(string(args[1])) {
	case "ON":
		state.replyOff = false
		return proto.OK
	case "OFF":
		state.replyOff = true
		return proto.OK
	case "SKIP":
		state.replySkip = true
		return &SkipReplySignal{}
	default:
		return proto.NewError("ERR syntax error")
	}
}

// handleCLIENT_TRACKINGINFO 实现 CLIENT TRACKINGINFO。
func (h *Handler) handleCLIENT_TRACKINGINFO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	flagNames := []string{}
	redirect := state.trackingRedirect.Load()
	if !state.tracking.Load() {
		flagNames = append(flagNames, "off")
		redirect = -1
	} else {
		flagNames = append(flagNames, "on")
		if state.trackingOptIn {
			flagNames = append(flagNames, "optin")
		}
		if state.trackingOptOut {
			flagNames = append(flagNames, "optout")
		}
		if state.trackingCaching > 0 {
			flagNames = append(flagNames, "caching-yes")
		} else if state.trackingCaching < 0 {
			flagNames = append(flagNames, "caching-no")
		}
		if state.trackingBcast {
			flagNames = append(flagNames, "bcast")
		}
		if state.trackingNoLoop {
			flagNames = append(flagNames, "noloop")
		}
	}
	flagElems := make([]proto.RESP, len(flagNames))
	for i, name := range flagNames {
		flagElems[i] = proto.NewBulkString([]byte(name))
	}
	var flags proto.RESP = &proto.NestedArray{Elems: flagElems}
	if state.respVersion == 3 {
		flags = &proto.Set{Elems: flagElems}
	}
	prefixElems := make([]proto.RESP, len(state.trackingPrefixes))
	for i, prefix := range state.trackingPrefixes {
		prefixElems[i] = proto.NewBulkString([]byte(prefix))
	}
	elems := []proto.RESP{
		proto.NewBulkString([]byte("flags")), flags,
		proto.NewBulkString([]byte("redirect")), proto.NewInteger(redirect),
		proto.NewBulkString([]byte("prefixes")), &proto.NestedArray{Elems: prefixElems},
	}
	if state.respVersion == 3 {
		return &proto.Map{Elems: elems}
	}
	return &proto.NestedArray{Elems: elems}
}

func resetClientTracking(state *connState) {
	state.tracking.Store(false)
	state.trackingOptIn = false
	state.trackingOptOut = false
	state.trackingBcast = false
	state.trackingNoLoop = false
	state.trackingCaching = 0
	state.trackingPrefixes = nil
	state.trackingRedirect.Store(0)
}

func (h *Handler) trackingClientExists(state *connState, id int64) bool {
	if id <= 0 {
		return false
	}
	if state.clientInfo != nil && state.clientInfo.ID == id {
		return true
	}
	h.connsMu.RLock()
	defer h.connsMu.RUnlock()
	for _, meta := range h.conns {
		if meta.id == id {
			return true
		}
	}
	return false
}

// handleCLIENT_UNBLOCK 实现 CLIENT UNBLOCK <clientid> [TIMEOUT|ERROR]。
// 唤醒目标连接上正在执行的阻塞命令（BLPOP/BLMPOP 等），不关闭连接。
func (h *Handler) handleCLIENT_UNBLOCK(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return arityError("client|unblock")
	}
	clientID, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	mode := "TIMEOUT"
	if len(args) >= 3 {
		mode = strings.ToUpper(string(args[2]))
		if mode != "TIMEOUT" && mode != "ERROR" {
			return proto.NewError("ERR syntax error")
		}
	}
	_ = mode

	h.connsMu.RLock()
	var target *connState
	for s, meta := range h.conns {
		if meta.id == clientID {
			target = s
			break
		}
	}
	h.connsMu.RUnlock()

	if target == nil {
		// Redis：客户端不存在返回 0（非错误）。
		return proto.NewInteger(0)
	}

	if !target.blocking.Load() {
		// 客户端存在但未处于阻塞命令中（Redis 语义）
		return proto.NewInteger(0)
	}
	target.blockMu.Lock()
	bc := target.blockCancel
	target.blockMu.Unlock()
	if bc != nil {
		bc()
	}
	return proto.NewInteger(1)
}

// handleClientKill handles a family of CLIENT subcommands.
func (h *Handler) handleClientKill(subcommand string, state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if subcommand == "KILL" {
		if len(args) < 2 {
			return arityError("client|kill")
		}
		// CLIENT KILL ID <id> — Redis 7+ 的规范形式
		if strings.EqualFold(string(args[1]), "ID") && len(args) >= 3 {
			if len(args) != 3 {
				return proto.NewError("ERR syntax error")
			}
			cid, err := strconv.ParseInt(string(args[2]), 10, 64)
			if err != nil {
				return proto.NewError("ERR client-id should be greater than 0")
			}
			h.connsMu.RLock()
			var tstate *connState
			var tconn net.Conn
			for s, m := range h.conns {
				if m.id == cid {
					tstate, tconn = s, m.conn
					break
				}
			}
			h.connsMu.RUnlock()
			if tstate == nil {
				return proto.NewError("ERR No such client")
			}
			tstate.mu.Lock()
			cancelFn := tstate.cancel
			tstate.mu.Unlock()
			if cancelFn != nil {
				cancelFn()
			}
			if tconn != nil {
				_ = tconn.Close()
			}
			return proto.OK
		}
		// CLIENT KILL USER <username>
		if len(args) >= 3 && strings.EqualFold(string(args[1]), "USER") {
			if len(args) != 3 {
				return proto.NewError("ERR syntax error")
			}
			username := string(args[2])
			type killTarget struct {
				state  *connState
				cancel func()
				conn   net.Conn
			}
			targets := []killTarget{}
			h.connsMu.RLock()
			for s, m := range h.conns {
				if s == state {
					continue
				}
				s.mu.Lock()
				principal := s.principal
				cancelFn := s.cancel
				s.mu.Unlock()
				if principal == username {
					targets = append(targets, killTarget{state: s, cancel: cancelFn, conn: m.conn})
				}
			}
			h.connsMu.RUnlock()
			for _, t := range targets {
				if t.cancel != nil {
					t.cancel()
				}
				if t.conn != nil {
					_ = t.conn.Close()
				}
			}
			return proto.NewInteger(int64(len(targets)))
		}
		// CLIENT KILL LADDR <ip:port> / TYPE <type>
		if len(args) >= 3 && strings.EqualFold(string(args[1]), "TYPE") {
			if len(args) != 3 {
				return proto.NewError("ERR syntax error")
			}
			killType := strings.ToUpper(string(args[2]))
			var killed int
			switch killType {
			case "SLAVE":
				if h.Replication == nil {
					return proto.NewInteger(0)
				}
				slaves := h.Replication.GetSlaves()
				for _, slave := range slaves {
					if err := slave.Close(); err != nil {
						logger.Logger.Debug().Err(err).Str("slave_id", slave.ID).Msg("close slave on CLIENT KILL TYPE slave")
					}
					h.Replication.RemoveSlave(slave.ID)
					killed++
				}
			case "BLOCKING":
				h.connsMu.RLock()
				targets := []struct {
					state *connState
					conn  net.Conn
				}{}
				for s, m := range h.conns {
					if s.blocking.Load() {
						targets = append(targets, struct {
							state *connState
							conn  net.Conn
						}{s, m.conn})
					}
				}
				h.connsMu.RUnlock()
				for _, t := range targets {
					t.state.mu.Lock()
					cancelFn := t.state.cancel
					t.state.mu.Unlock()
					if cancelFn != nil {
						cancelFn()
					}
					if t.conn != nil {
						_ = t.conn.Close()
					}
				}
				killed = len(targets)
			case "NORMAL":
				h.connsMu.RLock()
				targets := []struct {
					state *connState
					conn  net.Conn
				}{}
				for s, m := range h.conns {
					targets = append(targets, struct {
						state *connState
						conn  net.Conn
					}{s, m.conn})
				}
				h.connsMu.RUnlock()
				for _, t := range targets {
					t.state.mu.Lock()
					cancelFn := t.state.cancel
					t.state.mu.Unlock()
					if cancelFn != nil {
						cancelFn()
					}
					if t.conn != nil {
						_ = t.conn.Close()
					}
				}
				killed = len(targets)
			default:
				return proto.NewError(fmt.Sprintf("ERR unsupported CLIENT KILL TYPE '%s'", killType))
			}
			return proto.NewInteger(int64(killed))
		}

		if len(args) != 2 {
			return proto.NewError("ERR syntax error")
		}
		addr := string(args[1])
		if addr == "" {
			return proto.NewError("ERR Invalid address")
		}

		h.connsMu.RLock()
		var targetState *connState
		var targetConn net.Conn
		for s, m := range h.conns {
			if m.remoteAddr == addr {
				targetState = s
				targetConn = m.conn
				break
			}
		}
		h.connsMu.RUnlock()

		if targetState == nil {
			return proto.NewError("ERR No such client")
		}

		targetState.mu.Lock()
		cancelFn := targetState.cancel
		targetState.mu.Unlock()
		if cancelFn != nil {
			cancelFn()
		}
		if targetConn != nil {
			_ = targetConn.Close()
		}
		return proto.NewInteger(1)
	}
	return proto.NewError("ERR unknown subcommand")
}

// handleClientInfo handles a family of CLIENT subcommands.
func (h *Handler) handleClientInfo(subcommand string, state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if subcommand == "INFO" {
		if len(args) != 1 {
			return arityError("client|info")
		}
		addr := fmt.Sprintf("127.0.0.1:%d", h.Port)
		clientID := int64(0)
		fd := 0
		clientName := ""
		ci := state.clientInfo
		if ci != nil {
			if ci.Addr != "" {
				addr = ci.Addr
			}
			clientID = ci.ID
			fd = ci.FD
			clientName = ci.Name
		}
		clientAge := "0"
		idleTime := "0"
		flags := "N"
		db := "0"
		sub := "0"
		psub := "0"
		multi := "-1"
		keys := "0"
		libName := ""
		libVer := ""
		clientUsername := state.principal
		if clientUsername == "" {
			clientUsername = h.ensureACL().AutoLoginUser()
		}
		if ci != nil {
			libName = ci.LibName
			libVer = ci.LibVer
		}
		info := fmt.Sprintf(
			"id=%d addr=%s fd=%d name=%s age=%s idle=%s flags=%s db=%s sub=%s "+
				"psub=%s multi=%s cmd=client user=%s events=r oFlags= keys=%s lib-name=%s lib-ver=%s",
			clientID,
			addr,
			fd,
			clientName,
			clientAge,
			idleTime,
			flags,
			db,
			sub,
			psub,
			multi,
			clientUsername,
			keys,
			libName,
			libVer,
		)
		return textReportRESP(state, info)
	}
	return proto.NewError("ERR unknown subcommand")
}

// handleClientTracking handles a family of CLIENT subcommands.
func (h *Handler) handleClientTracking(
	subcommand string,
	state *connState,
	args [][]byte,
	remoteAddr string,
) proto.RESP {
	switch subcommand {
	case "TRACKING":
		// CLIENT TRACKING ON|OFF [REDIRECT id] [OPTIN|OPTOUT|BCAST|NOLOOP] [PREFIX p ...]
		if len(args) < 2 {
			return arityError("client|tracking")
		}
		mode := strings.ToUpper(string(args[1]))
		if mode != "ON" && mode != "OFF" {
			return proto.NewError("ERR syntax error")
		}
		optIn := false
		optOut := false
		bcast := false
		noloop := false
		redirect := int64(0)
		prefixes := []string{}
		for i := 2; i < len(args); i++ {
			opt := strings.ToUpper(string(args[i]))
			switch opt {
			case "REDIRECT":
				if i+1 >= len(args) {
					return proto.NewError("ERR syntax error")
				}
				id, err := strconv.ParseInt(string(args[i+1]), 10, 64)
				if err != nil || id < 0 {
					return proto.NewError("ERR value is not an integer or out of range")
				}
				if !h.trackingClientExists(state, id) {
					return proto.NewError("ERR The client ID you want redirect to does not exist")
				}
				redirect = id
				i++
			case "BCAST":
				bcast = true
			case "PREFIX":
				if i+1 >= len(args) {
					return proto.NewError("ERR syntax error")
				}
				prefixes = append(prefixes, string(args[i+1]))
				i++
			case "OPTIN":
				optIn = true
				optOut = false
			case "OPTOUT":
				optOut = true
				optIn = false
			case "NOLOOP":
				noloop = true
			default:
				return proto.NewError("ERR syntax error")
			}
		}
		if mode == "OFF" {
			resetClientTracking(state)
			h.trackingUnregisterOff(state)
			return proto.OK
		}
		if bcast && len(prefixes) == 0 {
			prefixes = append(prefixes, "")
		}
		sort.Strings(prefixes)
		state.trackingOptIn = optIn
		state.trackingOptOut = optOut
		state.trackingBcast = bcast
		state.trackingNoLoop = noloop
		state.trackingCaching = 0
		state.trackingPrefixes = prefixes
		state.trackingRedirect.Store(redirect)
		state.tracking.Store(true)
		if !h.trackingRegisterOn(state, redirect, bcast, prefixes) {
			resetClientTracking(state)
			return proto.NewError("ERR tracking registration failed (too many prefixes or prefix too long)")
		}
		return proto.OK
	case "SETINFO":
		// CLIENT SETINFO [LIB-NAME name] [LIB-VER ver]
		if len(args) < 3 {
			return arityError("client|setinfo")
		}
		opt := strings.ToUpper(string(args[1]))
		if opt != "LIB-NAME" && opt != "LIB-VER" {
			return proto.NewError("ERR Unrecognized option '" + string(args[1]) + "'")
		}
		// 真实存储到连接状态，CLIENT INFO 中可见（Redis 语义）
		if state.clientInfo == nil {
			state.clientInfo = &ClientInfo{}
		}
		val := string(args[2])
		if opt == "LIB-NAME" {
			state.clientInfo.LibName = val
		} else {
			state.clientInfo.LibVer = val
		}
		return proto.OK
	case "NO-TOUCH":
		// CLIENT NO-TOUCH <ON|OFF>
		if len(args) != 2 {
			return arityError("client|no-touch")
		}
		mode := strings.ToUpper(string(args[1]))
		if mode != "ON" && mode != "OFF" {
			return proto.NewError("ERR syntax error")
		}
		return proto.OK
	case "CACHING":
		// CLIENT CACHING YES 仅用于 OPTIN，NO 仅用于 OPTOUT。
		if len(args) != 2 {
			return arityError("client|caching")
		}
		if !state.tracking.Load() || (!state.trackingOptIn && !state.trackingOptOut) {
			return proto.NewError(
				"ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled",
			)
		}
		mode := strings.ToUpper(string(args[1]))
		if mode != "YES" && mode != "NO" {
			return proto.NewError("ERR syntax error")
		}
		if mode == "YES" && !state.trackingOptIn {
			return proto.NewError("ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.")
		}
		if mode == "NO" && !state.trackingOptOut {
			return proto.NewError("ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.")
		}
		if mode == "YES" {
			state.trackingCaching = 1
		} else {
			state.trackingCaching = -1
		}
		return proto.OK
	case "GETREDIR":
		// CLIENT GETREDIR — 返回 tracking 失效通知的重定向客户端 ID；
		// 未开启 TRACKING 时 Redis 返回 -1（0 = 开启但无重定向）。
		if !state.tracking.Load() {
			return proto.NewInteger(-1)
		}
		return proto.NewInteger(state.trackingRedirect.Load())
	case "TRACKINGINFO":
		return h.handleCLIENT_TRACKINGINFO(state, args, remoteAddr)
	case "HELP":
		return h.handleCLIENT_HELP(state, args, remoteAddr)
	case "REPLY":
		return h.handleCLIENT_REPLY(state, args, remoteAddr)
	case "UNBLOCK":
		return h.handleCLIENT_UNBLOCK(state, args, remoteAddr)
	}
	return proto.NewError("ERR unknown subcommand")
}
