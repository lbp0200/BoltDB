package server

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	lua "github.com/yuin/gopher-lua"
)

// luaTimeLimitMs 为 lua-time-limit（默认 5000ms），超时脚本触发 BUSY 且可被 SCRIPT KILL。
var luaTimeLimitMs = atomic.Int64{}

// dispatchLua 分发 Lua 脚本命令。
func (h *Handler) dispatchLua(state *connState, cmd string, args [][]byte, remoteAddr string) (proto.RESP, bool) {
	switch cmd {
	case "EVAL":
		return h.handleEVAL(state, args, remoteAddr, false), true
	case "EVAL_RO":
		return h.handleEVAL(state, args, remoteAddr, true), true
	case "EVALSHA":
		return h.handleEVALSHA(state, args, remoteAddr, false), true
	case "EVALSHA_RO":
		return h.handleEVALSHA(state, args, remoteAddr, true), true
	case "SCRIPT":
		return h.handleSCRIPT(state, args), true
	}
	return nil, false
}

func luaSHA1(script string) string {
	sum := sha1.Sum([]byte(script)) // #nosec G401 -- Redis 脚本 SHA 非安全用途
	return hex.EncodeToString(sum[:])
}

func (h *Handler) scriptCacheGet(sha string) (string, bool) {
	h.scriptCacheMu.RLock()
	defer h.scriptCacheMu.RUnlock()
	s, ok := h.scriptCache[sha]
	return s, ok
}

func (h *Handler) scriptCachePut(sha, script string) {
	h.scriptCacheMu.Lock()
	defer h.scriptCacheMu.Unlock()
	if h.scriptCache == nil {
		h.scriptCache = map[string]string{}
	}
	h.scriptCache[sha] = script
}

// handleEVAL 解析 EVAL/EVAL_RO 参数并执行脚本。
func (h *Handler) handleEVAL(state *connState, args [][]byte, remoteAddr string, readOnly bool) proto.RESP {
	// args: script numkeys [key...] [arg...]
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'eval' command")
	}
	script := string(args[0])
	keys, argv, errResp := parseScriptKeysArgs(args)
	if errResp != nil {
		return errResp
	}
	return h.runScriptCommand(state, script, keys, argv, remoteAddr, readOnly)
}

// handleEVALSHA 按 SHA 执行缓存脚本（EVAL 也会写入缓存）。
func (h *Handler) handleEVALSHA(state *connState, args [][]byte, remoteAddr string, readOnly bool) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'evalsha' command")
	}
	sha := strings.ToLower(string(args[0]))
	script, ok := h.scriptCacheGet(sha)
	if !ok {
		return proto.NewError("NOSCRIPT No matching script. Please use EVAL.")
	}
	keys, argv, errResp := parseScriptKeysArgs(args)
	if errResp != nil {
		return errResp
	}
	return h.runScriptCommand(state, script, keys, argv, remoteAddr, readOnly)
}

// parseScriptKeysArgs 解析 numkeys + KEYS + ARGV。
func parseScriptKeysArgs(args [][]byte) ([]string, [][]byte, proto.RESP) {
	numkeys, err := strconv.Atoi(string(args[1]))
	if err != nil || numkeys < 0 {
		return nil, nil, proto.NewError("ERR value is not an integer or out of range")
	}
	if len(args) < 2+numkeys {
		return nil, nil, proto.NewError("ERR Number of keys can't be greater than number of args")
	}
	keys := make([]string, 0, numkeys)
	for _, k := range args[2 : 2+numkeys] {
		keys = append(keys, string(k))
	}
	return keys, args[2+numkeys:], nil
}

// runScriptCommand 在脚本全局互斥锁下执行（原子执行），含 Cluster 同槽校验。
func (h *Handler) runScriptCommand(
	state *connState,
	script string,
	keys []string,
	argv [][]byte,
	remoteAddr string,
	readOnly bool,
) proto.RESP {
	if len(keys) > 0 {
		if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
			return resp
		}
	}
	sha := luaSHA1(script)
	h.scriptCachePut(sha, script)

	h.scriptMu.Lock()
	defer h.scriptMu.Unlock()

	// 注册 runningScript（可取消 ctx 供 SCRIPT KILL 中断；startTime 供超时 BUSY 判定）。
	ctx := state.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	scriptCtx, cancel := context.WithCancel(ctx)
	rs := &runningScriptState{cancel: cancel, startTime: time.Now()}
	h.scriptRunMu.Lock()
	h.runningScript = rs
	h.scriptRunMu.Unlock()
	defer func() {
		h.scriptRunMu.Lock()
		h.runningScript = nil
		h.scriptRunMu.Unlock()
		cancel()
	}()

	l := lua.NewState()
	defer l.Close()
	l.SetContext(scriptCtx)
	sb := &luaSandbox{
		handler:     h,
		ctx:         scriptCtx,
		principal:   state.principal,
		respVersion: state.respVersion,
		clientInfo:  state.clientInfo,
		remoteAddr:  remoteAddr,
		readOnly:    readOnly,
		running:     rs,
		callerState: state,
	}
	defer sb.flushTracking()
	sb.registerRedisAPI(l, keys, argv)

	fn, err := l.Load(strings.NewReader(script), "@user_script")
	if err != nil {
		return proto.NewError("ERR Error compiling script (new function): " + luaErrText(err))
	}
	l.Push(fn)
	if err := l.PCall(0, 1, nil); err != nil {
		// SCRIPT KILL 触发 context 取消 → 对齐 Redis 的 Script killed 错误。
		if scriptCtx.Err() == context.Canceled {
			return proto.NewError("ERR Script killed by user with SCRIPT KILL... script: " + sha + ", on @user_script:1.")
		}
		return proto.NewError(formatLuaRuntimeError(err, sha))
	}
	return luaToRESP(l, l.Get(-1), state.respVersion)
}

// isScriptBusyWhitelist 报告命令在脚本超时 BUSY 时是否放行（SCRIPT KILL / SHUTDOWN / 连接管理）。
// args 为命令参数（不含命令名），故 SCRIPT 的子命令在 args[0]。
func isScriptBusyWhitelist(cmd string, args [][]byte) bool {
	switch cmd {
	case "SHUTDOWN", "AUTH", "HELLO", "QUIT", "RESET":
		return true
	case "SCRIPT":
		return len(args) > 0 && strings.ToUpper(string(args[0])) == "KILL"
	}
	return false
}

// handleScriptKill 实现 SCRIPT KILL（对齐 Redis 实测）：
//   - 无脚本运行：NOTBUSY。
//   - 脚本已执行写命令：UNKILLABLE（只能等结束或 SHUTDOWN NOSAVE）。
//   - 无写脚本运行：cancel 中断，返回 OK。
func (h *Handler) handleScriptKill() proto.RESP {
	h.scriptRunMu.Lock()
	rs := h.runningScript
	h.scriptRunMu.Unlock()
	if rs == nil {
		return proto.NewError("NOTBUSY No scripts in execution right now.")
	}
	if rs.dirty.Load() {
		return proto.NewError("UNKILLABLE Sorry the script already executed write commands against the dataset. " +
			"You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command.")
	}
	rs.cancel()
	return proto.NewSimpleString("OK")
}

// scriptTimedOut 报告当前脚本是否运行超过 lua-time-limit（BUSY 判定）。
func (h *Handler) scriptTimedOut() bool {
	h.scriptRunMu.Lock()
	rs := h.runningScript
	h.scriptRunMu.Unlock()
	if rs == nil {
		return false
	}
	return time.Since(rs.startTime) > time.Duration(luaTimeLimitMs.Load())*time.Millisecond
}

func luaErrText(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	// gopher-lua 错误含 '\nstack traceback:...'，RESP 错误不能含换行 → 取第一行。
	if i := strings.IndexByte(msg, '\n'); i >= 0 {
		msg = msg[:i]
	}
	return msg
}

// formatLuaRuntimeError 对齐 Redis 脚本错误：
//   - redis.call 命令错误 / 只读拒绝：'ERR <msg> script: <sha>, on @user_script:<line>.'
//   - error('x') 抛错：'ERR user_script:<line>: x script: <sha>, on @user_script:<line>.'
func formatLuaRuntimeError(err error, sha string) string {
	msg := luaErrText(err)
	line := "1"
	body := msg
	const prefix = "@user_script:"
	if strings.HasPrefix(msg, prefix) {
		rest := msg[len(prefix):] // "<line>: <msg>"
		if before, after, ok := strings.Cut(rest, ": "); ok {
			line = before
			body = after
		}
	}
	suffix := " script: " + sha + ", on @user_script:" + line + "."
	if strings.HasPrefix(body, "ERR ") {
		// redis.call 命令错误 / 只读拒绝：消息已带 ERR 前缀。
		return body + suffix
	}
	// error() 抛错：补 user_script:<line>: 前缀。
	return "ERR user_script:" + line + ": " + body + suffix
}

// handleSCRIPT 管理 SCRIPT LOAD/EXISTS/FLUSH。
func (h *Handler) handleSCRIPT(state *connState, args [][]byte) proto.RESP {
	if len(args) == 0 {
		return proto.NewError("ERR wrong number of arguments for 'script' command")
	}
	switch strings.ToUpper(string(args[0])) {
	case "LOAD":
		if len(args) != 2 {
			return proto.NewError("ERR wrong number of arguments for 'script|load' command")
		}
		script := string(args[1])
		sha := luaSHA1(script)
		h.scriptCachePut(sha, script)
		return proto.NewBulkString([]byte(sha))
	case "EXISTS":
		elems := make([]proto.RESP, 0, len(args)-1)
		for _, a := range args[1:] {
			_, ok := h.scriptCacheGet(strings.ToLower(string(a)))
			if ok {
				elems = append(elems, proto.NewInteger(1))
			} else {
				elems = append(elems, proto.NewInteger(0))
			}
		}
		return &proto.NestedArray{Elems: elems}
	case "FLUSH":
		h.scriptCacheMu.Lock()
		h.scriptCache = map[string]string{}
		h.scriptCacheMu.Unlock()
		return proto.NewSimpleString("OK")
	case "KILL":
		return h.handleScriptKill()
	default:
		return proto.NewError("ERR Unknown SCRIPT subcommand '" + string(args[0]) + "'")
	}
}
