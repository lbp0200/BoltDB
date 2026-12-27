package server

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	lua "github.com/yuin/gopher-lua"
)

// runningScriptState 跟踪当前运行的脚本（SCRIPT KILL / 超时 BUSY 用）。
type runningScriptState struct {
	cancel context.CancelFunc
	// dirty 是否已执行写命令（有写则 SCRIPT KILL 拒绝 UNKILLABLE）。
	// 脚本 goroutine 写、SCRIPT KILL 并发读 → atomic。
	dirty     atomic.Bool
	startTime time.Time
}

const (
	luaReplNone    = 0
	luaReplAOF     = 1
	luaReplReplica = 2
	luaReplAll     = 3
)

// luaSandbox 封装一次脚本执行：gopher-lua LState + redis.* API + 调用者身份。
// redis.call 经 executeCommand 走真实写路径（产生 REPLLOG_ 帧 + backlog = effects replication），
// 内部 connState.inExec=true 使命令直接分发（不入事务队）。
type luaSandbox struct {
	handler     *Handler
	ctx         context.Context
	principal   string
	respVersion int
	clientInfo  *ClientInfo
	remoteAddr  string
	readOnly    bool // EVAL_RO/EVALSHA_RO：拒绝写命令
	replMode    int  // redis.set_repl；未设置时默认 REPL_ALL（effects replication）
	replModeSet bool
	running     *runningScriptState
	// C1：脚本内 redis.call 的写 key（脚本结束合并为一条失效）。
	writeKeys   []string
	callerState *connState // 发起 EVAL/FCALL 的连接（NOLOOP origin）
}

// newScriptConnState 构造脚本内 redis.call 用的内部连接状态：
// 继承调用者身份/RESP 版本，inExec=true 直接分发（脚本不是 MULTI，不入队）。
func (sb *luaSandbox) newScriptConnState() *connState {
	return &connState{
		ctx:         sb.ctx,
		principal:   sb.principal,
		respVersion: sb.respVersion,
		clientInfo:  sb.clientInfo,
		inExec:      true,
		inScript:    true,
	}
}

// respToLua 把 BoltDB 命令的 RESP 结果映射为 Lua 值（redis.call 的返回）。
func (sb *luaSandbox) respToLua(l *lua.LState, resp proto.RESP) lua.LValue {
	switch v := resp.(type) {
	case *proto.SimpleString:
		// Redis status reply 在 Lua 中是 {ok=...} 表（实测 type(redis.call SET)==table）。
		t := l.NewTable()
		t.RawSetString("ok", lua.LString(string(*v)))
		return t
	case *proto.BulkString:
		if *v == nil {
			return lua.LBool(false) // RESP2 nil bulk → Lua false
		}
		return lua.LString(string(*v))
	case *proto.Integer:
		return lua.LNumber(int64(*v))
	case *proto.Double:
		return lua.LNumber(v.Value)
	case *proto.Boolean:
		if v.Value {
			return lua.LNumber(1)
		}
		return lua.LNil
	case *proto.Error:
		t := l.NewTable()
		t.RawSetString("err", lua.LString(string(*v)))
		return t
	case *proto.NestedArray:
		t := l.NewTable()
		for i, e := range v.Elems {
			t.RawSetInt(i+1, sb.respToLua(l, e))
		}
		return t
	case *proto.Array:
		// list/hash 等命令的 RESP 数组（元素为字节）。
		t := l.NewTable()
		for i, a := range v.Args {
			if a == nil {
				t.RawSetInt(i+1, lua.LBool(false))
			} else {
				t.RawSetInt(i+1, lua.LString(string(a)))
			}
		}
		return t
	case *proto.Map:
		t := l.NewTable()
		for i := 0; i+1 < len(v.Elems); i += 2 {
			k, ok := v.Elems[i].(*proto.BulkString)
			if ok {
				t.RawSetString(string(*k), sb.respToLua(l, v.Elems[i+1]))
			}
		}
		return t
	case *proto.Null:
		return lua.LBool(false)
	default:
		return lua.LNil
	}
}

// luaToRESP 把脚本 return 的 Lua 值映射为 RESP 响应。
// respVersion 控制 nil/false 的编码：RESP2 为 nil bulk ($-1)，RESP3 为 Null (_)
// （对齐 Redis 8.2.1 实测；无条件 Null 会让 redis-py RESP2 报协议错误）。
func luaToRESP(l *lua.LState, v lua.LValue, respVersion int) proto.RESP {
	switch val := v.(type) {
	case *lua.LNilType:
		return nilBulkString(respVersion)
	case lua.LBool:
		if bool(val) {
			return proto.NewInteger(1)
		}
		return nilBulkString(respVersion)
	case lua.LNumber:
		f := float64(val)
		if f == math.Trunc(f) && f >= math.MinInt64 && f <= math.MaxInt64 {
			return proto.NewInteger(int64(val))
		}
		d := proto.Double{Value: f}
		return &d
	case lua.LString:
		return proto.NewBulkString([]byte(string(val)))
	case *lua.LTable:
		if ok := val.RawGetString("ok"); ok != lua.LNil {
			return proto.NewSimpleString(lua.LVAsString(ok))
		}
		if err := val.RawGetString("err"); err != lua.LNil {
			return proto.NewError(lua.LVAsString(err))
		}
		n := val.Len()
		elems := make([]proto.RESP, 0, n)
		for i := 1; i <= n; i++ {
			elems = append(elems, luaToRESP(l, val.RawGetInt(i), respVersion))
		}
		return &proto.NestedArray{Elems: elems}
	default:
		return nilBulkString(respVersion)
	}
}

// raiseLuaError 抛 Lua 运行时错误（redis.call 遇到错误响应 / 写命令用于只读脚本）。
func raiseLuaError(l *lua.LState, msg string) int {
	l.RaiseError("%s", msg)
	return 0
}

// redisCall 实现 redis.call：经 executeCommand 真实执行（effects replication），
// 错误响应抛 Lua 错误（脚本中断，与 Redis 一致）。
func (sb *luaSandbox) redisCall(l *lua.LState) int {
	return sb.redisCallCommon(l, false)
}

// redisPcall 实现 redis.pcall：错误响应以 {err=} 表返回（不中断脚本）。
func (sb *luaSandbox) redisPcall(l *lua.LState) int {
	return sb.redisCallCommon(l, true)
}

func (sb *luaSandbox) redisCallCommon(l *lua.LState, protected bool) int {
	n := l.GetTop()
	if n < 1 {
		return raiseLuaError(l, "ERR wrong number of arguments to redis.call")
	}
	cmd := strings.ToUpper(l.CheckString(1))
	if !luaScriptCommandAllowed(cmd) {
		resp := proto.NewError("ERR This Redis command is not allowed from script")
		if protected {
			l.Push(sb.respToLua(l, resp))
			return 1
		}
		return raiseLuaError(l, "ERR This Redis command is not allowed from script")
	}
	args := make([][]byte, 0, n-1)
	for i := 2; i <= n; i++ {
		args = append(args, []byte(lua.LVAsString(l.Get(i))))
	}
	if sb.readOnly && isWriteCommand(cmd) {
		return raiseLuaError(l, "ERR Write commands are not allowed from read-only scripts.")
	}
	if isWriteCommand(cmd) && sb.running != nil {
		sb.running.dirty.Store(true) // SCRIPT KILL 据此拒绝 UNKILLABLE
	}
	state := sb.newScriptConnState()
	resp := sb.handler.executeCommandWithAdmission(
		state,
		cmd,
		args,
		sb.remoteAddr,
		sb.handler.nestedCommandAdmission(),
	)
	if !isErrorResponse(resp) && isWriteCommand(cmd) {
		sb.writeKeys = append(sb.writeKeys, writeKeysForTracking(cmd, args)...)
	}
	// effects replication：processRequest 在 executeCommand 外层做传播，redis.call 绕过
	// processRequest，需自行对写命令传播（propagateCommandResult 内部过滤非 master/非写/失败）。
	fullArgs := make([][]byte, 0, len(args)+1)
	fullArgs = append(fullArgs, []byte(cmd))
	fullArgs = append(fullArgs, args...)
	if sb.replicationEffectsEnabled() {
		sb.handler.propagateCommandResult(cmd, fullArgs, resp)
	}
	if err, ok := resp.(*proto.Error); ok {
		if protected {
			l.Push(sb.respToLua(l, resp))
			return 1
		}
		return raiseLuaError(l, string(*err))
	}
	l.Push(sb.respToLua(l, resp))
	return 1
}

// replicationEffectsEnabled 返回脚本写命令是否进入副本传播流。
// 未设置时默认 effects replication；当前仅 REPL_REPLICA/REPL_ALL 可由
// redis.set_repl 选择。REPL_NONE/REPL_AOF 在 API 入口明确拒绝，避免把
// commit-time REPLLOG 误当成可独立关闭的 AOF。
func (sb *luaSandbox) replicationEffectsEnabled() bool {
	if !sb.replModeSet {
		return true
	}
	return sb.replMode == luaReplReplica || sb.replMode == luaReplAll
}

// luaScriptCommandAllowed 对齐 Redis 脚本的命令边界：数据读写、FLUSHDB/
// FLUSHALL、PUBLISH、SELECT、MIGRATE 等允许；管理、复制拓扑、连接状态、
// 事务控制和嵌套脚本执行统一拒绝，避免改变服务器状态或重入 scriptMu。
func luaScriptCommandAllowed(cmd string) bool {
	switch cmd {
	case "ACL", "AUTH", "BGSAVE", "BGREWRITEAOF", "CLIENT", "CONFIG", "DEBUG",
		"EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO",
		"FUNCTION", "HELLO", "MONITOR", "MODULE", "MULTI", "EXEC", "DISCARD",
		"WATCH", "UNWATCH", "REPLICAOF", "SLAVEOF", "REPLCONF", "PSYNC", "SYNC",
		"FAILOVER", "SAVE", "SCRIPT", "SHUTDOWN", "SUBSCRIBE", "PSUBSCRIBE",
		"SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE", "QUIT", "RESET":
		return false
	default:
		return true
	}
}

// flushTracking 在脚本结束时合并发出失效（对齐 Redis 实测：脚本内多个写合并一条 push）。
func (sb *luaSandbox) flushTracking() {
	if len(sb.writeKeys) == 0 || sb.handler == nil {
		return
	}
	sb.handler.trackingInvalidateWrite(sb.callerState, sb.writeKeys)
	sb.writeKeys = nil
}

// luaRedisLog 实现 redis.log(level, msg)（DEBUG=0/VERBOSE=1/NOTICE=2/WARNING=3）。
func luaRedisLog(l *lua.LState) int {
	level := l.CheckInt(1)
	msg := l.CheckString(2)
	switch level {
	case 0, 1: // LOG_DEBUG / LOG_VERBOSE
		logger.Logger.Debug().Str("source", "lua").Msg(msg)
	case 2: // LOG_NOTICE
		logger.Logger.Info().Str("source", "lua").Msg(msg)
	case 3: // LOG_WARNING
		logger.Logger.Warn().Str("source", "lua").Msg(msg)
	default:
		logger.Logger.Info().Str("source", "lua").Msg(msg)
	}
	return 0
}

// registerRedisAPI 注册 redis 表（call/pcall）与 KEYS/ARGV 全局变量。
func (sb *luaSandbox) registerRedisAPI(l *lua.LState, keys []string, args [][]byte) {
	redis := l.NewTable()
	redis.RawSetString("call", l.NewFunction(sb.redisCall))
	redis.RawSetString("pcall", l.NewFunction(sb.redisPcall))
	redis.RawSetString("REPL_NONE", lua.LNumber(luaReplNone))
	redis.RawSetString("REPL_AOF", lua.LNumber(luaReplAOF))
	redis.RawSetString("REPL_REPLICA", lua.LNumber(luaReplReplica))
	redis.RawSetString("REPL_ALL", lua.LNumber(luaReplAll))
	// redis.set_repl(mode)：只影响当前脚本后续写命令，返回值 nil。
	redis.RawSetString("set_repl", l.NewFunction(func(l *lua.LState) int {
		mode := l.CheckInt(1)
		switch mode {
		case luaReplReplica, luaReplAll:
			sb.replMode = mode
			sb.replModeSet = true
			return 0
		case luaReplNone, luaReplAOF:
			return raiseLuaError(l, "ERR REPL_NONE and REPL_AOF are not supported by BoltDB")
		default:
			return raiseLuaError(l, "ERR Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.")
		}
	}))
	// redis.replicate_commands()：恢复当前脚本的默认 effects replication，返回 1。
	redis.RawSetString("replicate_commands", l.NewFunction(func(l *lua.LState) int {
		sb.replMode = luaReplAll
		sb.replModeSet = true
		l.Push(lua.LNumber(1))
		return 1
	}))
	// redis.sha1hex(str)：SHA1 hex（EVALSHA/脚本内计算）。
	redis.RawSetString("sha1hex", l.NewFunction(func(l *lua.LState) int {
		s := l.CheckString(1)
		sum := sha1.Sum([]byte(s)) // #nosec G401 -- Redis sha1hex 非安全用途
		l.Push(lua.LString(hex.EncodeToString(sum[:])))
		return 1
	}))
	// redis.error_reply(msg) → {err="ERR "+msg}；status_reply(msg) → {ok=msg}。
	redis.RawSetString("error_reply", l.NewFunction(func(l *lua.LState) int {
		t := l.NewTable()
		t.RawSetString("err", lua.LString("ERR "+l.CheckString(1)))
		l.Push(t)
		return 1
	}))
	redis.RawSetString("status_reply", l.NewFunction(func(l *lua.LState) int {
		t := l.NewTable()
		t.RawSetString("ok", lua.LString(l.CheckString(1)))
		l.Push(t)
		return 1
	}))
	// redis.log(level, msg) + LOG_* 常量（DEBUG=0/VERBOSE=1/NOTICE=2/WARNING=3）。
	redis.RawSetString("log", l.NewFunction(luaRedisLog))
	redis.RawSetString("LOG_DEBUG", lua.LNumber(0))
	redis.RawSetString("LOG_VERBOSE", lua.LNumber(1))
	redis.RawSetString("LOG_NOTICE", lua.LNumber(2))
	redis.RawSetString("LOG_WARNING", lua.LNumber(3))
	l.SetGlobal("redis", redis)

	keysT := l.NewTable()
	for i, k := range keys {
		keysT.RawSetInt(i+1, lua.LString(k))
	}
	l.SetGlobal("KEYS", keysT)

	argsT := l.NewTable()
	for i, a := range args {
		argsT.RawSetInt(i+1, lua.LString(string(a)))
	}
	l.SetGlobal("ARGV", argsT)
}
