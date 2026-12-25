package server

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	lua "github.com/yuin/gopher-lua"
)

func init() {
	luaTimeLimitMs.Store(5000)
}

// luaFunctionLibrary 是一个 FUNCTION 库：库脚本 + register_function 注册的函数名列表。
type luaFunctionLibrary struct {
	name      string
	script    string // 库体（#!lua name= 头之后的部分）
	functions []string
}

// dispatchFunction 分发 FUNCTION / FCALL / FCALL_RO。
func (h *Handler) dispatchFunction(state *connState, cmd string, args [][]byte, remoteAddr string) (proto.RESP, bool) {
	switch cmd {
	case "FUNCTION":
		return h.handleFUNCTION(state, args, remoteAddr), true
	case "FCALL":
		return h.handleFCALL(state, args, remoteAddr, false), true
	case "FCALL_RO":
		return h.handleFCALL(state, args, remoteAddr, true), true
	}
	return nil, false
}

func (h *Handler) functionLibGet(name string) (*luaFunctionLibrary, bool) {
	h.functionMu.RLock()
	defer h.functionMu.RUnlock()
	lib, ok := h.functionLibs[name]
	return lib, ok
}

// findFunction 在全部库中查找函数所在库。
func (h *Handler) findFunction(fnName string) (*luaFunctionLibrary, bool) {
	h.functionMu.RLock()
	defer h.functionMu.RUnlock()
	for _, lib := range h.functionLibs {
		if slices.Contains(lib.functions, fnName) {
			return lib, true
		}
	}
	return nil, false
}

// handleFUNCTION 管理 FUNCTION LOAD/LIST/DELETE/FLUSH。
func (h *Handler) handleFUNCTION(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) == 0 {
		return proto.NewError("ERR wrong number of arguments for 'function' command")
	}
	switch strings.ToUpper(string(args[0])) {
	case "LOAD":
		return h.functionLoad(state, args[1:], remoteAddr)
	case "DELETE":
		if len(args) != 2 {
			return proto.NewError("ERR wrong number of arguments for 'function|delete' command")
		}
		name := string(args[1])
		h.functionMu.Lock()
		defer h.functionMu.Unlock()
		if _, ok := h.functionLibs[name]; !ok {
			return proto.NewError("ERR Library not found")
		}
		delete(h.functionLibs, name)
		return proto.NewSimpleString("OK")
	case "FLUSH":
		h.functionMu.Lock()
		h.functionLibs = map[string]*luaFunctionLibrary{}
		h.functionMu.Unlock()
		return proto.NewSimpleString("OK")
	case "LIST":
		respVersion := 0
		if state != nil {
			respVersion = state.respVersion
		}
		return h.functionList(respVersion)
	default:
		return proto.NewError("ERR Unknown FUNCTION subcommand '" + string(args[0]) + "'")
	}
}

// parseLibraryMetadata 解析 '#!lua name=<lib>' 头，返回库名与库体。
func parseLibraryMetadata(script string) (name, body string, ok bool) {
	if !strings.HasPrefix(script, "#!") {
		return "", "", false
	}
	line, rest, _ := strings.Cut(script, "\n")
	// line 形如 "#!lua name=mylib"（可有其它属性）。
	for f := range strings.FieldsSeq(line) {
		if name, ok := strings.CutPrefix(f, "name="); ok {
			return name, rest, true
		}
	}
	return "", "", false
}

// functionLoad 实现 FUNCTION LOAD [REPLACE] <library>。
func (h *Handler) functionLoad(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	replace := false
	if len(args) > 0 && strings.ToUpper(string(args[0])) == "REPLACE" {
		replace = true
		args = args[1:]
	}
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'function|load' command")
	}
	script := string(args[0])
	name, body, ok := parseLibraryMetadata(script)
	if !ok {
		return proto.NewError("ERR Missing library metadata")
	}
	if _, exists := h.functionLibGet(name); exists && !replace {
		return proto.NewError("ERR Library '" + name + "' already exists")
	}

	// 在隔离 LState 执行库体，收集 register_function 注册的函数。
	l := lua.NewState()
	defer l.Close()
	registered := map[string]bool{}
	lib := &luaFunctionLibrary{name: name, script: body}
	h.setupFunctionEnv(l, registered, state, remoteAddr, false, nil)
	if err := l.DoString(body); err != nil {
		return proto.NewError("ERR Error loading library: " + luaErrText(err))
	}
	for fn := range registered {
		lib.functions = append(lib.functions, fn)
	}
	if len(lib.functions) == 0 {
		return proto.NewError("ERR Library '" + name + "' has no functions")
	}
	h.functionMu.Lock()
	if h.functionLibs == nil {
		h.functionLibs = map[string]*luaFunctionLibrary{}
	}
	h.functionLibs[name] = lib
	h.functionMu.Unlock()
	return proto.NewSimpleString(name)
}

// functionList 实现 FUNCTION LIST（library_name/engine/functions/name/description/flags）。
func (h *Handler) functionList(respVersion int) proto.RESP {
	h.functionMu.RLock()
	defer h.functionMu.RUnlock()
	libs := make([]proto.RESP, 0, len(h.functionLibs))
	for _, lib := range h.functionLibs {
		fns := make([]proto.RESP, 0, len(lib.functions))
		for _, f := range lib.functions {
			fns = append(fns, &proto.NestedArray{Elems: []proto.RESP{
				proto.NewBulkString([]byte("name")),
				proto.NewBulkString([]byte(f)),
				proto.NewBulkString([]byte("description")),
				nilBulkString(respVersion),
				proto.NewBulkString([]byte("flags")),
				&proto.NestedArray{Elems: []proto.RESP{}},
			}})
		}
		libs = append(libs, &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte("library_name")),
			proto.NewBulkString([]byte(lib.name)),
			proto.NewBulkString([]byte("engine")),
			proto.NewBulkString([]byte("LUA")),
			proto.NewBulkString([]byte("functions")),
			&proto.NestedArray{Elems: fns},
		}})
	}
	return &proto.NestedArray{Elems: libs}
}

// setupFunctionEnv 在 LState 注册 redis.register_function（收集到 registered）与 redis API。
// running 非空时表示 FCALL 执行（可写 + effects replication + SCRIPT KILL dirty）。
func (h *Handler) setupFunctionEnv(
	l *lua.LState,
	registered map[string]bool,
	state *connState,
	remoteAddr string,
	readOnly bool,
	running *runningScriptState,
) {
	sb := &luaSandbox{
		handler:     h,
		ctx:         state.ctx,
		principal:   state.principal,
		respVersion: state.respVersion,
		clientInfo:  state.clientInfo,
		remoteAddr:  remoteAddr,
		readOnly:    readOnly,
		running:     running,
		callerState: state,
	}
	defer sb.flushTracking()
	sb.registerRedisAPI(l, nil, nil)
	// redis.register_function(name, func)：把函数存到全局注册表供 FCALL 取回。
	l.SetGlobal("__fn_registry", l.NewTable())
	l.GetGlobal("redis").(*lua.LTable).RawSetString("register_function", l.NewFunction(func(l *lua.LState) int {
		name := l.CheckString(1)
		fn := l.CheckFunction(2)
		registered[name] = true
		l.GetGlobal("__fn_registry").(*lua.LTable).RawSetString(name, fn)
		return 0
	}))
}

// handleFCALL 调用库函数：FCALL name numkeys [key...] [arg...]。
func (h *Handler) handleFCALL(state *connState, args [][]byte, remoteAddr string, readOnly bool) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'fcall' command")
	}
	fnName := string(args[0])
	lib, ok := h.findFunction(fnName)
	if !ok {
		return proto.NewError("ERR Function not found")
	}
	keys, argv, errResp := parseScriptKeysArgs(args)
	if errResp != nil {
		return errResp
	}
	if len(keys) > 0 {
		if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
			return resp
		}
	}

	h.scriptMu.Lock()
	defer h.scriptMu.Unlock()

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
	registered := map[string]bool{}
	h.setupFunctionEnv(l, registered, state, remoteAddr, readOnly, rs)
	if err := l.DoString(lib.script); err != nil {
		return proto.NewError("ERR Error loading library: " + luaErrText(err))
	}
	fn := l.GetGlobal("__fn_registry").(*lua.LTable).RawGetString(fnName)
	if fn == lua.LNil {
		return proto.NewError("ERR Function not found")
	}

	keysT := l.NewTable()
	for i, k := range keys {
		keysT.RawSetInt(i+1, lua.LString(k))
	}
	argsT := l.NewTable()
	for i, a := range argv {
		argsT.RawSetInt(i+1, lua.LString(string(a)))
	}
	l.Push(fn)
	l.Push(keysT)
	l.Push(argsT)
	if err := l.PCall(2, 1, nil); err != nil {
		if readOnly && strings.Contains(luaErrText(err), "Write commands") {
			return proto.NewError("ERR Can not execute a script with write flag using *_ro command.")
		}
		return proto.NewError(formatLuaRuntimeError(err, luaSHA1(lib.script)))
	}
	return luaToRESP(l, l.Get(-1), state.respVersion)
}
