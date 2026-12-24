package server

import (
	"cmp"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// handleUNLINK 实现 UNLINK 命令（异步删除，语义等同 DEL 但立即返回）
func (h *Handler) handleUNLINK(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'unlink' command")
	}
	keys := make([]string, len(args))
	for i, arg := range args {
		keys[i] = string(arg)
	}
	// 检查集群重定向
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	count := int64(0)
	deletedKeys := make([]string, 0, len(keys))
	for _, arg := range args {
		key := string(arg)
		deleted, err := h.Db.Del(key)
		if err != nil {
			return wrapStoreError(err)
		}
		count += deleted
		if deleted > 0 {
			deletedKeys = append(deletedKeys, key)
		}
	}
	// T-14：仅对真正删除的键标脏（DEL/UNLINK 不存在的键为 no-op，
	// 不得使其他连接 WATCH abort）。
	h.markDirtyKeys(state, deletedKeys...)
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(count)
}

// handleDEL 实现 DEL 命令
func (h *Handler) handleDEL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'del' command")
	}
	keys := make([]string, len(args))
	for i, arg := range args {
		keys[i] = string(arg)
	}
	// 检查集群重定向
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	count := int64(0)
	deletedKeys := make([]string, 0, len(keys))
	for _, arg := range args {
		key := string(arg)
		deleted, err := h.Db.Del(key)
		if err != nil {
			return wrapStoreError(err)
		}
		count += deleted
		if deleted > 0 {
			deletedKeys = append(deletedKeys, key)
		}
	}
	// T-14：仅对真正删除的键标脏（DEL/UNLINK 不存在的键为 no-op，
	// 不得使其他连接 WATCH abort）。
	h.markDirtyKeys(state, deletedKeys...)
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(count)
}

// handleEXISTS 实现 EXISTS 命令
func (h *Handler) handleEXISTS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'exists' command")
	}
	keys := make([]string, len(args))
	for i, arg := range args {
		keys[i] = string(arg)
	}
	// 检查集群重定向
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	count := 0
	for _, arg := range args {
		key := string(arg)
		exists, err := h.Db.Exists(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if exists {
			count++
			h.recordKeyspaceHit()
		} else {
			h.recordKeyspaceMiss()
		}
	}
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleTYPE 实现 TYPE 命令
func (h *Handler) handleTYPE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'type' command")
	}
	key := string(args[0])
	// 检查集群重定向
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	keyType, err := h.Db.Type(key)
	if err != nil {
		return proto.NewSimpleString("none")
	}
	if keyType == "none" {
		h.recordKeyspaceMiss()
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewSimpleString(keyType)
}

// handleDUMP 实现 DUMP 命令
func (h *Handler) handleDUMP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'dump' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	data, err := h.Db.Dump(key)
	if err != nil {
		h.recordKeyspaceMiss()
		if state.respVersion == 3 {
			return &proto.Null{}
		}
		return proto.NewBulkString(nil)
	}
	h.recordKeyspaceHit()
	return proto.NewBulkString(data)
}

// handleRESTORE 实现 RESTORE 命令。
// 语法（Redis 8.2）：RESTORE key ttl serialized-value [REPLACE] [ABSTTL]
//
//	[IDLETIME seconds] [FREQ frequency]
//
// 参数错误在键查找与 payload 校验之前报出；ABSTTL 过去时刻 → 恢复后键立即过期
// （最终不存在），BUSYKEY 与 payload 错误仍优先暴露。
func (h *Handler) handleRESTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'restore' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	ttlMS, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if ttlMS < 0 {
		return proto.NewError("ERR Invalid TTL value, must be >= 0")
	}
	replace := false
	absttl := false
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "REPLACE":
			replace = true
		case "ABSTTL":
			absttl = true
		case "IDLETIME":
			i++
			if i >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, parseErr := strconv.ParseInt(string(args[i]), 10, 64)
			if parseErr != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if v < 0 {
				return proto.NewError("ERR Invalid IDLETIME value, must be >= 0")
			}
			// BoltDB 无访问频度/空闲时间追踪：接受并忽略（声明偏差）。
		case "FREQ":
			i++
			if i >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, parseErr := strconv.ParseInt(string(args[i]), 10, 64)
			if parseErr != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if v < 0 || v > 255 {
				return proto.NewError("ERR Invalid FREQ value, must be >= 0 and <= 255")
			}
		default:
			return proto.NewError("ERR syntax error")
		}
	}

	// 计算相对 TTL；ABSTTL 为绝对毫秒时间戳。
	ttl := time.Duration(0)
	past := false
	if absttl {
		now := time.Now().UnixMilli()
		if ttlMS <= now {
			past = true
		} else {
			ttl = time.Duration(ttlMS-now) * time.Millisecond
		}
	} else {
		ttl = time.Duration(ttlMS) * time.Millisecond
	}

	// 必须先成功写入才污染 WATCH；BUSYKEY / payload 错误由 store 报出。
	serializedData := args[2]
	deep := h.restoreDeepValidation(state)
	if err := h.Db.RestoreWithOptions(
		key,
		serializedData,
		ttl,
		replace,
		store.RestoreOptions{DeepValidation: deep},
	); err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	if past {
		// ABSTTL 过去时刻：Redis 恢复成功但键立即过期（对外表现为不存在）。
		// 通过 DEL 达成同一终态（传播帧确定：RESTORE + DEL）。
		if _, err := h.Db.Del(key); err != nil {
			return wrapStoreError(err)
		}
		h.recordExpired()
	}
	return proto.OK
}

// restoreDeepValidation 按 sanitize-dump-payload 配置与当前用户 flag 决定 RESTORE
// 是否做深度完整性校验（对齐 Redis 8.2.1 语义）：
//   - "no"：不做；
//   - "yes"：总是做；
//   - "clients"：带 skip-sanitize-payload flag 的用户跳过，其余做。
func (h *Handler) restoreDeepValidation(state *connState) bool {
	switch h.runtimeConfigValue("sanitize-dump-payload") {
	case "no":
		return false
	case "clients":
		user := h.currentUser(state)
		if user != nil && !user.SanitizePayload {
			return false
		}
		return true
	default:
		return true
	}
}

// maxSupportedDBIndex 是 Redis 默认 databases 数量（0..15 合法）。
const maxSupportedDBIndex = 16

// objectHelpLines 与 Redis 8.2 的 OBJECT HELP 输出一致（SimpleString 数组）。
var objectHelpLines = []string{
	"OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
	"ENCODING <key>",
	"    Return the kind of internal representation used in order to store the value",
	"    associated with a <key>.",
	"FREQ <key>",
	"    Return the access frequency index of the <key>. The returned integer is",
	"    proportional to the logarithm of the recent access frequency of the key.",
	"IDLETIME <key>",
	"    Return the idle time of the <key>, that is the approximated number of",
	"    seconds elapsed since the last access to the key.",
	"REFCOUNT <key>",
	"    Return the number of references of the value associated with the specified",
	"    <key>.",
	"HELP",
	"    Print this help.",
}

// objectLFUError 与 Redis 在未启用 LFU 策略时的 OBJECT FREQ 报错一致。
const objectLFUError = "ERR An LFU maxmemory policy is not selected, access frequency not tracked. " +
	"Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."

// handleOBJECT 实现 OBJECT 命令
func (h *Handler) handleOBJECT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'object' command")
	}
	subcommand := strings.ToUpper(string(args[0]))

	if subcommand == "HELP" {
		elems := make([]proto.RESP, len(objectHelpLines))
		for i, line := range objectHelpLines {
			ss := proto.SimpleString(line)
			elems[i] = &ss
		}
		return &proto.NestedArray{Elems: elems}
	}

	switch subcommand {
	case "REFCOUNT", "ENCODING", "IDLETIME", "FREQ":
		// 各子命令均只接受一个 key 参数（object|<sub> 形式的 arity 文案）。
	default:
		return proto.NewError("ERR unknown subcommand '" + string(args[0]) + "'. Try OBJECT HELP.")
	}
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'object|" +
			strings.ToLower(subcommand) + "' command")
	}
	key := string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}

	nilReply := func() proto.RESP {
		h.recordKeyspaceMiss()
		if state.respVersion == 3 {
			return &proto.Null{}
		}
		return proto.NewBulkString(nil)
	}

	switch subcommand {
	case "REFCOUNT":
		refcount, err := h.Db.ObjectRefCount(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if refcount == 0 {
			return nilReply()
		}
		h.recordKeyspaceHit()
		return proto.NewInteger(refcount)
	case "ENCODING":
		encoding, err := h.Db.ObjectEncoding(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if encoding == "" {
			return nilReply()
		}
		h.recordKeyspaceHit()
		return proto.NewBulkString([]byte(encoding))
	case "IDLETIME":
		// BadgerDB 不维护访问时间，空闲时间恒为 0；不存在的 key 回 nil。
		exists, err := h.Db.Exists(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if !exists {
			return nilReply()
		}
		h.recordKeyspaceHit()
		idletime, err := h.Db.ObjectIdleTime(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(idletime)
	case "FREQ":
		// BoltDB 不支持 LFU：键存在时与 Redis 默认策略一样报错；键不存在回 nil。
		exists, err := h.Db.Exists(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if !exists {
			return nilReply()
		}
		h.recordKeyspaceHit()
		return proto.NewError(objectLFUError)
	}
	return proto.NewError("ERR unknown subcommand '" + string(args[0]) + "'. Try OBJECT HELP.")
}

// EXPIRE 族条件标志（Redis 7+ NX/XX/GT/LT）。
const (
	expireFlagNX = 1 << iota
	expireFlagXX
	expireFlagGT
	expireFlagLT
)

// parseExpireArgs 解析 EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT 的 TTL 与条件选项。
// 文案对齐 Redis 8.2：选项冲突与未知选项在键查找之前报错。
func parseExpireArgs(args [][]byte, cmdName string) (int64, int, proto.RESP) {
	if len(args) < 2 {
		return 0, 0, proto.NewError("ERR wrong number of arguments for '" + cmdName + "' command")
	}
	ttl, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return 0, 0, proto.NewError("ERR value is not an integer or out of range")
	}
	flags := 0
	for _, a := range args[2:] {
		switch strings.ToUpper(string(a)) {
		case "NX":
			flags |= expireFlagNX
		case "XX":
			flags |= expireFlagXX
		case "GT":
			flags |= expireFlagGT
		case "LT":
			flags |= expireFlagLT
		default:
			return 0, 0, proto.NewError("ERR Unsupported option " + string(a))
		}
	}
	if flags&expireFlagNX != 0 && flags&(expireFlagXX|expireFlagGT|expireFlagLT) != 0 {
		return 0, 0, proto.NewError("ERR NX and XX, GT or LT options at the same time are not compatible")
	}
	if flags&expireFlagGT != 0 && flags&expireFlagLT != 0 {
		return 0, 0, proto.NewError("ERR GT and LT options at the same time are not compatible")
	}
	return ttl, flags, nil
}

// expireTargetMs 计算目标过期时刻（毫秒，绝对 Unix 时间）。
// absolute=true 时 ttl 为绝对时间戳（秒或毫秒）；否则为相对量。
// 溢出时返回 "ERR invalid expire time in '<cmd>' command"（Redis 文案）。
func expireTargetMs(
	ttl int64,
	absolute bool,
	milliseconds bool,
	nowMs int64,
	cmdName string,
) (int64, proto.RESP) {
	overflowErr := proto.NewError("ERR invalid expire time in '" + cmdName + "' command")
	if milliseconds {
		if absolute {
			return ttl, nil
		}
		if ttl > 0 && nowMs > math.MaxInt64-ttl {
			return 0, overflowErr
		}
		return nowMs + ttl, nil
	}
	if ttl > math.MaxInt64/1000 || ttl < math.MinInt64/1000 {
		return 0, overflowErr
	}
	ms := ttl * 1000
	if absolute {
		return ms, nil
	}
	if ms > 0 && nowMs > math.MaxInt64-ms {
		return 0, overflowErr
	}
	return nowMs + ms, nil
}

// handleExpireGeneric 是 EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT 的统一实现。
// 语义（Redis 8.2）：
//   - 键不存在：无条件/带条件均回 0（但参数与溢出错误优先）。
//   - NX：仅当键当前无 TTL；XX：仅当有 TTL。
//   - GT：无 TTL 视为无限大 → 恒不设置；否则要求新过期时刻更晚。
//   - LT：无 TTL 视为无限大 → 恒设置；否则要求新过期时刻更早。
//   - 条件通过且目标时刻已过 → 删除键并回 1。
func (h *Handler) handleExpireGeneric(
	state *connState,
	args [][]byte,
	cmdName string,
	absolute bool,
	milliseconds bool,
) proto.RESP {
	ttl, flags, errResp := parseExpireArgs(args, cmdName)
	if errResp != nil {
		return errResp
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	nowMs := time.Now().UnixMilli()
	targetMs, errResp := expireTargetMs(ttl, absolute, milliseconds, nowMs, cmdName)
	if errResp != nil {
		return errResp
	}

	if flags != 0 {
		curPTTL, err := h.Db.PTTL(key)
		if err != nil {
			curPTTL = -2
		}
		if curPTTL == -2 {
			return proto.NewInteger(0)
		}
		curExpiryMs := int64(0)
		if curPTTL >= 0 {
			curExpiryMs = nowMs + curPTTL
		}
		switch {
		case flags&expireFlagNX != 0 && curPTTL != -1:
			return proto.NewInteger(0)
		case flags&expireFlagXX != 0 && curPTTL == -1:
			return proto.NewInteger(0)
		case flags&expireFlagGT != 0 && (curPTTL == -1 || targetMs <= curExpiryMs):
			return proto.NewInteger(0)
		case flags&expireFlagLT != 0 && curPTTL != -1 && targetMs >= curExpiryMs:
			return proto.NewInteger(0)
		}
	}

	var success bool
	var err error
	switch {
	case absolute && milliseconds:
		success, err = h.Db.PExpireAt(key, ttl)
	case absolute:
		success, err = h.Db.ExpireAt(key, ttl)
	case milliseconds:
		success, err = h.Db.PExpire(key, ttl)
	default:
		// #nosec G115 - ttl 秒级实际值远小于 int64 上限（溢出已在 expireTargetMs 拦截）
		success, err = h.Db.Expire(key, int(ttl))
	}
	if err != nil {
		return wrapStoreError(err)
	}
	if success {
		h.markDirtyKeys(state, key)
	}
	if success && targetMs <= nowMs {
		h.recordExpired()
	}
	return proto.NewInteger(int64(boolToInt(success)))
}

// handleEXPIRE 实现 EXPIRE 命令（秒，相对）
func (h *Handler) handleEXPIRE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleExpireGeneric(state, args, "expire", false, false)
}

// handleEXPIREAT 实现 EXPIREAT 命令（秒，绝对）
func (h *Handler) handleEXPIREAT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleExpireGeneric(state, args, "expireat", true, false)
}

// handlePEXPIRE 实现 PEXPIRE 命令（毫秒，相对）
func (h *Handler) handlePEXPIRE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleExpireGeneric(state, args, "pexpire", false, true)
}

// handlePEXPIREAT 实现 PEXPIREAT 命令（毫秒，绝对）
func (h *Handler) handlePEXPIREAT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleExpireGeneric(state, args, "pexpireat", true, true)
}

// handleTTL 实现 TTL 命令
func (h *Handler) handleTTL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'ttl' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	ttl, err := h.Db.TTL(key)
	if err != nil {
		return proto.NewInteger(-2)
	}
	if ttl == -2 {
		h.recordKeyspaceMiss()
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(ttl)
}

// handlePTTL 实现 PTTL 命令
func (h *Handler) handlePTTL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'pttl' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	pttl, err := h.Db.PTTL(key)
	if err != nil {
		return proto.NewInteger(-2)
	}
	if pttl == -2 {
		h.recordKeyspaceMiss()
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(pttl)
}

// handleEXPIRETIME 实现 EXPIRETIME 命令
func (h *Handler) handleEXPIRETIME(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleExpireTime(state, args, remoteAddr)
}

// handlePEXPIRETIME 实现 PEXPIRETIME 命令
func (h *Handler) handlePEXPIRETIME(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handlePExpireTime(state, args, remoteAddr)
}

// handlePERSIST 实现 PERSIST 命令
func (h *Handler) handlePERSIST(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'persist' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	success, err := h.Db.Persist(key)
	if err != nil {
		return wrapStoreError(err)
	}
	if success {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(int64(boolToInt(success)))
}

// handleRENAME 实现 RENAME 命令
func (h *Handler) handleRENAME(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'rename' command")
	}
	key, newKey := string(args[0]), string(args[1])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{key, newKey}); resp != nil {
		return resp
	}
	h.markDirtyKeys(state, key, newKey)
	if err := h.Db.Rename(key, newKey); err != nil {
		return wrapStoreError(err)
	}
	return proto.OK
}

// handleRENAMENX 实现 RENAMENX 命令
func (h *Handler) handleRENAMENX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'renamenx' command")
	}
	key, newKey := string(args[0]), string(args[1])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{key, newKey}); resp != nil {
		return resp
	}
	success, err := h.Db.RenameNX(key, newKey)
	if err != nil {
		return wrapStoreError(err)
	}
	if success {
		h.markDirtyKeys(state, key, newKey)
	}
	return proto.NewInteger(int64(boolToInt(success)))
}

// handleCOPY 实现 COPY 命令
func (h *Handler) handleCOPY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'copy' command")
	}
	srcKey := string(args[0])
	dstKey := string(args[1])
	// Redis 在键查找之前先拒绝同源/异名冲突（键不存在同样报错）。
	if srcKey == dstKey {
		return proto.NewError("ERR source and destination objects are the same")
	}
	if resp := h.checkAndHandleMultiKeyRedirect([]string{srcKey, dstKey}); resp != nil {
		return resp
	}
	replace := false
	i := 2
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "REPLACE":
			replace = true
			i++
		case "DB":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			dbNum, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			// BoltDB 单数据库：DB 0 合法（默认库），越界回 Redis 文案；
			// 1..15 在单库下等价于默认库（无第 2 个库可复制），按 Redis
			// 语义仍视为合法索引返回成功但不跨库。
			if dbNum < 0 || dbNum >= maxSupportedDBIndex {
				return proto.NewError("ERR DB index is out of range")
			}
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	// 获取源键类型
	srcType, err := h.Db.Type(srcKey)
	if err != nil {
		return wrapStoreError(err)
	}
	if srcType == "none" {
		h.recordKeyspaceMiss()
		return proto.NewInteger(0) // 源键不存在
	}
	h.recordKeyspaceHit()
	// 检查目标键是否存在
	dstExists, err := h.Db.Exists(dstKey)
	if err != nil {
		return wrapStoreError(err)
	}
	if dstExists && !replace {
		return proto.NewInteger(0) // 目标存在且不替换
	}
	h.markDirtyKeys(state, srcKey, dstKey)
	// 根据类型复制
	var copied bool
	switch srcType {
	case "string":
		val, err := h.Db.Get(srcKey)
		if err == nil {
			err = h.Db.Set(dstKey, val)
		}
		copied = err == nil
	case "list":
		copied = h.copyList(srcKey, dstKey)
	case "hash":
		copied = h.copyHash(srcKey, dstKey)
	case "set":
		copied = h.copySet(srcKey, dstKey)
	case "zset":
		copied = h.copySortedSet(srcKey, dstKey)
	case "json":
		copied = h.copyJSON(srcKey, dstKey)
	case "stream":
		copied = h.copyStream(srcKey, dstKey)
	case "hyperloglog":
		copied = h.copyHLL(srcKey, dstKey)
	case "TIMESERIES":
		copied = h.copyTimeSeries(srcKey, dstKey)
	default:
		return proto.NewError("ERR unknown type")
	}
	if !copied {
		return proto.NewError("ERR copy failed")
	}
	// Preserve source key's TTL on the destination (Redis compat).
	// Use PTTL/PExpire to keep millisecond precision; TTL (seconds) truncates sub-second TTLs
	// (e.g. PEXPIRE 500ms → TTL=0 → Expire 0 would delete the key).
	srcPTTL, ttlErr := h.Db.PTTL(srcKey)
	if ttlErr == nil && srcPTTL > 0 {
		_, _ = h.Db.PExpire(dstKey, srcPTTL)
	}
	return proto.NewInteger(1)
}

// handleSWAPDB 实现 SWAPDB 命令
func (h *Handler) handleSWAPDB(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'swapdb' command")
	}
	// 参数校验文案与 Redis 一致（first/second 位置区分）。
	first, err := strconv.ParseInt(string(args[0]), 10, 64)
	if err != nil {
		return proto.NewError("ERR invalid first DB index")
	}
	second, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR invalid second DB index")
	}
	if first < 0 || first >= maxSupportedDBIndex || second < 0 || second >= maxSupportedDBIndex {
		return proto.NewError("ERR DB index is out of range")
	}
	// BoltDB 是单数据库实现，SWAPDB 是空操作
	return proto.NewSimpleString("OK")
}

// handleTOUCH 实现 TOUCH 命令
func (h *Handler) handleTOUCH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'touch' command")
	}
	count := int64(0)
	for _, arg := range args {
		key := string(arg)
		if resp := h.checkAndHandleRedirect(state, key); resp != nil {
			return resp
		}
		exists, err := h.Db.Exists(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if exists {
			count++
			h.recordKeyspaceHit()
		} else {
			h.recordKeyspaceMiss()
		}
	}
	return proto.NewInteger(count)
}

// handleSHUTDOWN 实现 SHUTDOWN 命令
// SHUTDOWN [NOSAVE|SAVE] [NOW|FORCE|ABORT]
// 触发优雅关闭：通过 OnShutdown 钩子（main 注入的 cancel()）让
// ServeTCP 返回，随后 main 执行 replMgr.Stop → handler.Shutdown →
// backupMgr.Wait → db.Close 的完整关闭序列。数据本身由 BadgerDB
// 持久化，SAVE/NOSAVE 不改变行为（无独立 RDB 快照需要落盘）。
func (h *Handler) handleSHUTDOWN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// 参数校验：可选 [NOSAVE|SAVE]，Redis 7+ 追加 [NOW|FORCE|ABORT]
	for _, arg := range args {
		opt := strings.ToUpper(string(arg))
		switch opt {
		case "NOSAVE", "SAVE", "NOW", "FORCE", "ABORT":
			// 接受的选项（语义等价：触发优雅关闭）
		default:
			return proto.NewError("ERR Unknown option " + opt)
		}
	}
	logger.Logger.Warn().Str("remote_addr", remoteAddr).Msg("SHUTDOWN command received, initiating graceful shutdown")
	if h.OnShutdown != nil {
		// 触发关闭序列。注意不能在当前连接 goroutine 里直接等待
		// handler.Shutdown()（wg.Wait 会等自己），而是通过 cancel()
		// 让 ServeTCP 返回，由 main 主流程执行关闭序列。
		h.OnShutdown()
	}
	return proto.OK
}

// handleKEYS 实现 KEYS 命令
func (h *Handler) handleKEYS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'keys' command")
	}
	pattern := string(args[0])
	if resp := h.checkAndHandleRedirect(state, pattern); resp != nil {
		return resp
	}
	keys, err := h.Db.Keys(pattern)
	if err != nil {
		return wrapStoreError(err)
	}
	if len(keys) == 0 {
		h.recordKeyspaceMiss()
	} else {
		h.recordKeyspaceHit()
	}
	results := make([][]byte, len(keys))
	for i, k := range keys {
		results[i] = []byte(k)
	}
	return &proto.Array{Args: results}
}

// handleSCAN 实现 SCAN 命令
func (h *Handler) handleSCAN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'scan' command")
	}
	cursor, err := strconv.ParseUint(string(args[0]), 10, 64)
	if err != nil {
		return proto.NewError("ERR invalid cursor")
	}
	pattern := "*"
	count := 10
	typeFilter := ""
	for i := 1; i < len(args); i++ {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "MATCH":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			pattern = string(args[i+1])
			i++
		case "COUNT":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			n, err := strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if n <= 0 {
				return proto.NewError("ERR syntax error")
			}
			count = n
			i++
		case "TYPE":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			typeFilter = string(args[i+1])
			i++
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	result, err := h.Db.ScanWithType(cursor, pattern, typeFilter, count)
	if err != nil {
		return wrapStoreError(err)
	}
	if len(result.Keys) == 0 {
		if cursor == 0 {
			h.recordKeyspaceMiss()
		} else {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	// 返回嵌套数组格式: [cursor, [key1, key2, ...]]
	return proto.NewScanResponse(result.Cursor, result.Keys)
}

// handleRANDOMKEY 实现 RANDOMKEY 命令
func (h *Handler) handleRANDOMKEY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 0 {
		return proto.NewError("ERR wrong number of arguments for 'randomkey' command")
	}
	key, err := h.Db.RandomKey()
	if err != nil || key == "" {
		h.recordKeyspaceMiss()
		if state.respVersion == 3 {
			return &proto.Null{}
		}
		return proto.NewBulkString(nil)
	}
	h.recordKeyspaceHit()
	return proto.NewBulkString([]byte(key))

	// List命令
}

// handleSORT_RO 实现 SORT_RO 命令（只读变体，禁止 STORE 选项）。
func (h *Handler) handleSORT_RO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'sort_ro' command")
	}
	for _, a := range args[1:] {
		if strings.EqualFold(string(a), "STORE") {
			return proto.NewError("ERR syntax error")
		}
	}
	return h.handleSORT(state, args, remoteAddr)
}

type sortCommandOptions struct {
	key         string
	offset      int64
	count       int64
	asc         bool
	alpha       bool
	destKey     string
	byPattern   string
	getPatterns []string
}

var errSortScore = proto.NewError("ERR One or more scores can't be converted into double")
var errSortSyntax = proto.NewError("ERR syntax error")
var errSortInt = proto.NewError("ERR value is not an integer or out of range")

// sortPatternParts 拆分 SORT BY/GET 模式为目标键与可选 hash 字段
// （"obj_*->name" → ("obj_", "name", true)；"#" / 无 "->" 原样返回）。
func sortPatternParts(pattern string) (keyPart string, field string, isHash bool) {
	if before, after, ok := strings.Cut(pattern, "->"); ok {
		return before, after, true
	}
	return pattern, "", false
}

// sortApplyPattern 把模式中的首个 * 替换为元素值。
func sortApplyPattern(pattern, elem string) string {
	return strings.Replace(pattern, "*", elem, 1)
}

// parseSortCommandOptions parses SORT options after the key.
func parseSortCommandOptions(args [][]byte) (sortCommandOptions, proto.RESP) {
	opts := sortCommandOptions{
		key:         string(args[0]),
		count:       -1,
		asc:         true,
		getPatterns: []string{},
	}
	i := 1
	for i < len(args) {
		switch strings.ToUpper(string(args[i])) {
		case "BY":
			if i+1 >= len(args) {
				return opts, errSortSyntax
			}
			opts.byPattern = string(args[i+1])
			i += 2
		case "LIMIT":
			if i+2 >= len(args) {
				return opts, errSortSyntax
			}
			offset, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return opts, errSortInt
			}
			count, err := strconv.ParseInt(string(args[i+2]), 10, 64)
			if err != nil {
				return opts, errSortInt
			}
			opts.offset = offset
			opts.count = count
			i += 3
		case "GET":
			if i+1 >= len(args) {
				return opts, errSortSyntax
			}
			opts.getPatterns = append(opts.getPatterns, string(args[i+1]))
			i += 2
		case "ASC":
			opts.asc = true
			i++
		case "DESC":
			opts.asc = false
			i++
		case "ALPHA":
			opts.alpha = true
			i++
		case "STORE":
			if i+1 >= len(args) {
				return opts, errSortSyntax
			}
			opts.destKey = string(args[i+1])
			i += 2
		default:
			return opts, errSortSyntax
		}
	}
	return opts, nil
}

// sortElementScore 解析元素（或其 BY 权重）为 double。
// 返回 ok=false 表示无法转换（Redis: One or more scores can't be converted）。
func sortElementScore(v string) (float64, bool) {
	f, err := strconv.ParseFloat(v, 64)
	return f, err == nil
}

// sortWeightFor 解析 SORT BY 指向的外部权重键（数值模式）。
// 模式含 "->" → 读 hash 字段；否则读 string；"#" → 元素自身。
// 键/字段缺失与空串 → 0（Redis 实测）；非空且不可转 double → 报错。
func (h *Handler) sortWeightFor(byPattern, elem string) (float64, proto.RESP) {
	if byPattern == "#" {
		if f, ok := sortElementScore(elem); ok {
			return f, nil
		}
		return 0, errSortScore
	}
	keyPart, field, isHash := sortPatternParts(byPattern)
	target := sortApplyPattern(keyPart, elem)
	if isHash {
		val, err := h.Db.HGet(target, field)
		if err != nil || len(val) == 0 {
			h.recordKeyspaceMiss()
			return 0, nil
		}
		h.recordKeyspaceHit()
		if f, ok := sortElementScore(string(val)); ok {
			return f, nil
		}
		return 0, errSortScore
	}
	str, err := h.Db.Get(target)
	if err != nil || str == "" {
		h.recordKeyspaceMiss()
		return 0, nil
	}
	h.recordKeyspaceHit()
	if f, ok := sortElementScore(str); ok {
		return f, nil
	}
	return 0, errSortScore
}

// sortAlphaWeightFor 解析 SORT BY 的字符串权重（ALPHA 模式）。
// 缺失 → 空串（Redis：NULL 权重按空串参与字典序，平手保持原序）。
func (h *Handler) sortAlphaWeightFor(byPattern, elem string) string {
	if byPattern == "#" {
		return elem
	}
	keyPart, field, isHash := sortPatternParts(byPattern)
	target := sortApplyPattern(keyPart, elem)
	if isHash {
		val, err := h.Db.HGet(target, field)
		if err != nil {
			h.recordKeyspaceMiss()
			return ""
		}
		h.recordKeyspaceHit()
		return string(val)
	}
	str, err := h.Db.Get(target)
	if err != nil {
		h.recordKeyspaceMiss()
		return ""
	}
	h.recordKeyspaceHit()
	return str
}

// sortGetValueFor 解析 SORT GET 指向的外部值（缺失 → RESP nil）。
func (h *Handler) sortGetValueFor(pattern, elem string) ([]byte, error) {
	if pattern == "#" {
		return []byte(elem), nil
	}
	keyPart, field, isHash := sortPatternParts(pattern)
	target := sortApplyPattern(keyPart, elem)
	if isHash {
		val, err := h.Db.HGet(target, field)
		if err != nil || len(val) == 0 {
			h.recordKeyspaceMiss()
			return nil, nil
		}
		h.recordKeyspaceHit()
		return val, nil
	}
	str, err := h.Db.Get(target)
	if err != nil {
		h.recordKeyspaceMiss()
		return nil, nil
	}
	h.recordKeyspaceHit()
	return []byte(str), nil
}

// applySortCommand 实现 Redis SORT 的完整排序/窗口/取值流水线。
// 顺序（实测 Redis 8.2）：
//  1. 计算全部元素的排序键（BY 权重或元素自身），数值转换失败即报错——
//     即使元素落在 LIMIT 窗口之外；
//  2. 稳定排序：数值模式按 score，平手按元素字典序；ALPHA 按字符串，平手保持原序；
//  3. DESC 为比较器整体反转（数值平手的字典序同样反转）；
//  4. BY 模式不含 "*" → dontsort：不做任何排序与权重查找，DESC 仅反转源序；
//  5. LIMIT 在排序之后应用（offset<0 → 0，count<0 → 不限）；
//  6. GET 展开（每元素按模式顺序交错），最后 STORE/回复。
func (h *Handler) applySortCommand(
	state *connState,
	opts sortCommandOptions,
	values []string,
) proto.RESP {
	dontSort := opts.byPattern != "" && !strings.Contains(opts.byPattern, "*")

	type sortItem struct {
		value string
		score float64
		key   string
	}
	items := make([]sortItem, len(values))
	for i, v := range values {
		items[i] = sortItem{value: v}
	}

	if !dontSort {
		if opts.byPattern != "" && !opts.alpha {
			for i := range items {
				w, errResp := h.sortWeightFor(opts.byPattern, items[i].value)
				if errResp != nil {
					return errResp
				}
				items[i].score = w
			}
		} else if opts.byPattern != "" {
			for i := range items {
				items[i].key = h.sortAlphaWeightFor(opts.byPattern, items[i].value)
			}
		} else if opts.alpha {
			for i := range items {
				items[i].key = items[i].value
			}
		} else {
			for i := range items {
				f, ok := sortElementScore(items[i].value)
				if !ok {
					return errSortScore
				}
				items[i].score = f
			}
		}

		if opts.alpha {
			// 字符串比较；平手保持稳定（原序）。
			slices.SortStableFunc(items, func(a, b sortItem) int {
				if opts.asc {
					return cmp.Compare(a.key, b.key)
				}
				return cmp.Compare(b.key, a.key)
			})
		} else {
			// 数值比较；平手按元素字典序（同方向）。
			slices.SortStableFunc(items, func(a, b sortItem) int {
				if c := cmp.Compare(a.score, b.score); c != 0 {
					if opts.asc {
						return c
					}
					return -c
				}
				if opts.asc {
					return cmp.Compare(a.value, b.value)
				}
				return cmp.Compare(b.value, a.value)
			})
		}
	} else if !opts.asc {
		slices.Reverse(items)
	}

	// LIMIT（排序之后）
	offset := max(opts.offset, 0)
	count := opts.count
	if offset >= int64(len(items)) {
		items = items[:0]
	} else {
		end := int64(len(items))
		if count >= 0 && offset+count < end {
			end = offset + count
		}
		items = items[offset:end]
	}

	if len(opts.getPatterns) > 0 {
		// Redis: 多 GET 时输出按元素交错（elem1-getA, elem1-getB, elem2-getA...）。
		results := make([][]byte, 0, len(items)*len(opts.getPatterns))
		for _, it := range items {
			for _, pattern := range opts.getPatterns {
				got, err := h.sortGetValueFor(pattern, it.value)
				if err != nil {
					return wrapStoreError(err)
				}
				results = append(results, got)
			}
		}
		if opts.destKey != "" {
			return h.storeSortedResult(state, opts.destKey, results)
		}
		return makeBulkArrayRESP(state.respVersion, results)
	}

	results := make([][]byte, len(items))
	for i, it := range items {
		results[i] = []byte(it.value)
	}
	if opts.destKey != "" {
		return h.storeSortedResult(state, opts.destKey, results)
	}
	return makeBulkArrayRESP(state.respVersion, results)
}

// makeBulkArrayRESP 构造 bulk 数组；nil 元素在 RESP2 为 $-1、RESP3 为 Null。
func makeBulkArrayRESP(respVersion int, items [][]byte) proto.RESP {
	if respVersion == 3 {
		elems := make([]proto.RESP, len(items))
		for i, b := range items {
			if b == nil {
				elems[i] = &proto.Null{}
				continue
			}
			elems[i] = proto.NewBulkString(b)
		}
		return &proto.NestedArray{Elems: elems}
	}
	return &proto.Array{Args: items}
}

// handleSORT 实现 SORT 命令
func (h *Handler) handleSORT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'sort' command")
	}
	// Defer redirect until STORE target is known — SORT may write to destKey,
	// so both keys must be co-located (Redis CROSSSLOT).
	opts, errResp := parseSortCommandOptions(args)
	if errResp != nil {
		return errResp
	}
	if resp := h.checkAndHandleRedirect(state, opts.key); resp != nil {
		return resp
	}
	if opts.destKey != "" {
		if resp := h.checkAndHandleMultiKeyRedirect([]string{opts.key, opts.destKey}); resp != nil {
			return resp
		}
	}
	// Redis: SORT 仅支持 list/set/zset；string/hash/stream → WRONGTYPE。
	keyType, err := h.Db.Type(opts.key)
	if err != nil {
		return wrapStoreError(err)
	}
	values := []string{}
	switch keyType {
	case "list":
		listValues, err := h.Db.LRange(opts.key, 0, -1)
		if err != nil {
			return wrapStoreError(err)
		}
		values = listValues
	case "set":
		setValues, err := h.Db.SMembers(opts.key)
		if err != nil {
			return wrapStoreError(err)
		}
		values = setValues
	case "zset":
		// Redis SORT 按成员值排序（非 zset score——实测 ZADD z 1 2 2 10 3 9
		// 的结果为成员数值序 2,9,10，而非 score 序 2,10,9）。
		members, err := h.Db.ZRange(opts.key, 0, -1)
		if err != nil {
			return wrapStoreError(err)
		}
		for _, m := range members {
			values = append(values, m.Member)
		}
	case "none":
		// 不存在键：空结果 + STORE 删目标（Redis 实测）
		h.recordKeyspaceMiss()
		if opts.destKey != "" {
			return h.storeSortedResult(state, opts.destKey, [][]byte{})
		}
		return &proto.Array{Args: [][]byte{}}
	default:
		return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
	}
	h.recordKeyspaceHit()
	return h.applySortCommand(
		state,
		opts,
		values,
	)
}

// ==================== AUTH ====================

func (h *Handler) storeSortedResult(state *connState, destKey string, values [][]byte) proto.RESP {
	h.markDirtyKeys(state, destKey)
	// Redis: STORE 无论结果是否为空都先删除目标键（LIMIT 0 0 → 目标被删）。
	if _, err := h.Db.Del(destKey); err != nil {
		return wrapStoreError(err)
	}
	for _, v := range values {
		if _, err := h.Db.RPush(destKey, string(v)); err != nil {
			return wrapStoreError(err)
		}
	}
	// SORT STORE is propagated once via processRequest (full command args).
	// Do not PropagateCommand here — that double-fired and grew offset twice.
	return proto.NewInteger(int64(len(values)))
}
