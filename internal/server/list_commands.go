package server

import (
	"errors"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// handleLPUSH 实现 LPUSH 命令
func (h *Handler) handleLPUSH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'LPUSH' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	values := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		values[i-1] = string(args[i])
	}
	count, err := h.Db.LPush(key, values...)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	h.markDirtyKeys(state, key)
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleRPUSH 实现 RPUSH 命令
func (h *Handler) handleRPUSH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'RPUSH' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	values := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		values[i-1] = string(args[i])
	}
	count, err := h.Db.RPush(key, values...)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	h.markDirtyKeys(state, key)
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleLPOP 实现 LPOP 命令（LS-09：count 参数；LS-03：空串元素回空 bulk）
func (h *Handler) handleLPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'LPOP' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	// 无 count 参数：单元素 bulk 回复。
	if len(args) == 1 {
		value, ok, err := h.Db.LPop(key)
		if err != nil {
			if errors.Is(err, store.ErrWrongType) {
				return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
			}
			return wrapLogError(err)
		}
		if !ok {
			return h.nilBulkOrNull(state)
		}
		h.markDirtyKeys(state, key)
		return proto.NewBulkString([]byte(value))
	}
	// 带可选 count：LPOP key [count]
	if len(args) > 2 {
		return proto.NewError("ERR wrong number of arguments for 'LPOP' command")
	}
	count, cErr := strconv.ParseInt(string(args[1]), 10, 64)
	if cErr != nil || count < 0 {
		return proto.NewError("ERR value is out of range, must be positive")
	}
	values, err := h.Db.LPopCount(key, count)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(values) == 0 {
		if count == 0 {
			exists, existsErr := h.Db.Exists(key)
			if existsErr != nil {
				return wrapStoreError(existsErr)
			}
			if exists {
				return &proto.Array{Args: [][]byte{}}
			}
		}
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	results := make([][]byte, len(values))
	for i, v := range values {
		results[i] = []byte(v)
	}
	return &proto.Array{Args: results}
}

// handleRPOP 实现 RPOP 命令（LS-09：count 参数；LS-03：空串元素回空 bulk）
func (h *Handler) handleRPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'RPOP' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	if len(args) == 1 {
		value, ok, err := h.Db.RPop(key)
		if err != nil {
			if errors.Is(err, store.ErrWrongType) {
				return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
			}
			return wrapLogError(err)
		}
		if !ok {
			return h.nilBulkOrNull(state)
		}
		h.markDirtyKeys(state, key)
		return proto.NewBulkString([]byte(value))
	}
	if len(args) > 2 {
		return proto.NewError("ERR wrong number of arguments for 'RPOP' command")
	}
	count, cErr := strconv.ParseInt(string(args[1]), 10, 64)
	if cErr != nil || count < 0 {
		return proto.NewError("ERR value is out of range, must be positive")
	}
	values, err := h.Db.RPopCount(key, count)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(values) == 0 {
		if count == 0 {
			exists, existsErr := h.Db.Exists(key)
			if existsErr != nil {
				return wrapStoreError(existsErr)
			}
			if exists {
				return &proto.Array{Args: [][]byte{}}
			}
		}
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	results := make([][]byte, len(values))
	for i, v := range values {
		results[i] = []byte(v)
	}
	return &proto.Array{Args: results}
}

// handleLLEN 实现 LLEN 命令
func (h *Handler) handleLLEN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'LLEN' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	length, err := h.Db.LLen(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if length == 0 {
		if exists, err := h.Db.Exists(key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	// #nosec G115 - length is bounded by practical data size limits
	return proto.NewInteger(int64(length))
}

// handleLINDEX 实现 LINDEX 命令
func (h *Handler) handleLINDEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'LINDEX' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	index, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	value, found, err := h.Db.LIndex(key, index)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if !found {
		h.recordKeyspaceMiss()
		return h.nilBulkOrNull(state)
	}
	h.recordKeyspaceHit()
	return proto.NewBulkString([]byte(value))
}

// handleLRANGE 实现 LRANGE 命令
func (h *Handler) handleLRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'LRANGE' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	start, err1 := strconv.ParseInt(string(args[1]), 10, 64)
	stop, err2 := strconv.ParseInt(string(args[2]), 10, 64)
	if err1 != nil || err2 != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	values, err := h.Db.LRange(key, start, stop)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(values) == 0 {
		// 空结果可能是 key 不存在或范围为空，尝试用 Exists 区分
		if exists, err := h.Db.Exists(key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	results := make([][]byte, len(values))
	for i, v := range values {
		results[i] = []byte(v)
	}
	return &proto.Array{Args: results}
}

// handleLSET 实现 LSET 命令
func (h *Handler) handleLSET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'LSET' command")
	}
	key, value := string(args[0]), string(args[2])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	index, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	h.markDirtyKeys(state, key)
	if err := h.Db.LSet(key, index, value); err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapStoreError(err)
	}
	return proto.OK
}

// handleLTRIM 实现 LTRIM 命令
func (h *Handler) handleLTRIM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'LTRIM' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	start, err1 := strconv.ParseInt(string(args[1]), 10, 64)
	stop, err2 := strconv.ParseInt(string(args[2]), 10, 64)
	if err1 != nil || err2 != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	h.markDirtyKeys(state, key)
	if err := h.Db.LTrim(key, start, stop); err != nil {
		return wrapStoreError(err)
	}
	return proto.OK
}

// handleLINSERT 实现 LINSERT 命令
func (h *Handler) handleLINSERT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'LINSERT' command")
	}
	key, pivot, value := string(args[0]), string(args[2]), string(args[3])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	where := strings.ToUpper(string(args[1]))
	if where != "BEFORE" && where != "AFTER" {
		return proto.NewError("ERR syntax error")
	}
	count, err := h.Db.LInsert(
		key,
		where,
		pivot,
		value,
	)
	if err != nil {
		return wrapStoreError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleLPOS 实现 LPOS 命令（LS-10：负 rank 尾起匹配计数、COUNT 0=全量、
// 有 COUNT 回数组/无 COUNT 回单值、参数校验文案对齐 Redis 8.2.1）。
func (h *Handler) handleLPOS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'LPOS' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	element := string(args[1])
	rank := int64(0)
	count := int64(0)
	maxlen := int64(0)
	countSpecified := false

	// 解析可选参数
	i := 2
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		if i+1 >= len(args) {
			return proto.NewError("ERR syntax error")
		}
		switch opt {
		case "RANK":
			r, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if r == 0 {
				return proto.NewError("ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list")
			}
			rank = r
		case "COUNT":
			c, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if c < 0 {
				return proto.NewError("ERR COUNT can't be negative")
			}
			count = c
			countSpecified = true
		case "MAXLEN":
			m, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if m < 0 {
				return proto.NewError("ERR MAXLEN can't be negative")
			}
			maxlen = m
		default:
			return proto.NewError("ERR syntax error")
		}
		i += 2
	}

	h.recordKeyspaceLookup(key)
	positions, err := h.Db.LPos(store.LPosOptions{
		Key:            key,
		Element:        element,
		Rank:           rank,
		Count:          count,
		Maxlen:         maxlen,
		CountSpecified: countSpecified,
	})
	if err != nil {
		return wrapStoreError(err)
	}

	if !countSpecified {
		// 单值形态：无匹配 → nil
		if len(positions) == 0 {
			return h.nilBulkOrNull(state)
		}
		return proto.NewInteger(positions[0])
	}

	// 数组形态：COUNT 0 = 全量；缺失键返回空数组（8.2.1 实测）。
	// 元素是整数（RESP :n），不是 bulk string。
	elems := make([]proto.RESP, len(positions))
	for j, pos := range positions {
		elems[j] = proto.NewInteger(pos)
	}
	return &proto.NestedArray{Elems: elems}
}

// handleLREM 实现 LREM 命令
func (h *Handler) handleLREM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'LREM' command")
	}
	key, value := string(args[0]), string(args[2])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	count, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	removed, err := h.Db.LRem(key, count, value)
	if err != nil {
		return wrapStoreError(err)
	}
	if removed > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(int64(removed))
}

// handleRPOPLPUSH 实现 RPOPLPUSH 命令
func (h *Handler) handleRPOPLPUSH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'RPOPLPUSH' command")
	}
	source, destination := string(args[0]), string(args[1])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{source, destination}); resp != nil {
		return resp
	}
	value, moved, err := h.Db.RPopLPush(source, destination)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if !moved {
		return h.nilBulkOrNull(state)
	}
	h.markDirtyKeys(state, source, destination)
	return proto.NewBulkString([]byte(value))
}

// handleLMOVE 实现 LMOVE 命令
func (h *Handler) handleLMOVE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'LMOVE' command")
	}
	source := string(args[0])
	destination := string(args[1])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{source, destination}); resp != nil {
		return resp
	}
	sourceDirection := strings.ToUpper(string(args[2]))
	destinationDirection := strings.ToUpper(string(args[3]))
	value, moved, err := h.Db.LMove(
		source,
		destination,
		sourceDirection,
		destinationDirection,
	)
	if err != nil {
		return wrapStoreError(err)
	}
	if !moved {
		return h.nilBulkOrNull(state)
	}
	h.markDirtyKeys(state, source, destination)
	return proto.NewBulkString([]byte(value))
}

// handleBLMOVE 实现 BLMOVE 命令
func (h *Handler) handleBLMOVE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 5 {
		return proto.NewError("ERR wrong number of arguments for 'BLMOVE' command")
	}
	source := string(args[0])
	destination := string(args[1])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{source, destination}); resp != nil {
		return resp
	}
	sourceDirection := strings.ToUpper(string(args[2]))
	destinationDirection := strings.ToUpper(string(args[3]))
	timeoutMs, errResp, ok := parseBlockTimeoutSeconds(args[4])
	if !ok {
		return errResp
	}
	state.blocking.Store(true)
	value, moved, err := h.Db.BLMoveBlocking(state.blockCtx(), store.BLMoveBlockingOptions{
		Source:               source,
		Destination:          destination,
		SourceDirection:      sourceDirection,
		DestinationDirection: destinationDirection,
		TimeoutMs:            timeoutMs,
	})
	state.blocking.Store(false)
	if err != nil {
		return wrapStoreError(err)
	}
	if !moved {
		return h.nilBulkOrNull(state)
	}
	h.markDirtyKeys(state, source, destination)
	return proto.NewBulkString([]byte(value))
}

// handleLPUSHX 实现 LPUSHX 命令
func (h *Handler) handleLPUSHX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'LPUSHX' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	values := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		values[i-1] = string(args[i])
	}
	count, err := h.Db.LPUSHX(key, values...)
	if err != nil {
		return wrapStoreError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleRPUSHX 实现 RPUSHX 命令
func (h *Handler) handleRPUSHX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'RPUSHX' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	values := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		values[i-1] = string(args[i])
	}
	count, err := h.Db.RPUSHX(key, values...)
	if err != nil {
		return wrapStoreError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleBLPOP 实现 BLPOP 命令
func (h *Handler) handleBLPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'BLPOP' command")
	}
	keys := make([]string, len(args)-1)
	for i := range len(args) - 1 {
		keys[i] = string(args[i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	timeoutMs, errResp, ok := parseBlockTimeoutSeconds(args[len(args)-1])
	if !ok {
		return errResp
	}
	state.blocking.Store(true)
	key, value, err := h.Db.BLPOPBlocking(state.blockCtx(), keys, timeoutMs)
	state.blocking.Store(false)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if key == "" {
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	return &proto.Array{Args: [][]byte{[]byte(key), []byte(value)}}
}

// handleBRPOP 实现 BRPOP 命令
func (h *Handler) handleBRPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'BRPOP' command")
	}
	keys := make([]string, len(args)-1)
	for i := range len(args) - 1 {
		keys[i] = string(args[i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	timeoutMs, errResp, ok := parseBlockTimeoutSeconds(args[len(args)-1])
	if !ok {
		return errResp
	}
	state.blocking.Store(true)
	key, value, err := h.Db.BRPOPBlocking(state.blockCtx(), keys, timeoutMs)
	state.blocking.Store(false)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if key == "" {
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	return &proto.Array{Args: [][]byte{[]byte(key), []byte(value)}}
}

// handleBLMPOP 实现 BLMPOP 命令（Redis 7+）：阻塞式从多个 list 弹出。
// BLMPOP timeout numkeys key [key ...] LEFT|RIGHT [COUNT count]
func (h *Handler) handleBLMPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'BLMPOP' command")
	}
	timeoutMs, tResp, tOk := parseBlockTimeoutSeconds(args[0])
	if !tOk {
		return tResp
	}
	numKeys, kErr := strconv.Atoi(string(args[1]))
	if kErr != nil || numKeys < 1 || 2+numKeys >= len(args) {
		return proto.NewError("ERR syntax error")
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[2+i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	direction := strings.ToUpper(string(args[2+numKeys]))
	if direction != "LEFT" && direction != "RIGHT" {
		return proto.NewError("ERR syntax error")
	}
	count := 1
	if len(args) > 3+numKeys {
		if len(args) < 5+numKeys || !strings.EqualFold(string(args[3+numKeys]), "COUNT") {
			return proto.NewError("ERR syntax error")
		}
		c, cErr := strconv.Atoi(string(args[4+numKeys]))
		if cErr != nil {
			return proto.NewError("ERR value is out of range, must be positive")
		}
		if c < 1 {
			return proto.NewError("ERR count should be greater than 0")
		}
		if len(args) > 5+numKeys {
			return proto.NewError("ERR syntax error")
		}
		count = c
	}
	state.blocking.Store(true)
	key, values, err := h.Db.BLMPopBlocking(state.blockCtx(), store.BLMPopBlockingOptions{
		Keys:      keys,
		FromLeft:  direction == "LEFT",
		Count:     count,
		TimeoutMs: timeoutMs,
	})
	state.blocking.Store(false)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return h.nilArrayOrNull(state)
	}
	if key == "" || len(values) == 0 {
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	// Redis 8 wire shape: [key, [v1, v2, ...]]
	elemArgs := make([][]byte, 0, len(values))
	for _, v := range values {
		elemArgs = append(elemArgs, []byte(v))
	}
	return &proto.NestedArray{Elems: []proto.RESP{
		proto.NewBulkString([]byte(key)),
		&proto.Array{Args: elemArgs},
	}}
}

// handleBRPOPLPUSH 实现 BRPOPLPUSH 命令
func (h *Handler) handleBRPOPLPUSH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'BRPOPLPUSH' command")
	}
	source, destination := string(args[0]), string(args[1])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{source, destination}); resp != nil {
		return resp
	}
	timeoutMs, errResp, ok := parseBlockTimeoutSeconds(args[2])
	if !ok {
		return errResp
	}
	state.blocking.Store(true)
	value, err := h.Db.BRPOPLPUSHBlocking(
		state.blockCtx(),
		source,
		destination,
		timeoutMs,
	)
	state.blocking.Store(false)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if value == "" {
		return h.nilBulkOrNull(state)
	}
	h.markDirtyKeys(state, source, destination)
	return proto.NewBulkString([]byte(value))
}

// handleLMPOP 实现 LMPOP 命令
func (h *Handler) handleLMPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'LMPOP' command")
	}
	numKeys, kErr := strconv.Atoi(string(args[0]))
	if kErr != nil || numKeys < 1 || 1+numKeys+1 > len(args) {
		return proto.NewError("ERR syntax error")
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[1+i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	modifier := strings.ToUpper(string(args[1+numKeys]))
	if modifier != "LEFT" && modifier != "RIGHT" {
		return proto.NewError("ERR syntax error")
	}
	count := 1
	if len(args) > 2+numKeys {
		if len(args) < 4+numKeys || !strings.EqualFold(string(args[2+numKeys]), "COUNT") {
			return proto.NewError("ERR syntax error")
		}
		c, cErr := strconv.Atoi(string(args[3+numKeys]))
		if cErr != nil {
			return proto.NewError("ERR value is out of range, must be positive")
		}
		if c < 1 {
			return proto.NewError("ERR count should be greater than 0")
		}
		if len(args) > 4+numKeys {
			return proto.NewError("ERR syntax error")
		}
		count = c
	}
	key, elements, err := h.Db.LMPop(keys, modifier, count)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if key == "" || len(elements) == 0 {
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	elemArgs := make([][]byte, len(elements))
	for i, e := range elements {
		elemArgs[i] = []byte(e)
	}
	return &proto.NestedArray{
		Elems: []proto.RESP{
			proto.NewBulkString([]byte(key)),
			&proto.Array{Args: elemArgs},
		},
	}
}
