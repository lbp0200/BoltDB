package server

import (
	"errors"
	"math"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

const wrongTypeErr = "WRONGTYPE Operation against a key holding the wrong kind of value"

func wrongTypeResp() proto.RESP {
	return proto.NewError(wrongTypeErr)
}

// handleLCS 实现 LCS 命令（ST-10：缺失键当空串、IDX 形态对齐 Redis 8.2.1、
// 选项组合/文案、同一快照读取两键）。
func (h *Handler) handleLCS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'lcs' command")
	}
	key1 := string(args[0])
	key2 := string(args[1])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{key1, key2}); resp != nil {
		return resp
	}

	withLen := false
	withIdx := false
	withMatchLen := false
	minMatchLen := int64(0)
	for i := 2; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "LEN":
			withLen = true
		case "IDX":
			withIdx = true
		case "WITHMATCHLEN":
			withMatchLen = true
		case "MINMATCHLEN":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, ok := store.ParseRedisInt64(string(args[i+1]))
			if !ok {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			minMatchLen = v
			i++
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	if withLen && withIdx {
		return proto.NewError("ERR If you want both the length and indexes, please just use IDX.")
	}

	// Redis counts one lookup per key (both-hit +2 / mixed +1hit+1miss /
	// both-miss +2 misses), recorded before the store call.
	h.recordKeyspaceLookup(key1)
	h.recordKeyspaceLookup(key2)

	lcsErrResp := func(err error) proto.RESP {
		if errors.Is(err, store.ErrLCSWrongType) {
			return proto.NewError("ERR The specified keys must contain string values")
		}
		if errors.Is(err, store.ErrLCSInputTooLarge) {
			return proto.NewError("ERR LCS input too large: max 10000 bytes per key")
		}
		return wrapStoreError(err)
	}

	if withLen && !withIdx {
		length, err := h.Db.GetLCSLength(key1, key2)
		if err != nil {
			return lcsErrResp(err)
		}
		return proto.NewInteger(int64(length))
	}

	if withIdx {
		val1, val2, err := h.Db.GetLCSWithValues(key1, key2)
		if err != nil {
			return lcsErrResp(err)
		}
		if minMatchLen > int64(store.MaxLCSInputSize) {
			minMatchLen = int64(store.MaxLCSInputSize)
		}
		matches := store.ComputeLCSMatches(val1, val2, int(minMatchLen))
		matchElems := make([]proto.RESP, len(matches))
		for i, m := range matches {
			pairA := &proto.NestedArray{Elems: []proto.RESP{
				proto.NewInteger(int64(m.StartA)),
				proto.NewInteger(int64(m.EndA)),
			}}
			pairB := &proto.NestedArray{Elems: []proto.RESP{
				proto.NewInteger(int64(m.StartB)),
				proto.NewInteger(int64(m.EndB)),
			}}
			me := []proto.RESP{pairA, pairB}
			if withMatchLen {
				me = append(me, proto.NewInteger(int64(m.MatchLen)))
			}
			matchElems[i] = &proto.NestedArray{Elems: me}
		}
		// Redis IDX 回复：RESP2 为扁平 field/value 数组，RESP3 为 Map。
		elems := []proto.RESP{
			proto.NewBulkString([]byte("matches")),
			&proto.NestedArray{Elems: matchElems},
			proto.NewBulkString([]byte("len")),
			proto.NewInteger(int64(store.LCSLengthOf(val1, val2))),
		}
		if state.respVersion == 3 {
			return &proto.Map{Elems: elems}
		}
		return &proto.NestedArray{Elems: elems}
	}

	lcs, err := h.Db.GetLCS(key1, key2)
	if err != nil {
		return lcsErrResp(err)
	}
	return proto.NewBulkString([]byte(lcs))
}

// handleAPPEND 实现 APPEND 命令
func (h *Handler) handleAPPEND(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'append' command")
	}
	key, value := string(args[0]), string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	length, err := h.Db.APPEND(key, value)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewInteger(int64(length))
}

// handleSTRLEN 实现 STRLEN 命令
func (h *Handler) handleSTRLEN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'strlen' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	length, err := h.Db.StrLen(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapLogError(err)
	}
	if length == 0 {
		if exists, existsErr := h.Db.Exists(key); existsErr == nil && !exists {
			h.recordKeyspaceMiss()
		} else if existsErr == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(int64(length))
}

// handleINCR 实现 INCR 命令
func (h *Handler) handleINCR(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'incr' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	value, err := h.Db.INCR(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewInteger(value)
}

// handleINCRBY 实现 INCRBY 命令
func (h *Handler) handleINCRBY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'incrby' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	increment, ok := store.ParseRedisInt64(string(args[1]))
	if !ok {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	value, err := h.Db.INCRBY(key, increment)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewInteger(value)
}

// handleDECR 实现 DECR 命令
func (h *Handler) handleDECR(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'decr' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	value, err := h.Db.DECR(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewInteger(value)
}

// handleDECRBY 实现 DECRBY 命令
func (h *Handler) handleDECRBY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'decrby' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	decrement, ok := store.ParseRedisInt64(string(args[1]))
	if !ok {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	value, err := h.Db.DECRBY(key, decrement)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewInteger(value)
}

// handleSET 实现 SET 命令
func (h *Handler) handleSET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'set' command")
	}
	key, value := string(args[0]), string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	opts, err := store.ParseSetOptionsArgs(args[2:])
	if err != nil {
		return wrapLogError(err)
	}
	return h.setKeyWithOpts(setKeyWithOptsOptions{
		State:       state,
		RespVersion: state.respVersion,
		Key:         key,
		Value:       value,
		NX:          opts.NX,
		XX:          opts.XX,
		Get:         opts.Get,
		KeepTTL:     opts.KeepTTL,
		HasExpiry:   opts.HasExpiry,
		ExpireAtSec: opts.ExpireAtSec,
	})
}

// handleGET 实现 GET 命令
func (h *Handler) handleGET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'get' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	value, err := h.Db.Get(key)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			h.recordKeyspaceMiss()
			if state.respVersion == 3 {
				return &proto.Null{}
			}
			return proto.NewBulkString(nil)
		}
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapLogError(err)
	}
	h.recordKeyspaceHit()
	return proto.NewBulkString([]byte(value))
}

// handleGETDEL 实现 GETDEL 命令（ST-13：原子读删）
func (h *Handler) handleGETDEL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'getdel' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	h.recordKeyspaceLookup(key)
	value, found, err := h.Db.GetDel(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	if !found {
		return h.nilBulkOrNull(state)
	}
	h.markDirtyKeys(state, key)
	return proto.NewBulkString([]byte(value))
}

// handleGETEX 实现 GETEX 命令（ST-13：EX/PX/EXAT/PXAT/PERSIST 全支持，
// 毫秒精度经 PExpire 语义、多余参数 syntax error、原子读取+改 TTL）。
func (h *Handler) handleGETEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'getex' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	persist := false
	hasExpire := false
	var expireAtSec uint64
	switch {
	case len(args) == 1:
		// plain GET
	case len(args) == 2 && strings.EqualFold(string(args[1]), "PERSIST"):
		persist = true
	case len(args) == 3:
		opt := strings.ToUpper(string(args[1]))
		switch opt {
		case "EX", "PX", "EXAT", "PXAT":
		default:
			return proto.NewError("ERR syntax error")
		}
		v, ok := store.ParseRedisInt64(string(args[2]))
		if !ok {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		if v <= 0 {
			return proto.NewError("ERR invalid expire time in 'getex' command")
		}
		sec, ok := store.ExpireAtSecFromOption(opt, v, time.Now().UnixMilli())
		if !ok {
			return proto.NewError("ERR invalid expire time in 'getex' command")
		}
		hasExpire = true
		expireAtSec = sec
	default:
		return proto.NewError("ERR syntax error")
	}
	h.recordKeyspaceLookup(key)
	gexValue, found, err := h.Db.GetEx(key, persist, hasExpire, expireAtSec)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	if !found {
		return h.nilBulkOrNull(state)
	}
	if persist || hasExpire {
		h.markDirtyKeys(state, key)
	}
	return proto.NewBulkString([]byte(gexValue))
}

// handleSETEX 实现 SETEX 命令
func (h *Handler) handleSETEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return proto.NewError("ERR wrong number of arguments for 'setex' command")
	}
	key, value := string(args[0]), string(args[2])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	seconds, ok := store.ParseRedisInt64(string(args[1]))
	if !ok {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if seconds <= 0 || seconds > math.MaxInt64/1000 {
		return proto.NewError("ERR invalid expire time in 'setex' command")
	}
	h.markDirtyKeys(state, key)
	if err := h.Db.SetEX(key, value, int(seconds)); err != nil {
		return wrapStoreError(err)
	}
	return proto.OK
}

// handlePSETEX 实现 PSETEX 命令
func (h *Handler) handlePSETEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return proto.NewError("ERR wrong number of arguments for 'psetex' command")
	}
	key, value := string(args[0]), string(args[2])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	milliseconds, ok := store.ParseRedisInt64(string(args[1]))
	if !ok {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if milliseconds <= 0 || milliseconds > math.MaxInt64/int64(time.Millisecond) {
		return proto.NewError("ERR invalid expire time in 'psetex' command")
	}
	h.markDirtyKeys(state, key)
	if err := h.Db.PSETEX(key, value, milliseconds); err != nil {
		return wrapStoreError(err)
	}
	return proto.OK
}

// handleSETNX 实现 SETNX 命令
func (h *Handler) handleSETNX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'setnx' command")
	}
	key, value := string(args[0]), string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	success, err := h.Db.SetNX(key, value)
	if err != nil {
		return wrapStoreError(err)
	}
	if success {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(int64(boolToInt(success)))
}

// handleGETSET 实现 GETSET 命令
func (h *Handler) handleGETSET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'getset' command")
	}
	key, value := string(args[0]), string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	h.recordKeyspaceLookup(key)
	oldValue, found, err := h.Db.GetSet(key, value)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	if !found {
		return h.nilBulkOrNull(state)
	}
	return proto.NewBulkString([]byte(oldValue))
}

// handleMGET 实现 MGET 命令（ST-06：异类型/缺失 → nil 元素；空串非 nil）
func (h *Handler) handleMGET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'mget' command")
	}
	keys := make([]string, len(args))
	for i, arg := range args {
		keys[i] = string(arg)
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	values, found, err := h.Db.MGet(keys...)
	if err != nil {
		return wrapStoreError(err)
	}
	for i := range values {
		if found[i] {
			h.recordKeyspaceHit()
		} else {
			h.recordKeyspaceMiss()
		}
	}
	// RESP3: missing keys must use the Null type ('_'); redis-py 8's RESP3
	// parser blocks forever on a RESP2 null bulk ('$-1') inside an array.
	if state.respVersion == 3 {
		elems := make([]proto.RESP, len(values))
		for i := range values {
			if !found[i] {
				elems[i] = &proto.Null{}
			} else {
				elems[i] = proto.NewBulkString([]byte(values[i]))
			}
		}
		return &proto.NestedArray{Elems: elems}
	}
	results := make([][]byte, len(values))
	for i := range values {
		if found[i] {
			results[i] = []byte(values[i])
		}
	}
	return &proto.Array{Args: results}
}

// handleMSET 实现 MSET 命令
func (h *Handler) handleMSET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 || len(args)%2 != 0 {
		return proto.NewError("ERR wrong number of arguments for 'mset' command")
	}
	pairs := make([]string, len(args))
	for i, arg := range args {
		pairs[i] = string(arg)
	}
	keys := make([]string, 0, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		keys = append(keys, string(args[i]))
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	if err := h.Db.MSet(pairs...); err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, keys...)
	return proto.OK
}

// handleMSETNX 实现 MSETNX 命令
func (h *Handler) handleMSETNX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 || len(args)%2 != 0 {
		return proto.NewError("ERR wrong number of arguments for 'msetnx' command")
	}
	pairs := make([]string, len(args))
	for i, arg := range args {
		pairs[i] = string(arg)
	}
	keys := make([]string, 0, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		keys = append(keys, string(args[i]))
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	success, err := h.Db.MSetNX(pairs...)
	if err != nil {
		return wrapStoreError(err)
	}
	if success {
		h.markDirtyKeys(state, keys...)
	}
	return proto.NewInteger(int64(boolToInt(success)))
}

// handleINCRBYFLOAT 实现 INCRBYFLOAT 命令（ST-11：store 层 long double 精度）
func (h *Handler) handleINCRBYFLOAT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'incrbyfloat' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	value, err := h.Db.INCRBYFLOAT(key, string(args[1]))
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewBulkString([]byte(value))
}

// handleGETRANGE 实现 GETRANGE 命令
func (h *Handler) handleGETRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return proto.NewError("ERR wrong number of arguments for 'getrange' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	start, ok1 := store.ParseRedisInt64(string(args[1]))
	end, ok2 := store.ParseRedisInt64(string(args[2]))
	if !ok1 || !ok2 {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	h.recordKeyspaceLookup(key)
	value, err := h.Db.GetRange(key, int(start), int(end))
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapLogError(err)
	}
	return proto.NewBulkString([]byte(value))
}

// handleSETRANGE 实现 SETRANGE 命令
func (h *Handler) handleSETRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return proto.NewError("ERR wrong number of arguments for 'setrange' command")
	}
	key, value := string(args[0]), string(args[2])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	offset, ok := store.ParseRedisInt64(string(args[1]))
	if !ok {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if offset < 0 {
		return proto.NewError("ERR offset is out of range")
	}
	if offset > math.MaxInt32 {
		return proto.NewError("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
	}
	length, err := h.Db.SetRange(key, int(offset), value)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	if len(value) > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(int64(length))
}
