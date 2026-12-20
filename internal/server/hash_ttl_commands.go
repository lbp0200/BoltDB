package server

import (
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// hTTLArity 校验 "key ... FIELDS n f..." 公共形态并解析字段列表。
// 返回 key、字段列表；numfields 与实际数量不符时报 Redis 同款错误。
func hParseFieldsBlock(args [][]byte, fieldsIdx int, cmdName string) ([]string, proto.RESP) {
	// args[fieldsIdx] 应为 "FIELDS"
	if fieldsIdx >= len(args) || !strings.EqualFold(string(args[fieldsIdx]), "FIELDS") {
		if fieldsIdx < len(args) {
			return nil, proto.NewError("ERR unknown argument: " + string(args[fieldsIdx]))
		}
		return nil, proto.NewError("ERR wrong number of arguments for '" + cmdName + "' command")
	}
	if fieldsIdx+1 >= len(args) {
		return nil, proto.NewError("ERR wrong number of arguments for '" + cmdName + "' command")
	}
	numFields, err := strconv.Atoi(string(args[fieldsIdx+1]))
	if err != nil || numFields < 0 {
		return nil, proto.NewError("ERR value is not an integer or out of range")
	}
	rest := args[fieldsIdx+2:]
	if numFields == 0 {
		return nil, proto.NewError("ERR wrong number of arguments for '" + cmdName + "' command")
	}
	if len(rest) != numFields {
		return nil, proto.NewError("ERR The `numfields` parameter must match the number of arguments")
	}
	fields := make([]string, len(rest))
	for i, f := range rest {
		fields[i] = string(f)
	}
	return fields, nil
}

// hParseExpireCondition 解析可选的 NX/XX/GT/LT（至多一个；重复为语法错误）。
// 返回条件与消费的参数个数。
func hParseExpireCondition(args [][]byte, idx int) (store.HashExpireCondition, int) {
	if idx >= len(args) {
		return store.HashExpireCondNone, 0
	}
	switch strings.ToUpper(string(args[idx])) {
	case "NX":
		return store.HashExpireCondNX, 1
	case "XX":
		return store.HashExpireCondXX, 1
	case "GT":
		return store.HashExpireCondGT, 1
	case "LT":
		return store.HashExpireCondLT, 1
	default:
		return store.HashExpireCondNone, 0
	}
}

// hIntegerArrayReply 构造整数数组回复（元素是 RESP integer，非 bulk string）。
func hIntegerArrayReply(vals []int64) *proto.NestedArray {
	elems := make([]proto.RESP, len(vals))
	for i, v := range vals {
		elems[i] = proto.NewInteger(v)
	}
	return &proto.NestedArray{Elems: elems}
}

// hValueArrayReply 构造值数组回复（缺失字段 nil / RESP3 null）。
func (h *Handler) hValueArrayReply(state *connState, vals [][]byte) proto.RESP {
	if state.respVersion == 3 {
		elems := make([]proto.RESP, len(vals))
		for i, v := range vals {
			if v == nil {
				elems[i] = &proto.Null{}
			} else {
				elems[i] = proto.NewBulkString(v)
			}
		}
		return &proto.NestedArray{Elems: elems}
	}
	args := make([][]byte, len(vals))
	copy(args, vals)
	return &proto.Array{Args: args}
}

// handleHEXPIRE 实现 HEXPIRE key seconds [NX|XX|GT|LT] FIELDS numfields field...
func (h *Handler) handleHEXPIRE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	cmdName := "hexpire"
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'hexpire' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	seconds, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	cond, consumed := hParseExpireCondition(args, 2)
	fields, badResp := hParseFieldsBlock(args, 2+consumed, cmdName)
	if badResp != nil {
		return badResp
	}
	if seconds < 0 {
		return proto.NewError("ERR invalid expire time, must be >= 0")
	}
	replies, err := h.Db.HExpire(key, seconds, cond, fields)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return hIntegerArrayReply(replies)
}

// handleHPEXPIRE 实现 HPEXPIRE key milliseconds [NX|XX|GT|LT] FIELDS numfields field...
func (h *Handler) handleHPEXPIRE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	cmdName := "hpexpire"
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'hpexpire' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	milliseconds, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	cond, consumed := hParseExpireCondition(args, 2)
	fields, badResp := hParseFieldsBlock(args, 2+consumed, cmdName)
	if badResp != nil {
		return badResp
	}
	if milliseconds < 0 {
		return proto.NewError("ERR invalid expire time, must be >= 0")
	}
	replies, err := h.Db.HPExpire(key, milliseconds, cond, fields)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return hIntegerArrayReply(replies)
}

// handleHEXPIREAT 实现 HEXPIREAT key unix-seconds [NX|XX|GT|LT] FIELDS numfields field...
func (h *Handler) handleHEXPIREAT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	cmdName := "hexpireat"
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'hexpireat' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	when, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	cond, consumed := hParseExpireCondition(args, 2)
	fields, badResp := hParseFieldsBlock(args, 2+consumed, cmdName)
	if badResp != nil {
		return badResp
	}
	replies, err := h.Db.HExpireAt(key, when, cond, fields)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return hIntegerArrayReply(replies)
}

// handleHPEXPIREAT 实现 HPEXPIREAT key unix-ms [NX|XX|GT|LT] FIELDS numfields field...
func (h *Handler) handleHPEXPIREAT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	cmdName := "hpexpireat"
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'hpexpireat' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	whenMs, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	cond, consumed := hParseExpireCondition(args, 2)
	fields, badResp := hParseFieldsBlock(args, 2+consumed, cmdName)
	if badResp != nil {
		return badResp
	}
	// 毫秒 → 秒（向上取整——字段 TTL 为秒级粒度）
	when := (whenMs + 999) / 1000
	replies, err := h.Db.HExpireAt(key, when, cond, fields)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return hIntegerArrayReply(replies)
}

// handleHTTL 实现 HTTL key FIELDS numfields field...（剩余秒）
func (h *Handler) handleHTTL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleHTTLFamily(state, args, "httl", ttlFamilySeconds)
}

// handleHPTTL 实现 HPTTL key FIELDS numfields field...（剩余毫秒）
func (h *Handler) handleHPTTL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleHTTLFamily(state, args, "hpttl", ttlFamilyMillis)
}

// handleHEXPIRETIME 实现 HEXPIRETIME key FIELDS numfields field...（绝对秒）
func (h *Handler) handleHEXPIRETIME(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleHTTLFamily(state, args, "hexpiretime", ttlFamilyExpireSeconds)
}

// handleHPEXPIRETIME 实现 HPEXPIRETIME key FIELDS numfields field...（绝对毫秒）
func (h *Handler) handleHPEXPIRETIME(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleHTTLFamily(state, args, "hpexpiretime", ttlFamilyExpireMillis)
}

type ttlFamilyMode int

const (
	ttlFamilySeconds ttlFamilyMode = iota
	ttlFamilyMillis
	ttlFamilyExpireSeconds
	ttlFamilyExpireMillis
)

// handleHTTLFamily 是 HTTL/HPTTL/HEXPIRETIME/HPEXPIRETIME 的公共实现。
func (h *Handler) handleHTTLFamily(state *connState, args [][]byte, cmdName string, mode ttlFamilyMode) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for '" + cmdName + "' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	fields, badResp := hParseFieldsBlock(args, 1, cmdName)
	if badResp != nil {
		return badResp
	}
	expiresAt, err := h.Db.HFieldExpiresAt(key, fields)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	nowSec := time.Now().Unix()
	out := make([]int64, len(expiresAt))
	for i, exp := range expiresAt {
		switch {
		case exp == -2 || exp == -1:
			out[i] = exp
		case mode == ttlFamilySeconds:
			remaining := exp - nowSec
			if remaining <= 0 {
				out[i] = -2
			} else {
				out[i] = remaining
			}
		case mode == ttlFamilyMillis:
			remaining := (exp - nowSec) * 1000
			if remaining <= 0 {
				out[i] = -2
			} else {
				out[i] = remaining
			}
		case mode == ttlFamilyExpireSeconds:
			out[i] = exp
		default: // ttlFamilyExpireMillis
			out[i] = exp * 1000
		}
	}
	return hIntegerArrayReply(out)
}

// handleHPERSIST 实现 HPERSIST key FIELDS numfields field...
func (h *Handler) handleHPERSIST(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	cmdName := "hpersist"
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'hpersist' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	fields, badResp := hParseFieldsBlock(args, 1, cmdName)
	if badResp != nil {
		return badResp
	}
	replies, err := h.Db.HPersist(key, fields)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return hIntegerArrayReply(replies)
}

// handleHGETDEL 实现 HGETDEL key FIELDS numfields field...
func (h *Handler) handleHGETDEL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	cmdName := "hgetdel"
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'hgetdel' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	fields, badResp := hParseFieldsBlock(args, 1, cmdName)
	if badResp != nil {
		return badResp
	}
	values, err := h.Db.HGetDel(key, fields)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return h.hValueArrayReply(state, values)
}

// handleHSETEX 实现 HSETEX key [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL] FIELDS numfields field value...
func (h *Handler) handleHSETEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'hsetex' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	opts := store.HSetExOptions{}
	idx := 1
	if idx < len(args) && !strings.EqualFold(string(args[idx]), "FIELDS") {
		switch strings.ToUpper(string(args[idx])) {
		case "EX":
			secs, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
			if err != nil || secs < 0 {
				return proto.NewError("ERR invalid expire time, must be >= 0")
			}
			opts.ExpirySet = true
			opts.WhenUnixSec = time.Now().Unix() + secs
			idx += 2
		case "PX":
			ms, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
			if err != nil || ms < 0 {
				return proto.NewError("ERR invalid expire time, must be >= 0")
			}
			opts.ExpirySet = true
			// 毫秒 → 秒（向上取整——字段 TTL 为秒级粒度）
			opts.WhenUnixSec = time.Now().Unix() + (ms+999)/1000
			idx += 2
		case "EXAT":
			when, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.ExpirySet = true
			opts.WhenUnixSec = when
			idx += 2
		case "PXAT":
			whenMs, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.ExpirySet = true
			opts.WhenUnixSec = (whenMs + 999) / 1000
			idx += 2
		case "KEEPTTL":
			opts.KeepTTL = true
			idx++
		default:
			// 位置 1 的非选项 token（Redis 报 arity 错误；选项后的非 FIELDS token
			// 才报 unknown argument——G16 实测）
			if idx == 1 {
				return proto.NewError("ERR wrong number of arguments for 'hsetex' command")
			}
			return proto.NewError("ERR unknown argument: " + string(args[idx]))
		}
	}
	// HSETEX 的 FIELDS 块是 field-value 对：rest 长度必须等于 2*numfields
	if idx >= len(args) || !strings.EqualFold(string(args[idx]), "FIELDS") {
		// 选项后的非 FIELDS token → unknown argument（G16 实测）
		if idx < len(args) && idx > 1 {
			return proto.NewError("ERR unknown argument: " + string(args[idx]))
		}
		return proto.NewError("ERR wrong number of arguments for 'hsetex' command")
	}
	if idx+1 >= len(args) {
		return proto.NewError("ERR wrong number of arguments for 'hsetex' command")
	}
	numFields, nfErr := strconv.Atoi(string(args[idx+1]))
	if nfErr != nil || numFields <= 0 {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	flat := args[idx+2:]
	if len(flat) != 2*numFields {
		return proto.NewError("ERR The `numfields` parameter must match the number of arguments")
	}
	pairs := make([]store.HashPair, 0, numFields)
	for i := 0; i+1 < len(flat); i += 2 {
		pairs = append(pairs, store.HashPair{Field: string(flat[i]), Value: string(flat[i+1])})
	}
	_, err := h.Db.HSetEx(key, opts, pairs)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	// Redis 8.2.1 实测：HSETEX 恒返回 1
	return proto.NewInteger(1)
}

// handleHGETEX 实现 HGETEX key [EX s|PX ms|EXAT s|PXAT ms|PERSIST] FIELDS numfields field...
func (h *Handler) handleHGETEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	cmdName := "hgetex"
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'hgetex' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	opts := store.HGetExOptions{}
	idx := 1
	if idx < len(args) && !strings.EqualFold(string(args[idx]), "FIELDS") {
		switch strings.ToUpper(string(args[idx])) {
		case "EX":
			secs, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
			if err != nil || secs < 0 {
				return proto.NewError("ERR invalid expire time, must be >= 0")
			}
			opts.ExpirySet = true
			opts.WhenUnixSec = time.Now().Unix() + secs
			idx += 2
		case "PX":
			ms, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
			if err != nil || ms < 0 {
				return proto.NewError("ERR invalid expire time, must be >= 0")
			}
			opts.ExpirySet = true
			opts.WhenUnixSec = time.Now().Unix() + (ms+999)/1000
			idx += 2
		case "EXAT":
			when, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.ExpirySet = true
			opts.WhenUnixSec = when
			idx += 2
		case "PXAT":
			whenMs, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.ExpirySet = true
			opts.WhenUnixSec = (whenMs + 999) / 1000
			idx += 2
		case "PERSIST":
			opts.Persist = true
			idx++
		default:
			return proto.NewError("ERR unknown argument: " + string(args[idx]))
		}
	}
	fields, badResp := hParseFieldsBlock(args, idx, cmdName)
	if badResp != nil {
		return badResp
	}
	values, err := h.Db.HGetEx(key, opts, fields)
	if err != nil {
		return wrapStoreError(err)
	}
	if opts.ExpirySet || opts.Persist {
		h.markDirtyKeys(state, key)
	}
	return h.hValueArrayReply(state, values)
}
