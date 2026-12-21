package server

import (
	"errors"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// handleSETBIT 实现 SETBIT 命令
func (h *Handler) handleSETBIT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return proto.NewError("ERR wrong number of arguments for 'setbit' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	offset, ok := store.ParseRedisInt64(string(args[1]))
	if !ok || offset < 0 || offset > 4294967295 {
		return proto.NewError("ERR bit offset is not an integer or out of range")
	}
	bit, ok := store.ParseRedisInt64(string(args[2]))
	if !ok || (bit != 0 && bit != 1) {
		return proto.NewError("ERR bit is not an integer or out of range")
	}
	newBit, err := h.Db.SetBit(key, int(offset), int(bit))
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewInteger(int64(newBit))
}

// handleGETBIT 实现 GETBIT 命令
func (h *Handler) handleGETBIT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return proto.NewError("ERR wrong number of arguments for 'getbit' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	offset, ok := store.ParseRedisInt64(string(args[1]))
	if !ok || offset < 0 || offset > 4294967295 {
		return proto.NewError("ERR bit offset is not an integer or out of range")
	}
	bit, err := h.Db.GetBit(key, int(offset))
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	if bit == 0 {
		if exists, existsErr := h.Db.Exists(key); existsErr == nil && !exists {
			h.recordKeyspaceMiss()
		} else if existsErr == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(int64(bit))
}

// handleBITCOUNT 实现 BITCOUNT 命令
func (h *Handler) handleBITCOUNT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'bitcount' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	// 形态：BITCOUNT key [start end [BYTE|BIT]]（ST-08：非法/多余参数 syntax error）
	start, end := int64(0), int64(-1)
	unit := "BYTE"
	switch len(args) {
	case 1:
	case 2, 5, 6:
		return proto.NewError("ERR syntax error")
	default:
		if len(args) > 4 {
			return proto.NewError("ERR syntax error")
		}
		sVal, ok := store.ParseRedisInt64(string(args[1]))
		if !ok {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		eVal, ok := store.ParseRedisInt64(string(args[2]))
		if !ok {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		start, end = sVal, eVal
		if len(args) == 4 {
			u := strings.ToUpper(string(args[3]))
			if u != "BYTE" && u != "BIT" {
				return proto.NewError("ERR syntax error")
			}
			unit = u
		}
	}
	count, err := h.Db.BitCountWithUnit(key, int(start), int(end), unit)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	if count == 0 {
		if exists, existsErr := h.Db.Exists(key); existsErr == nil && !exists {
			h.recordKeyspaceMiss()
		} else if existsErr == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(int64(count))
}

// handleBITOP 实现 BITOP 命令
func (h *Handler) handleBITOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// BITOP operation destkey key [key ...]
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'bitop' command")
	}
	operation := strings.ToUpper(string(args[0]))
	destKey := string(args[1])
	sourceKeys := make([]string, len(args)-2)
	for i := 2; i < len(args); i++ {
		sourceKeys[i-2] = string(args[i])
	}
	switch operation {
	case "AND", "OR", "XOR", "NOT":
	default:
		return proto.NewError("ERR syntax error")
	}
	if operation == "NOT" && len(sourceKeys) != 1 {
		return proto.NewError("ERR BITOP NOT must be called with a single source key.")
	}
	allKeys := append([]string{destKey}, sourceKeys...)
	if resp := h.checkAndHandleMultiKeyRedirect(allKeys); resp != nil {
		return resp
	}
	length, err := h.Db.BitOp(operation, destKey, sourceKeys...)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, destKey)
	h.recordKeyspaceLookups(sourceKeys)
	return proto.NewInteger(int64(length))
}

// handleBITFIELD 实现 BITFIELD 命令
func (h *Handler) handleBITFIELD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// BITFIELD key [GET type offset | SET type offset value | INCRBY type offset increment | OVERFLOW mode] ...
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'bitfield' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	operations := make([]string, 0, len(args)-1)
	for i := 1; i < len(args); i++ {
		operations = append(operations, string(args[i]))
	}
	results, err := h.Db.BitField(key, operations)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	return bitFieldReply(state, results)
}

// bitFieldReply 把 store.BitField 结果转成 Redis 形态：恒为数组，元素为整数
// 或 OVERFLOW FAIL 的 nil 元素（ST-07）。
func bitFieldReply(state *connState, results []any) proto.RESP {
	elems := make([]proto.RESP, len(results))
	for i, r := range results {
		if v, ok := r.(int64); ok {
			elems[i] = proto.NewInteger(v)
		} else {
			elems[i] = nilBulkString(state.respVersion)
		}
	}
	return &proto.NestedArray{Elems: elems}
}

// handleBITFIELD_RO 实现 BITFIELD_RO 命令（只读版本，仅支持 GET）
func (h *Handler) handleBITFIELD_RO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// BITFIELD_RO key [GET type offset ...]
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'bitfield_ro' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	operations := make([]string, 0, len(args)-1)
	for i := 1; i < len(args); i++ {
		operations = append(operations, string(args[i]))
	}
	// 预校验：仅允许 GET 子命令（Redis 8.2.1 文案）。
	for i := 0; i < len(operations); {
		op := strings.ToUpper(operations[i])
		switch op {
		case "GET":
			if i+2 >= len(operations) {
				return proto.NewError("ERR syntax error")
			}
			i += 3
		case "SET", "INCRBY", "OVERFLOW":
			return proto.NewError("ERR BITFIELD_RO only supports the GET subcommand")
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	results, err := h.Db.BitField(key, operations)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	return bitFieldReply(state, results)
}

// handleBITPOS 实现 BITPOS 命令
func (h *Handler) handleBITPOS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// BITPOS key bit [start [end [BYTE | BIT]]]
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'bitpos' command")
	}
	if len(args) > 5 {
		return proto.NewError("ERR syntax error")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	bit, ok := store.ParseRedisInt64(string(args[1]))
	if !ok {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if bit != 0 && bit != 1 {
		return proto.NewError("ERR The bit argument must be 1 or 0.")
	}
	start, end := int64(0), int64(-1)
	hasEnd := false
	unit := "BYTE"
	if len(args) >= 3 {
		sVal, sOK := store.ParseRedisInt64(string(args[2]))
		if !sOK {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		start = sVal
	}
	if len(args) >= 4 {
		eVal, eOK := store.ParseRedisInt64(string(args[3]))
		if !eOK {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		end = eVal
		hasEnd = true
	}
	if len(args) == 5 {
		u := strings.ToUpper(string(args[4]))
		if u != "BYTE" && u != "BIT" {
			return proto.NewError("ERR syntax error")
		}
		unit = u
	}
	pos, err := h.Db.BitPosWithUnit(store.BitPosWithUnitOptions{
		Key:    key,
		Bit:    int(bit),
		Start:  int(start),
		End:    int(end),
		HasEnd: hasEnd,
		Unit:   unit,
	})
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
	}
	if pos == -1 {
		if exists, existsErr := h.Db.Exists(key); existsErr == nil && !exists {
			h.recordKeyspaceMiss()
		} else if existsErr == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(int64(pos))
}

// handleBITLEN 实现 BITLEN 命令
func (h *Handler) handleBITLEN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// BITLEN key（非 Redis 命令，项目扩展）
	if len(args) != 1 {
		return proto.NewError("ERR wrong number of arguments for 'bitlen' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	length, err := h.Db.BitLen(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return wrongTypeResp()
		}
		return wrapStoreError(err)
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

// handlePFADD 实现 PFADD 命令
func (h *Handler) handlePFADD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'pfadd' command")
	}
	key := string(args[0])
	// 检查集群重定向
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	elements := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		elements[i-1] = string(args[i])
	}
	changed, err := h.Db.PFAdd(key, elements...)
	if err != nil {
		return wrapStoreError(err)
	}
	if changed == 1 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(changed)
}

// handlePFCOUNT 实现 PFCOUNT 命令
func (h *Handler) handlePFCOUNT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'pfcount' command")
	}
	keys := make([]string, len(args))
	for i, arg := range args {
		keys[i] = string(arg)
	}
	// 检查集群重定向
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	h.recordKeyspaceLookups(keys)
	count, err := h.Db.PFCount(keys...)
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.NewInteger(count)
}

// handlePFMERGE 实现 PFMERGE 命令
func (h *Handler) handlePFMERGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// Redis PFMERGE 允许只有 dest（创建/保留空 HLL），故只需 1 个参数。
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'pfmerge' command")
	}
	destKey := string(args[0])
	sourceKeys := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		sourceKeys[i-1] = string(args[i])
	}
	allKeys := append([]string{destKey}, sourceKeys...)
	if resp := h.checkAndHandleMultiKeyRedirect(allKeys); resp != nil {
		return resp
	}
	err := h.Db.PFMerge(destKey, sourceKeys...)
	if err != nil {
		return wrapStoreError(err)
	}
	// 仅在成功（dest 已写入）后标脏，避免错误路径误使其他连接 WATCH abort。
	h.markDirtyKeys(state, destKey)
	return proto.OK
}

// handlePFINFO 实现 PFINFO 命令
func (h *Handler) handlePFINFO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'pfinfo' command")
	}
	key := string(args[0])
	// 检查集群重定向
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	info, err := h.Db.PFInfo(key)
	if err != nil {
		return wrapStoreError(err)
	}
	// 返回数组格式: [key1, value1, key2, value2, ...]
	result := make([][]byte, 0, len(info)*2)
	for k, v := range info {
		result = append(result, []byte(k), []byte(strconv.FormatInt(v, 10)))
	}
	return &proto.Array{Args: result}
}
