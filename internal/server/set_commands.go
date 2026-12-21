package server

import (
	"errors"
	"math"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// setArityError 返回 Redis 8 风格的小写命令名 arity 错误文案。
func setArityError(cmd string) proto.RESP {
	return proto.NewError("ERR wrong number of arguments for '" + cmd + "' command")
}

// setMembersRESP 将 set 命令的成员列表编码为 RESP：
// RESP3 返回 Set（~，Redis 8 SMEMBERS/SINTER/SUNION/SDIFF/SPOP-with-count 语义），
// RESP2 返回 Array（*）。
func setMembersRESP(state *connState, members []string) proto.RESP {
	if state.respVersion == 3 {
		elems := make([]proto.RESP, len(members))
		for i, m := range members {
			elems[i] = proto.NewBulkString([]byte(m))
		}
		return &proto.Set{Elems: elems}
	}
	results := make([][]byte, len(members))
	for i, m := range members {
		results[i] = []byte(m)
	}
	return &proto.Array{Args: results}
}

// setArrayRESP 返回普通 Array（*）——SRANDMEMBER count 在 RESP3 也是 Array。
func setArrayRESP(members []string) proto.RESP {
	results := make([][]byte, len(members))
	for i, m := range members {
		results[i] = []byte(m)
	}
	return &proto.Array{Args: results}
}

// parseSPopCount 解析 SPOP 的 count 参数（SET-11：Redis 对非整数/负数/溢出
// 统一报 value is out of range, must be positive）。
func parseSPopCount(s string) (int, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, errors.New("ERR value is out of range, must be positive")
	}
	if v > int64(math.MaxInt) {
		return 0, errors.New("ERR value is out of range, must be positive")
	}
	return int(v), nil
}

// parseSRandMemberCount 解析 SRANDMEMBER 的 count 参数（SET-10/11：非整数/溢出 →
// value is not an integer or out of range；MinInt64 取负溢出 → Redis 专用文案）。
func parseSRandMemberCount(s string) (int64, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, errors.New("ERR value is not an integer or out of range")
	}
	if v == math.MinInt64 {
		return 0, errors.New(
			"ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807")
	}
	return v, nil
}

// handleSADD 实现 SADD 命令
func (h *Handler) handleSADD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return setArityError("sadd")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = string(args[i])
	}
	count, err := h.Db.SAdd(key, members...)
	if err != nil {
		return wrapStoreError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleSREM 实现 SREM 命令
func (h *Handler) handleSREM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return setArityError("srem")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = string(args[i])
	}
	count, err := h.Db.SRem(key, members...)
	if err != nil {
		return wrapStoreError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleSCARD 实现 SCARD 命令
func (h *Handler) handleSCARD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return setArityError("scard")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	count, err := h.Db.SCard(key)
	if err != nil {
		return wrapStoreError(err)
	}
	if count == 0 {
		if exists, err := h.Db.Exists(key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleSISMEMBER 实现 SISMEMBER 命令
func (h *Handler) handleSISMEMBER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return setArityError("sismember")
	}
	key, member := string(args[0]), string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	exists, err := h.Db.SIsMember(key, member)
	if err != nil {
		return wrapStoreError(err)
	}
	if exists {
		h.recordKeyspaceHit()
	} else {
		h.recordKeyspaceMiss()
	}
	return proto.NewInteger(int64(boolToInt(exists)))
}

// handleSMEMBERS 实现 SMEMBERS 命令
func (h *Handler) handleSMEMBERS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return setArityError("smembers")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	members, err := h.Db.SMembers(key)
	if err != nil {
		return wrapStoreError(err)
	}
	if len(members) == 0 {
		if exists, err := h.Db.Exists(key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	return setMembersRESP(state, members)
}

// handleSPOP 实现 SPOP 命令
func (h *Handler) handleSPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return setArityError("spop")
	}
	if len(args) > 2 {
		// SET-12：Redis 对多余参数报 syntax error（arity 只查最少 1 个参数）
		return proto.NewError("ERR syntax error")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}

	if len(args) == 2 {
		count, err := parseSPopCount(string(args[1]))
		if err != nil {
			return proto.NewError(err.Error())
		}
		members, err := h.Db.SPopN(key, count)
		if err != nil {
			return wrapStoreError(err)
		}
		if len(members) > 0 {
			h.markDirtyKeys(state, key)
			// 规范化传播：store 层 SPopN 已在同 commitTS 事务内记 SREM of actual
			// members 日志帧（D4 确定性——从侧重放删除同一批成员）；processRequest
			// 经 shouldPropagateCommand 排除 raw SPOP（从侧独立随机 pop 会发散）。
			// 此处 PropagateCommand 为 feed-only 排水触发（参数被忽略——只把本 ts
			// 之前已提交的日志帧推给 Ready 从侧），必须保留——否则 SPOP 帧滞留到
			// 下一次写才被推走。
			if h.Replication != nil && h.Replication.IsMaster() {
				propArgs := make([][]byte, 2, 2+len(members))
				propArgs[0] = []byte("SREM")
				propArgs[1] = args[0]
				for _, m := range members {
					propArgs = append(propArgs, []byte(m))
				}
				h.Replication.PropagateCommand(propArgs)
			}
		}
		return setMembersRESP(state, members)
	}

	member, found, err := h.Db.SPop(key)
	if err != nil {
		return wrapStoreError(err)
	}
	if !found {
		return nilBulkString(state.respVersion)
	}
	h.markDirtyKeys(state, key)
	// 同 SPOP-N：store 层记规范 SREM 帧，此处仅排水触发。
	if h.Replication != nil && h.Replication.IsMaster() {
		h.Replication.PropagateCommand([][]byte{[]byte("SREM"), args[0], []byte(member)})
	}
	return proto.NewBulkString([]byte(member))
}

// handleSRANDMEMBER 实现 SRANDMEMBER 命令
func (h *Handler) handleSRANDMEMBER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return setArityError("srandmember")
	}
	if len(args) > 2 {
		// SET-12：Redis 对多余参数报 syntax error
		return proto.NewError("ERR syntax error")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	if len(args) == 1 {
		// SRANDMEMBER key - return single member
		member, found, err := h.Db.SRandMember(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if !found {
			if exists, err := h.Db.Exists(key); err == nil && !exists {
				h.recordKeyspaceMiss()
			} else if err == nil && exists {
				h.recordKeyspaceHit()
			}
			return nilBulkString(state.respVersion)
		}
		h.recordKeyspaceHit()
		return proto.NewBulkString([]byte(member))
	}
	// SRANDMEMBER key count - return array of members
	count, err := parseSRandMemberCount(string(args[1]))
	if err != nil {
		return proto.NewError(err.Error())
	}
	members, err := h.Db.SRandMemberN(key, count)
	if err != nil {
		return wrapStoreError(err)
	}
	if len(members) == 0 {
		if exists, err := h.Db.Exists(key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	return setArrayRESP(members)
}

// handleSMOVE 实现 SMOVE 命令
func (h *Handler) handleSMOVE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return setArityError("smove")
	}
	source, destination, member := string(args[0]), string(args[1]), string(args[2])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{source, destination}); resp != nil {
		return resp
	}
	success, err := h.Db.SMove(source, destination, member)
	if err != nil {
		return wrapStoreError(err)
	}
	if success {
		h.markDirtyKeys(state, source, destination)
	}
	return proto.NewInteger(int64(boolToInt(success)))
}

// handleSINTER 实现 SINTER 命令
func (h *Handler) handleSINTER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return setArityError("sinter")
	}
	keys := make([]string, len(args))
	for i, arg := range args {
		keys[i] = string(arg)
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	h.recordKeyspaceLookups(keys)
	members, err := h.Db.SInter(keys...)
	if err != nil {
		return wrapStoreError(err)
	}
	return setMembersRESP(state, members)
}

// handleSUNION 实现 SUNION 命令
func (h *Handler) handleSUNION(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return setArityError("sunion")
	}
	keys := make([]string, len(args))
	for i, arg := range args {
		keys[i] = string(arg)
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	h.recordKeyspaceLookups(keys)
	members, err := h.Db.SUnion(keys...)
	if err != nil {
		return wrapStoreError(err)
	}
	return setMembersRESP(state, members)
}

// handleSDIFF 实现 SDIFF 命令
func (h *Handler) handleSDIFF(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return setArityError("sdiff")
	}
	keys := make([]string, len(args))
	for i, arg := range args {
		keys[i] = string(arg)
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	h.recordKeyspaceLookups(keys)
	members, err := h.Db.SDiff(keys...)
	if err != nil {
		return wrapStoreError(err)
	}
	return setMembersRESP(state, members)
}

// handleSINTERSTORE 实现 SINTERSTORE 命令
func (h *Handler) handleSINTERSTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return setArityError("sinterstore")
	}
	destination := string(args[0])
	keys := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		keys[i-1] = string(args[i])
	}
	allKeys := append([]string{destination}, keys...)
	if resp := h.checkAndHandleMultiKeyRedirect(allKeys); resp != nil {
		return resp
	}
	count, err := h.Db.SInterStore(destination, keys...)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, destination)
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleSMISMEMBER 实现 SMISMEMBER 命令
func (h *Handler) handleSMISMEMBER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return setArityError("smismember")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = string(args[i])
	}
	results, err := h.Db.SMIsMember(key, members...)
	if err != nil {
		return wrapStoreError(err)
	}
	for _, v := range results {
		if v == 1 {
			h.recordKeyspaceHit()
		} else {
			h.recordKeyspaceMiss()
		}
	}
	elems := make([]proto.RESP, len(results))
	for i, v := range results {
		elems[i] = proto.Integer(v)
	}
	return &proto.NestedArray{Elems: elems}
}

// handleSINTERCARD 实现 SINTERCARD 命令
func (h *Handler) handleSINTERCARD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return setArityError("sintercard")
	}
	numkeys, err := strconv.ParseInt(string(args[0]), 10, 64)
	if err != nil || numkeys <= 0 {
		// SET-16：Redis 对非整数/非正数 numkeys 统一报此文案
		return proto.NewError("ERR numkeys should be greater than 0")
	}
	if numkeys > int64(len(args)-1) {
		return proto.NewError("ERR Number of keys can't be greater than number of args")
	}
	sinterKeys := make([]string, numkeys)
	for i := range sinterKeys {
		sinterKeys[i] = string(args[i+1])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(sinterKeys); resp != nil {
		return resp
	}
	// 可选 LIMIT n：统计到该值即提前停止（Redis 语义）
	var limit int64
	rest := args[1+numkeys:]
	if len(rest) > 0 {
		if len(rest) != 2 || !strings.EqualFold(string(rest[0]), "LIMIT") {
			return proto.NewError("ERR syntax error")
		}
		l, err := strconv.ParseInt(string(rest[1]), 10, 64)
		if err != nil || l < 0 {
			return proto.NewError("ERR LIMIT can't be negative")
		}
		limit = l
	}
	h.recordKeyspaceLookups(sinterKeys)
	count, err := h.Db.SInterCardWithLimit(limit, sinterKeys...)
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.NewInteger(count)
}

// handleSUNIONSTORE 实现 SUNIONSTORE 命令
func (h *Handler) handleSUNIONSTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return setArityError("sunionstore")
	}
	destination := string(args[0])
	keys := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		keys[i-1] = string(args[i])
	}
	allKeys := append([]string{destination}, keys...)
	if resp := h.checkAndHandleMultiKeyRedirect(allKeys); resp != nil {
		return resp
	}
	count, err := h.Db.SUnionStore(destination, keys...)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, destination)
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleSDIFFSTORE 实现 SDIFFSTORE 命令
func (h *Handler) handleSDIFFSTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return setArityError("sdiffstore")
	}
	destination := string(args[0])
	keys := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		keys[i-1] = string(args[i])
	}
	allKeys := append([]string{destination}, keys...)
	if resp := h.checkAndHandleMultiKeyRedirect(allKeys); resp != nil {
		return resp
	}
	count, err := h.Db.SDiffStore(destination, keys...)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, destination)
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

// handleSSCAN 实现 SSCAN 命令
func (h *Handler) handleSSCAN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// SSCAN key cursor [MATCH pattern] [COUNT count]
	if len(args) < 2 {
		return setArityError("sscan")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	cursor, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		// SET-17：Redis 对非法游标（含负数/溢出）统一报 invalid cursor
		return proto.NewError("ERR invalid cursor")
	}
	pattern := ""
	count := 10
	for i := 2; i < len(args); i++ {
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
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	result, err := h.Db.SScan(
		key,
		cursor,
		pattern,
		count,
	)
	if err != nil {
		return wrapStoreError(err)
	}
	if len(result.Members) == 0 {
		if exists, err := h.Db.Exists(key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	// 返回格式: [cursor, [member1, member2, ...]]
	memberElems := make([]proto.RESP, len(result.Members))
	for i, m := range result.Members {
		memberElems[i] = proto.NewBulkString([]byte(m))
	}
	return &proto.NestedArray{
		Elems: []proto.RESP{
			proto.NewBulkString([]byte(strconv.FormatUint(result.Cursor, 10))),
			&proto.NestedArray{Elems: memberElems},
		},
	}
}

// handleHSCAN 实现 HSCAN 命令
func (h *Handler) handleHSCAN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'HSCAN' command")
	}
	hscanKey := string(args[0])
	if resp := h.checkAndHandleRedirect(state, hscanKey); resp != nil {
		return resp
	}
	hscanCursor, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		// Redis 对非法游标返回 invalid cursor（HA-20）
		return proto.NewError("ERR invalid cursor")
	}
	hscanPattern := ""
	hscanCount := 10
	hscanNoValues := false
	if len(args) > 2 {
		for i := 2; i < len(args); i++ {
			opt := strings.ToUpper(string(args[i]))
			if opt == "MATCH" && i+1 < len(args) {
				hscanPattern = string(args[i+1])
				i++
			} else if opt == "COUNT" && i+1 < len(args) {
				hscanCount, err = strconv.Atoi(string(args[i+1]))
				if err != nil {
					return proto.NewError("ERR value is not an integer or out of range")
				}
				i++
			} else if opt == "NOVALUES" {
				// Redis 7.4+：只返回字段名（HA-15）
				hscanNoValues = true
			}
		}
	}
	hscanResult, err := h.Db.HScan(
		hscanKey,
		hscanCursor,
		hscanPattern,
		hscanCount,
	)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(hscanResult.Fields) == 0 {
		if exists, err := h.Db.Exists(hscanKey); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	var elems []proto.RESP
	if hscanNoValues {
		elems = make([]proto.RESP, 0, len(hscanResult.Fields))
		for fieldName := range hscanResult.Fields {
			elems = append(elems, proto.NewBulkString([]byte(fieldName)))
		}
	} else {
		elems = make([]proto.RESP, 0, len(hscanResult.Fields)*2)
		for fieldName, fieldVal := range hscanResult.Fields {
			elems = append(elems, proto.NewBulkString([]byte(fieldName)))
			elems = append(elems, proto.NewBulkString(fieldVal))
		}
	}
	return &proto.NestedArray{
		Elems: []proto.RESP{
			proto.NewBulkString([]byte(strconv.FormatUint(hscanResult.Cursor, 10))),
			&proto.NestedArray{Elems: elems},
		},
	}

	// SortedSet命令 - 由于代码太长，这里只实现主要命令
}
