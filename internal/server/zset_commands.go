package server

import (
	"errors"
	"math"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// handleZINTER 实现 ZINTER 命令（Redis 7.0+）
func (h *Handler) handleZINTER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zinter' command")
	}
	numKeys, numResp, numOK := parseZSetNumKeys(args[0], 1, len(args), "zinter")
	if !numOK {
		return numResp
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[1+i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	weights := []float64{}
	aggregate := "SUM"
	withScores := false
	i := 1 + numKeys
	for i < len(args) {
		switch strings.ToUpper(string(args[i])) {
		case "WEIGHTS":
			if i+numKeys >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			weights = make([]float64, numKeys)
			for w := range numKeys {
				f, err := strconv.ParseFloat(string(args[i+1+w]), 64)
				if err != nil {
					return proto.NewError("ERR value is not a float")
				}
				weights[w] = f
			}
			i += numKeys + 1
		case "AGGREGATE":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			aggregate = strings.ToUpper(string(args[i+1]))
			if aggregate != "SUM" && aggregate != "MIN" && aggregate != "MAX" {
				return proto.NewError("ERR syntax error")
			}
			i += 2
		case "WITHSCORES":
			withScores = true
			i++
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	h.recordKeyspaceLookups(keys)
	members, err := h.Db.ZInter(keys, weights, aggregate)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(members) == 0 {
		return &proto.Array{Args: [][]byte{}}
	}
	if withScores {
		return zrangeWithScoresReply(state, members)
	}
	result := make([][]byte, len(members))
	for i, m := range members {
		result[i] = []byte(m.Member)
	}
	return &proto.Array{Args: result}
}

// zrangeWithScoresReply 组装 WITHSCORES 响应：RESP3 为 array of [member,
// Double]（Redis 8 RESP3 wire 语义），RESP2 为扁平 [member, score, ...]。
func zrangeWithScoresReply(state *connState, members []store.ZSetMember) proto.RESP {
	if state.respVersion == 3 {
		elems := make([]proto.RESP, 0, len(members))
		for _, m := range members {
			elems = append(elems, &proto.NestedArray{Elems: []proto.RESP{
				proto.NewBulkString([]byte(m.Member)),
				&proto.Double{Value: m.Score},
			}})
		}
		return &proto.NestedArray{Elems: elems}
	}
	results := make([][]byte, 0, len(members)*2)
	for _, m := range members {
		results = append(results, []byte(m.Member), []byte(formatScore(m.Score)))
	}
	return &proto.Array{Args: results}
}

// parseZSetNumKeys validates the numkeys argument shared by the
// ZUNION/ZINTER/ZDIFF family. keyStart is the index of the first key argument.
// Redis rejects non-positive values (naming the command) and values larger
// than the remaining args (the latter used to index out of range and panic).
func parseZSetNumKeys(arg []byte, keyStart, totalArgs int, cmdName string) (int, proto.RESP, bool) {
	if cmdName == "" {
		cmdName = "zunionstore"
	}
	numKeys, err := strconv.Atoi(string(arg))
	if err != nil {
		return 0, proto.NewError("ERR value is not an integer or out of range"), false
	}
	if numKeys <= 0 {
		return 0, proto.NewError(
			"ERR at least 1 input key is needed for '" + cmdName + "' command",
		), false
	}
	if numKeys > totalArgs-keyStart {
		return 0, proto.NewError("ERR syntax error"), false
	}
	return numKeys, nil, true
}

// handleZINTERCARD 实现 ZINTERCARD 命令（Redis 7.0+），返回交集基数
func (h *Handler) handleZINTERCARD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// ZINTERCARD numkeys key [key ...] [LIMIT limit]
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zintercard' command")
	}
	numKeys, err := strconv.Atoi(string(args[0]))
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if numKeys <= 0 {
		return proto.NewError("ERR at least 1 input key is needed for 'zintercard' command")
	}
	if 1+numKeys > len(args) {
		return proto.NewError("ERR wrong number of arguments for 'zintercard' command")
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[1+i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	var limit int64
	i := 1 + numKeys
	for i < len(args) {
		if !strings.EqualFold(string(args[i]), "LIMIT") {
			return proto.NewError("ERR syntax error")
		}
		if i+1 >= len(args) {
			return proto.NewError("ERR syntax error")
		}
		limit, err = strconv.ParseInt(string(args[i+1]), 10, 64)
		if err != nil || limit < 0 {
			return proto.NewError("ERR LIMIT can't be negative")
		}
		i += 2
	}
	h.recordKeyspaceLookups(keys)
	count, err := h.Db.ZInterCard(keys, limit)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	return proto.NewInteger(count)
}

// handleZUNION 实现 ZUNION 命令（Redis 7.0+）
func (h *Handler) handleZUNION(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zunion' command")
	}
	numKeys, numResp, numOK := parseZSetNumKeys(args[0], 1, len(args), "zunion")
	if !numOK {
		return numResp
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[1+i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	weights := []float64{}
	aggregate := "SUM"
	withScores := false
	i := 1 + numKeys
	for i < len(args) {
		switch strings.ToUpper(string(args[i])) {
		case "WEIGHTS":
			if i+numKeys >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			weights = make([]float64, numKeys)
			for w := range numKeys {
				f, err := strconv.ParseFloat(string(args[i+1+w]), 64)
				if err != nil {
					return proto.NewError("ERR value is not a float")
				}
				weights[w] = f
			}
			i += numKeys + 1
		case "AGGREGATE":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			aggregate = strings.ToUpper(string(args[i+1]))
			if aggregate != "SUM" && aggregate != "MIN" && aggregate != "MAX" {
				return proto.NewError("ERR syntax error")
			}
			i += 2
		case "WITHSCORES":
			withScores = true
			i++
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	h.recordKeyspaceLookups(keys)
	members, err := h.Db.ZUnion(keys, weights, aggregate)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(members) == 0 {
		return &proto.Array{Args: [][]byte{}}
	}
	if withScores {
		return zrangeWithScoresReply(state, members)
	}
	result := make([][]byte, len(members))
	for i, m := range members {
		result[i] = []byte(m.Member)
	}
	return &proto.Array{Args: result}
}

// handleZADD 实现 ZADD 命令
func (h *Handler) handleZADD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zadd' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	var opts store.ZAddOptions
	members := make([]store.ZSetMember, 0)

	// Parse options: NX XX GT LT CH INCR (only one of NX/XX, GT/LT allowed)
	i := 1
parseOpts:
	for i < len(args)-1 {
		switch strings.ToUpper(string(args[i])) {
		case "NX":
			opts.NX = true
			i++
		case "XX":
			opts.XX = true
			i++
		case "GT":
			opts.GT = true
			i++
		case "LT":
			opts.LT = true
			i++
		case "CH":
			opts.CH = true
			i++
		case "INCR":
			opts.INCR = true
			i++
		default:
			break parseOpts
		}
	}
	if opts.NX && opts.XX {
		return proto.NewError("ERR XX and NX options at the same time are not compatible")
	}
	if opts.GT && opts.LT {
		return proto.NewError("ERR GT, LT, and/or NX options at the same time are not compatible")
	}
	if opts.NX && (opts.GT || opts.LT) {
		return proto.NewError("ERR GT, LT, and/or NX options at the same time are not compatible")
	}
	if opts.INCR && len(args)-i > 2 {
		return proto.NewError("ERR INCR option supports a single increment-element pair")
	}

	if (len(args)-i)%2 != 0 {
		return proto.NewError("ERR syntax error")
	}
	for ; i < len(args); i += 2 {
		score, err := strconv.ParseFloat(string(args[i]), 64)
		if err != nil {
			return proto.NewError("ERR value is not a valid float")
		}
		if math.IsNaN(score) {
			return proto.NewError("ERR value is not a valid float")
		}
		member := string(args[i+1])
		members = append(members, store.ZSetMember{Member: member, Score: score})
	}
	if len(members) == 0 {
		return proto.NewError("ERR wrong number of arguments for 'zadd' command")
	}

	changed, err := h.Db.ZAddWithOptions(key, opts, members)
	if err != nil {
		return wrapStoreError(err)
	}
	// INCR 模式返回新 score（BulkString），其余返回变更计数
	// 空转（NX 已存在 / XX 不存在 / GT/LT 不满足）changed==0，此时不污染 WATCH
	if changed > 0 {
		h.markDirtyKeys(state, key)
	}
	if opts.INCR {
		if changed == 0 {
			// 未变更（NX 命中或 XX 不命中）：返回 nil bulk / RESP3 Null。
			return h.nilBulkOrNull(state)
		}
		// 读取实际 score（INCR 只有一个成员）。
		score, _, sErr := h.Db.ZScore(key, members[0].Member)
		if sErr != nil {
			return wrapStoreError(sErr)
		}
		if state.respVersion == 3 {
			return &proto.Double{Value: score}
		}
		return proto.NewBulkString([]byte(formatScore(score)))
	}
	return proto.NewInteger(changed)
}

// handleZREM 实现 ZREM 命令
func (h *Handler) handleZREM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zrem' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	count := 0
	for i := 1; i < len(args); i++ {
		member := string(args[i])
		deleted, err := h.Db.ZRem(key, member)
		if err != nil {
			if errors.Is(err, store.ErrWrongType) {
				return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
			}
			if errors.Is(err, store.ErrMemberNotFound) {
				continue
			}
			return wrapLogError(err)
		}
		count += int(deleted)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(int64(count))
}

// handleZREMRANGEBYRANK 实现 ZREMRANGEBYRANK 命令
func (h *Handler) handleZREMRANGEBYRANK(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zremrangebyrank' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	start, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	stop, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	count, err := h.Db.ZRemRangeByRank(key, start, stop)
	if err != nil {
		return wrapStoreError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(count)
}

// handleZREMRANGEBYSCORE 实现 ZREMRANGEBYSCORE 命令
func (h *Handler) handleZREMRANGEBYSCORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return proto.NewError("ERR wrong number of arguments for 'zremrangebyscore' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	min, minExclusive, err := parseScoreExclusive(string(args[1]))
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	max, maxExclusive, err := parseScoreExclusive(string(args[2]))
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	count, err := h.Db.ZRemRangeByScore(store.ZRemRangeByScoreOptions{
		ZSetName:     key,
		MinScore:     min,
		MaxScore:     max,
		MinExclusive: minExclusive,
		MaxExclusive: maxExclusive,
	})
	if err != nil {
		return wrapStoreError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(count)
}

// handleZPOPMAX 实现 ZPOPMAX 命令
func (h *Handler) handleZPOPMAX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'zpopmax' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	count := 1
	countGiven := false
	if len(args) >= 2 {
		c, err := strconv.Atoi(string(args[1]))
		if err != nil || c < 0 {
			return proto.NewError("ERR value is out of range, must be positive")
		}
		if len(args) > 2 {
			return proto.NewError("ERR syntax error")
		}
		count, countGiven = c, true
	}
	members, err := h.Db.ZPopMax(key, count)
	if err != nil {
		return wrapStoreError(err)
	}
	if len(members) > 0 {
		h.markDirtyKeys(state, key)
	}
	return zpopReply(state, members, countGiven)
}

// handleZPOPMIN 实现 ZPOPMIN 命令
func (h *Handler) handleZPOPMIN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'zpopmin' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	count := 1
	countGiven := false
	if len(args) >= 2 {
		c, err := strconv.Atoi(string(args[1]))
		if err != nil || c < 0 {
			return proto.NewError("ERR value is out of range, must be positive")
		}
		if len(args) > 2 {
			return proto.NewError("ERR syntax error")
		}
		count, countGiven = c, true
	}
	members, err := h.Db.ZPopMin(key, count)
	if err != nil {
		return wrapStoreError(err)
	}
	if len(members) > 0 {
		h.markDirtyKeys(state, key)
	}
	return zpopReply(state, members, countGiven)
}

// zpopReply formats ZPOPMIN/ZPOPMAX replies (Redis semantics):
//   - RESP2: always a flat array [member, score, ...] regardless of COUNT.
//   - RESP3: without COUNT -> flat [member, Double]; with COUNT -> array of
//     [member, Double] pairs.
func zpopReply(state *connState, members []store.ZSetMember, countGiven bool) proto.RESP {
	if state.respVersion == 3 && countGiven {
		elems := make([]proto.RESP, len(members))
		for i, m := range members {
			elems[i] = &proto.NestedArray{Elems: []proto.RESP{
				proto.NewBulkString([]byte(m.Member)),
				&proto.Double{Value: m.Score},
			}}
		}
		return &proto.NestedArray{Elems: elems}
	}
	if state.respVersion == 3 && !countGiven && len(members) == 1 {
		m := members[0]
		return &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte(m.Member)),
			&proto.Double{Value: m.Score},
		}}
	}
	result := make([][]byte, 0, len(members)*2)
	for _, m := range members {
		result = append(result, []byte(m.Member), []byte(formatScore(m.Score)))
	}
	return &proto.Array{Args: result}
}

// handleBZPOPMAX 实现 BZPOPMAX 命令
func (h *Handler) handleBZPOPMAX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'bzpopmax' command")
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
	key, member, err := h.Db.BZPopMaxBlocking(state.blockCtx(), keys, timeoutMs)
	state.blocking.Store(false)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return h.nilArrayOrNull(state)
	}
	if key == "" {
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	return &proto.Array{Args: [][]byte{[]byte(key), []byte(member.Member), []byte(formatScore(member.Score))}}
}

// handleBZPOPMIN 实现 BZPOPMIN 命令
func (h *Handler) handleBZPOPMIN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'bzpopmin' command")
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
	key, member, err := h.Db.BZPopMinBlocking(state.blockCtx(), keys, timeoutMs)
	state.blocking.Store(false)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return h.nilArrayOrNull(state)
	}
	if key == "" {
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	return &proto.Array{Args: [][]byte{[]byte(key), []byte(member.Member), []byte(formatScore(member.Score))}}
}

// handleZCARD 实现 ZCARD 命令
func (h *Handler) handleZCARD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'zcard' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	count, err := h.Db.ZCard(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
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
	return proto.NewInteger(int64(count))
}

// handleZSCORE 实现 ZSCORE 命令
func (h *Handler) handleZSCORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zscore' command")
	}
	key, member := string(args[0]), string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	score, exists, err := h.Db.ZScore(key, member)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if !exists {
		h.recordKeyspaceMiss()
		if state.respVersion == 3 {
			return &proto.Null{}
		}
		return proto.NewBulkString(nil)
	}
	h.recordKeyspaceHit()
	// RESP3: score is a Double type (',' prefix); redis-py 8 returns float
	// only for the double, bytes otherwise.
	if state.respVersion == 3 {
		return &proto.Double{Value: score}
	}
	return proto.NewBulkString([]byte(formatScore(score)))
}

// handleZRANK 实现 ZRANK 命令
func (h *Handler) handleZRANK(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zrank' command")
	}
	key, member := string(args[0]), string(args[1])
	withScore := false
	if len(args) > 2 {
		if len(args) != 3 || !strings.EqualFold(string(args[2]), "WITHSCORE") {
			return proto.NewError("ERR syntax error")
		}
		withScore = true
	}
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	rank, err := h.Db.ZRank(key, member)
	if err != nil {
		return wrapStoreError(err)
	}
	if rank < 0 {
		h.recordKeyspaceMiss()
		if !withScore {
			if state.respVersion == 3 {
				return &proto.Null{}
			}
			return proto.NewBulkString(nil)
		}
		if state.respVersion == 3 {
			return &proto.Null{}
		}
		return &proto.NilArray{}
	}
	score, _, sErr := h.Db.ZScore(key, member)
	if sErr != nil {
		return wrapStoreError(sErr)
	}
	h.recordKeyspaceHit()
	if !withScore {
		return proto.NewInteger(rank)
	}
	if state.respVersion == 3 {
		return &proto.NestedArray{Elems: []proto.RESP{
			proto.NewInteger(rank),
			&proto.Double{Value: score},
		}}
	}
	return &proto.NestedArray{Elems: []proto.RESP{
		proto.NewInteger(rank),
		proto.NewBulkString([]byte(formatScore(score))),
	}}
}

// handleZREVRANK 实现 ZREVRANK 命令
func (h *Handler) handleZREVRANK(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zrevrank' command")
	}
	key, member := string(args[0]), string(args[1])
	withScore := false
	if len(args) > 2 {
		if len(args) != 3 || !strings.EqualFold(string(args[2]), "WITHSCORE") {
			return proto.NewError("ERR syntax error")
		}
		withScore = true
	}
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	rank, err := h.Db.ZRevRank(key, member)
	if err != nil {
		return wrapStoreError(err)
	}
	if rank < 0 {
		h.recordKeyspaceMiss()
		if !withScore {
			if state.respVersion == 3 {
				return &proto.Null{}
			}
			return proto.NewBulkString(nil)
		}
		if state.respVersion == 3 {
			return &proto.Null{}
		}
		return &proto.NilArray{}
	}
	score, _, sErr := h.Db.ZScore(key, member)
	if sErr != nil {
		return wrapStoreError(sErr)
	}
	h.recordKeyspaceHit()
	if !withScore {
		return proto.NewInteger(rank)
	}
	if state.respVersion == 3 {
		return &proto.NestedArray{Elems: []proto.RESP{
			proto.NewInteger(rank),
			&proto.Double{Value: score},
		}}
	}
	return &proto.NestedArray{Elems: []proto.RESP{
		proto.NewInteger(rank),
		proto.NewBulkString([]byte(formatScore(score))),
	}}
}

// handleZCOUNT 实现 ZCOUNT 命令
func (h *Handler) handleZCOUNT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return proto.NewError("ERR wrong number of arguments for 'zcount' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	minScore, minExclusive, err := parseScoreExclusive(string(args[1]))
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	maxScore, maxExclusive, err := parseScoreExclusive(string(args[2]))
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	count, err := h.Db.ZCount(store.ZCountOptions{
		ZSetName:     key,
		MinScore:     minScore,
		MaxScore:     maxScore,
		MinExclusive: minExclusive,
		MaxExclusive: maxExclusive,
	})
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			h.recordKeyspaceMiss()
			return proto.NewInteger(0)
		}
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
	return proto.NewInteger(count)
}

// handleZMSCORE 实现 ZMSCORE 命令
func (h *Handler) handleZMSCORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zmscore' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = string(args[i])
	}
	h.recordKeyspaceLookup(key)
	scores, found, err := h.Db.ZMScoreEx(key, members...)
	if err != nil {
		return wrapStoreError(err)
	}
	// Array with the same length as the member list; missing members are nil
	// (RESP2 null bulk / RESP3 Null), regardless of whether the key exists.
	if state.respVersion == 3 {
		elems := make([]proto.RESP, len(members))
		for i := range members {
			if !found[i] {
				elems[i] = &proto.Null{}
			} else {
				elems[i] = &proto.Double{Value: scores[i]}
			}
		}
		return &proto.NestedArray{Elems: elems}
	}
	results := make([][]byte, len(members))
	for i := range members {
		if found[i] {
			results[i] = []byte(formatScore(scores[i]))
		}
	}
	return &proto.Array{Args: results}
}

// handleZRANGE 实现 ZRANGE 命令
// handleZRANGE 实现 ZRANGE 命令，支持 Redis 6.2 扩展语法：
// ZRANGE key start stop [BYSCORE | BYLEX] [REV] [LIMIT offset count] [WITHSCORES]
//
// 带 REV 时调用方传入的是 max/min（而非 min/max），与 ZREV* 系列及
// ZRevRange* 存储层的参数顺序一致，因此参数原样透传。
func (h *Handler) handleZRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zrange' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	startArg, stopArg := string(args[1]), string(args[2])

	byScore, byLex, rev, withScores := false, false, false, false
	limitOffset, limitCount := 0, -1
	limitGiven := false

	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "BYSCORE":
			byScore = true
		case "BYLEX":
			byLex = true
		case "REV":
			rev = true
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			offset, err := strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			count, err := strconv.Atoi(string(args[i+2]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			limitOffset, limitCount, limitGiven = offset, count, true
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}

	if byScore && byLex {
		return proto.NewError("ERR syntax error")
	}
	if limitGiven && !byScore && !byLex {
		return proto.NewError("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX")
	}

	// delegatedArgs 构造被委托 handler 的参数：key min max [LIMIT o c] [WITHSCORES]。
	delegatedArgs := func() [][]byte {
		out := [][]byte{[]byte(key), []byte(startArg), []byte(stopArg)}
		if limitGiven {
			out = append(
				out,
				[]byte("LIMIT"),
				[]byte(strconv.Itoa(limitOffset)),
				[]byte(strconv.Itoa(limitCount)),
			)
		}
		if withScores {
			out = append(out, []byte("WITHSCORES"))
		}
		return out
	}

	switch {
	case byScore && rev:
		return h.handleZREVRANGEBYSCORE(state, delegatedArgs(), remoteAddr)
	case byScore:
		return h.handleZRANGEBYSCORE(state, delegatedArgs(), remoteAddr)
	case byLex:
		return h.handleZRANGEByLex(
			state,
			delegatedArgs(),
			rev,
			remoteAddr,
		)
	case rev:
		return h.handleZREVRANGE(state, delegatedArgs(), remoteAddr)
	}

	// Default: rank-based range.
	start, err := strconv.ParseInt(startArg, 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	stop, err := strconv.ParseInt(stopArg, 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	members, err := h.Db.ZRange(key, start, stop)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			h.recordKeyspaceMiss()
			return &proto.Array{Args: [][]byte{}}
		}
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
	if withScores {
		vals := make([]store.ZSetMember, len(members))
		for i, m := range members {
			vals[i] = *m
		}
		return zrangeWithScoresReply(state, vals)
	}
	results := make([][]byte, len(members))
	for i, m := range members {
		results[i] = []byte(m.Member)
	}
	return &proto.Array{Args: results}
}

// handleZRANGEByLex 处理 ZRANGE 的 BYLEX 形式（含 WITHSCORES——
// ZRANGEBYLEX 命令本身不支持 WITHSCORES，但统一的 ZRANGE 支持）。
func (h *Handler) handleZRANGEByLex(state *connState, args [][]byte, rev bool, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zrange' command")
	}
	key := string(args[0])
	first, second := string(args[1]), string(args[2])
	offset, count := 0, -1
	withScores := false

	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "LIMIT":
			if i+2 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			o, err := strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			c, err := strconv.Atoi(string(args[i+2]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			offset, count = o, c
			i += 2
		case "WITHSCORES":
			withScores = true
		}
	}

	h.recordKeyspaceLookup(key)
	var members []string
	var err error
	if rev {
		// REV: args[1] 是 max、args[2] 是 min。
		members, err = h.Db.ZRevRangeByLex(store.ZRevRangeByLexOptions{
			ZSetName: key,
			Max:      first,
			Min:      second,
			Offset:   offset,
			Count:    count,
		})
	} else {
		members, err = h.Db.ZRangeByLex(store.ZRangeByLexOptions{
			ZSetName: key,
			Min:      first,
			Max:      second,
			Offset:   offset,
			Count:    count,
		})
	}
	if err != nil {
		return wrapStoreError(err)
	}
	if withScores {
		scores, scoreErr := h.Db.ZMScore(key, members...)
		if scoreErr != nil {
			return wrapStoreError(scoreErr)
		}
		vals := make([]store.ZSetMember, len(members))
		for i, m := range members {
			vals[i] = store.ZSetMember{Member: m, Score: scores[i]}
		}
		return zrangeWithScoresReply(state, vals)
	}
	result := make([][]byte, len(members))
	for i, m := range members {
		result[i] = []byte(m)
	}
	return &proto.Array{Args: result}
}

// handleZREVRANGE 实现 ZREVRANGE 命令
func (h *Handler) handleZREVRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zrevrange' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	start, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	stop, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	withScores := false
	for i := 3; i < len(args); i++ {
		if strings.EqualFold(string(args[i]), "WITHSCORES") {
			withScores = true
		}
	}
	members, err := h.Db.ZRevRange(key, start, stop)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			h.recordKeyspaceMiss()
			return &proto.Array{Args: [][]byte{}}
		}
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
	if withScores {
		vals := make([]store.ZSetMember, len(members))
		for i, m := range members {
			vals[i] = *m
		}
		return zrangeWithScoresReply(state, vals)
	}
	results := make([][]byte, len(members))
	for i, m := range members {
		results[i] = []byte(m.Member)
	}
	return &proto.Array{Args: results}
}

// handleZRANGEBYSCORE 实现 ZRANGEBYSCORE 命令
func (h *Handler) handleZRANGEBYSCORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zrangebyscore' command")
	}
	zsetName := string(args[0])
	if resp := h.checkAndHandleRedirect(state, zsetName); resp != nil {
		return resp
	}
	minScore, minExclusive, err := parseScoreExclusive(string(args[1]))
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	maxScore, maxExclusive, err := parseScoreExclusive(string(args[2]))
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	offset := 0
	count := -1
	withScores := false
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			offset, err = strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			count, err = strconv.Atoi(string(args[i+2]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	h.recordKeyspaceLookup(zsetName)
	members, err := h.Db.ZRangeByScore(store.ZRangeByScoreOptions{
		ZSetName:     zsetName,
		MinScore:     minScore,
		MaxScore:     maxScore,
		Offset:       offset,
		Count:        count,
		MinExclusive: minExclusive,
		MaxExclusive: maxExclusive,
	})
	if err != nil {
		return wrapStoreError(err)
	}
	if len(members) == 0 {
		return &proto.Array{Args: [][]byte{}}
	}
	if withScores {
		return zrangeWithScoresReply(state, members)
	}
	results := make([][]byte, len(members))
	for i, m := range members {
		results[i] = []byte(m.Member)
	}
	return &proto.Array{Args: results}
}

// handleZREVRANGEBYSCORE 实现 ZREVRANGEBYSCORE 命令
func (h *Handler) handleZREVRANGEBYSCORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zrevrangebyscore' command")
	}
	zsetName := string(args[0])
	if resp := h.checkAndHandleRedirect(state, zsetName); resp != nil {
		return resp
	}
	maxScore, maxExclusive, err := parseScoreExclusive(string(args[1]))
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	minScore, minExclusive, err := parseScoreExclusive(string(args[2]))
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	offset := 0
	count := -1
	withScores := false
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			offset, err = strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			count, err = strconv.Atoi(string(args[i+2]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	h.recordKeyspaceLookup(zsetName)
	members, err := h.Db.ZRevRangeByScore(store.ZRevRangeByScoreOptions{
		ZSetName:     zsetName,
		MaxScore:     maxScore,
		MinScore:     minScore,
		Offset:       offset,
		Count:        count,
		MinExclusive: minExclusive,
		MaxExclusive: maxExclusive,
	})
	if err != nil {
		return wrapStoreError(err)
	}
	if len(members) == 0 {
		return &proto.Array{Args: [][]byte{}}
	}
	if withScores {
		return zrangeWithScoresReply(state, members)
	}
	results := make([][]byte, len(members))
	for i, m := range members {
		results[i] = []byte(m.Member)
	}
	return &proto.Array{Args: results}
}

// handleZINCRBY 实现 ZINCRBY 命令
func (h *Handler) handleZINCRBY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zincrby' command")
	}
	key, member := string(args[0]), string(args[2])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	delta, err := strconv.ParseFloat(string(args[1]), 64)
	if err != nil {
		return proto.NewError("ERR value is not a valid float")
	}
	if math.IsNaN(delta) {
		return proto.NewError("ERR value is not a valid float")
	}
	newScore, err := h.Db.ZIncrBy(key, member, delta)
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, key)
	// RESP3: score is a Double type (',' prefix); redis-py 8 returns float
	// only for the double, bytes otherwise.
	if state.respVersion == 3 {
		return &proto.Double{Value: newScore}
	}
	return proto.NewBulkString([]byte(formatScore(newScore)))
}

// handleZRANDMEMBER 实现 ZRANDMEMBER 命令
func (h *Handler) handleZRANDMEMBER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'zrandmember' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	count := 0
	countGiven := false
	withScores := false
	if len(args) >= 2 {
		if strings.EqualFold(string(args[1]), "WITHSCORES") {
			return proto.NewError("ERR syntax error")
		}
		c, err := strconv.Atoi(string(args[1]))
		if err != nil {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		count = c
		countGiven = true
	}
	if len(args) > 2 {
		if len(args) != 3 || !strings.EqualFold(string(args[2]), "WITHSCORES") {
			return proto.NewError("ERR syntax error")
		}
		withScores = true
	}
	h.recordKeyspaceLookup(key)
	// 显式 count 0 返回空数组（无 count 形式才返回单个成员）。
	if countGiven && count == 0 {
		return &proto.Array{Args: [][]byte{}}
	}
	members, err := h.Db.ZRandMember(key, count)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(members) == 0 {
		if count == 0 {
			if state.respVersion == 3 {
				return &proto.Null{}
			}
			return proto.NewBulkString(nil)
		}
		return &proto.Array{Args: [][]byte{}}
	}
	if count == 0 && !withScores {
		return proto.NewBulkString([]byte(members[0].Member))
	}
	if count == 0 && withScores {
		return &proto.Array{Args: [][]byte{
			[]byte(members[0].Member),
			[]byte(formatScore(members[0].Score)),
		}}
	}
	if withScores {
		return zrangeWithScoresReply(state, members)
	}
	result := make([][]byte, len(members))
	for i, m := range members {
		result[i] = []byte(m.Member)
	}
	return &proto.Array{Args: result}
}

// handleZMPOP 实现 ZMPOP 命令
func (h *Handler) handleZMPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zmpop' command")
	}
	numKeys, kErr := strconv.Atoi(string(args[0]))
	if kErr != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if numKeys < 1 {
		return proto.NewError("ERR numkeys should be greater than 0")
	}
	if 1+numKeys+1 > len(args) {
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
	if modifier != "MIN" && modifier != "MAX" {
		return proto.NewError("ERR syntax error")
	}
	count := 1
	if len(args) > 2+numKeys {
		if !strings.EqualFold(string(args[2+numKeys]), "COUNT") || len(args) != 4+numKeys {
			return proto.NewError("ERR syntax error")
		}
		c, cErr := strconv.Atoi(string(args[3+numKeys]))
		if cErr != nil {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		if c < 1 {
			return proto.NewError("ERR count should be greater than 0")
		}
		count = c
	}
	key, members, err := h.Db.ZMPop(keys, modifier, count)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if key == "" || len(members) == 0 {
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	return zmpopReply(state, key, members)
}

// zmpopReply formats ZMPOP/BZMPOP: [key, [[member, score], ...]] (RESP3 uses
// Double for score).
func zmpopReply(state *connState, key string, members []store.ZSetMember) proto.RESP {
	pairs := make([]proto.RESP, len(members))
	for i, m := range members {
		if state.respVersion == 3 {
			pairs[i] = &proto.NestedArray{Elems: []proto.RESP{
				proto.NewBulkString([]byte(m.Member)),
				&proto.Double{Value: m.Score},
			}}
		} else {
			pairs[i] = &proto.NestedArray{Elems: []proto.RESP{
				proto.NewBulkString([]byte(m.Member)),
				proto.NewBulkString([]byte(formatScore(m.Score))),
			}}
		}
	}
	return &proto.NestedArray{Elems: []proto.RESP{
		proto.NewBulkString([]byte(key)),
		&proto.NestedArray{Elems: pairs},
	}}
}

// handleBZMPOP 实现 BZMPOP 命令，阻塞式从多个排序集合弹出成员
func (h *Handler) handleBZMPOP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT count]
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'bzmpop' command")
	}
	timeoutMs, tResp, tOk := parseBlockTimeoutSeconds(args[0])
	if !tOk {
		return tResp
	}
	numKeys, kErr := strconv.Atoi(string(args[1]))
	if kErr != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if numKeys < 1 {
		return proto.NewError("ERR numkeys should be greater than 0")
	}
	if 2+numKeys+1 > len(args) {
		return proto.NewError("ERR syntax error")
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[2+i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	modifier := strings.ToUpper(string(args[2+numKeys]))
	if modifier != "MIN" && modifier != "MAX" {
		return proto.NewError("ERR syntax error")
	}
	count := 1
	if len(args) > 3+numKeys {
		if !strings.EqualFold(string(args[3+numKeys]), "COUNT") || len(args) != 5+numKeys {
			return proto.NewError("ERR syntax error")
		}
		c, cErr := strconv.Atoi(string(args[4+numKeys]))
		if cErr != nil {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		if c < 1 {
			return proto.NewError("ERR count should be greater than 0")
		}
		count = c
	}
	state.blocking.Store(true)
	key, members, err := h.Db.BZMPopBlocking(state.blockCtx(), store.BZMPopBlockingOptions{
		Keys:      keys,
		Modifier:  modifier,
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
	if key == "" || len(members) == 0 {
		return h.nilArrayOrNull(state)
	}
	h.markDirtyKeys(state, key)
	return zmpopReply(state, key, members)
}

// handleZUNIONSTORE 实现 ZUNIONSTORE 命令
func (h *Handler) handleZUNIONSTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zunionstore' command")
	}
	destination := string(args[0])
	// 解析参数: ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight [weight ...]] [AGGREGATE SUM|MIN|MAX]
	numKeys, numResp, numOK := parseZSetNumKeys(args[1], 2, len(args), "zunionstore")
	if !numOK {
		return numResp
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[2+i])
	}
	allKeys := append([]string{destination}, keys...)
	if resp := h.checkAndHandleMultiKeyRedirect(allKeys); resp != nil {
		return resp
	}
	weights := []float64{}
	aggregate := "SUM"
	// 解析可选参数
	i := 2 + numKeys
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "WEIGHTS":
			if i+numKeys >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			weights = make([]float64, numKeys)
			for j := range numKeys {
				w, err := strconv.ParseFloat(string(args[i+1+j]), 64)
				if err != nil {
					return proto.NewError("ERR weight is not a float")
				}
				weights[j] = w
			}
			i += 1 + numKeys
		case "AGGREGATE":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			aggregate = strings.ToUpper(string(args[i+1]))
			if aggregate != "SUM" && aggregate != "MIN" && aggregate != "MAX" {
				return proto.NewError("ERR syntax error")
			}
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	h.markDirtyKeys(state, destination)
	count, err := h.Db.ZUnionStore(
		destination,
		keys,
		weights,
		aggregate,
	)
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.NewInteger(count)
}

// handleZINTERSTORE 实现 ZINTERSTORE 命令
func (h *Handler) handleZINTERSTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zinterstore' command")
	}
	destination := string(args[0])
	// 解析参数
	numKeys, numResp, numOK := parseZSetNumKeys(args[1], 2, len(args), "zinterstore")
	if !numOK {
		return numResp
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[2+i])
	}
	allKeys := append([]string{destination}, keys...)
	if resp := h.checkAndHandleMultiKeyRedirect(allKeys); resp != nil {
		return resp
	}
	weights := []float64{}
	aggregate := "SUM"
	// 解析可选参数
	i := 2 + numKeys
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "WEIGHTS":
			if i+numKeys >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			weights = make([]float64, numKeys)
			for j := range numKeys {
				w, err := strconv.ParseFloat(string(args[i+1+j]), 64)
				if err != nil {
					return proto.NewError("ERR weight is not a float")
				}
				weights[j] = w
			}
			i += 1 + numKeys
		case "AGGREGATE":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			aggregate = strings.ToUpper(string(args[i+1]))
			if aggregate != "SUM" && aggregate != "MIN" && aggregate != "MAX" {
				return proto.NewError("ERR syntax error")
			}
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	h.markDirtyKeys(state, destination)
	count, err := h.Db.ZInterStore(
		destination,
		keys,
		weights,
		aggregate,
	)
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.NewInteger(count)
}

// handleZDIFFSTORE 实现 ZDIFFSTORE 命令
func (h *Handler) handleZDIFFSTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zdiffstore' command")
	}
	destination := string(args[0])
	numKeys, numResp, numOK := parseZSetNumKeys(args[1], 2, len(args), "zdiffstore")
	if !numOK {
		return numResp
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[2+i])
	}
	if len(args) != 2+numKeys {
		return proto.NewError("ERR syntax error")
	}
	allKeys := append([]string{destination}, keys...)
	if resp := h.checkAndHandleMultiKeyRedirect(allKeys); resp != nil {
		return resp
	}
	h.markDirtyKeys(state, destination)
	count, err := h.Db.ZDiffStore(destination, keys)
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.NewInteger(count)
}

// handleZDIFF 实现 ZDIFF 命令
func (h *Handler) handleZDIFF(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zdiff' command")
	}
	numKeys, numResp, numOK := parseZSetNumKeys(args[0], 1, len(args), "zdiff")
	if !numOK {
		return numResp
	}
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = string(args[1+i])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	withScores := false
	for i := 1 + numKeys; i < len(args); i++ {
		if !strings.EqualFold(string(args[i]), "WITHSCORES") {
			return proto.NewError("ERR syntax error")
		}
		withScores = true
	}
	h.recordKeyspaceLookups(keys)
	members, err := h.Db.ZDiff(keys)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(members) == 0 {
		return &proto.Array{Args: [][]byte{}}
	}
	if withScores {
		return zrangeWithScoresReply(state, members)
	}
	result := make([][]byte, len(members))
	for i, m := range members {
		result[i] = []byte(m.Member)
	}
	return &proto.Array{Args: result}
}

// handleZLEXCOUNT 实现 ZLEXCOUNT 命令
func (h *Handler) handleZLEXCOUNT(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// ZLEXCOUNT key min max
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zlexcount' command")
	}
	zSetName := string(args[0])
	if resp := h.checkAndHandleRedirect(state, zSetName); resp != nil {
		return resp
	}
	min := string(args[1])
	max := string(args[2])
	count, err := h.Db.ZLexCount(zSetName, min, max)
	if err != nil {
		return wrapStoreError(err)
	}
	if count == 0 {
		if exists, err := h.Db.Exists(zSetName); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(count)
}

// handleZRANGEBYLEX 实现 ZRANGEBYLEX 命令
func (h *Handler) handleZRANGEBYLEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// ZRANGEBYLEX key min max [LIMIT offset count]
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zrangebylex' command")
	}
	zSetName := string(args[0])
	if resp := h.checkAndHandleRedirect(state, zSetName); resp != nil {
		return resp
	}
	min := string(args[1])
	max := string(args[2])
	offset := 0
	count := -1
	var err error
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "LIMIT":
			if i+2 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			offset, err = strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			count, err = strconv.Atoi(string(args[i+2]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	h.recordKeyspaceLookup(zSetName)
	members, err := h.Db.ZRangeByLex(store.ZRangeByLexOptions{
		ZSetName: zSetName,
		Min:      min,
		Max:      max,
		Offset:   offset,
		Count:    count,
	})
	if err != nil {
		return wrapStoreError(err)
	}
	result := make([][]byte, len(members))
	for i, m := range members {
		result[i] = []byte(m)
	}
	return &proto.Array{Args: result}
}

// handleZREVRANGEBYLEX 实现 ZREVRANGEBYLEX 命令
func (h *Handler) handleZREVRANGEBYLEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// ZREVRANGEBYLEX key max min [LIMIT offset count]
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'zrevrangebylex' command")
	}
	zSetName := string(args[0])
	if resp := h.checkAndHandleRedirect(state, zSetName); resp != nil {
		return resp
	}
	max := string(args[1])
	min := string(args[2])
	offset := 0
	count := -1
	var err error
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "LIMIT":
			if i+2 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			offset, err = strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			count, err = strconv.Atoi(string(args[i+2]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	h.recordKeyspaceLookup(zSetName)
	members, err := h.Db.ZRevRangeByLex(store.ZRevRangeByLexOptions{
		ZSetName: zSetName,
		Max:      max,
		Min:      min,
		Offset:   offset,
		Count:    count,
	})
	if err != nil {
		return wrapStoreError(err)
	}
	result := make([][]byte, len(members))
	for i, m := range members {
		result[i] = []byte(m)
	}
	return &proto.Array{Args: result}
}

// handleZREMRANGEBYLEX 实现 ZREMRANGEBYLEX 命令
func (h *Handler) handleZREMRANGEBYLEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// ZREMRANGEBYLEX key min max
	if len(args) != 3 {
		return proto.NewError("ERR wrong number of arguments for 'zremrangebylex' command")
	}
	zSetName := string(args[0])
	if resp := h.checkAndHandleRedirect(state, zSetName); resp != nil {
		return resp
	}
	min := string(args[1])
	max := string(args[2])
	h.markDirtyKeys(state, zSetName)
	removed, err := h.Db.ZRemRangeByLex(zSetName, min, max)
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.NewInteger(removed)
}

// handleZSCAN 实现 ZSCAN 命令
func (h *Handler) handleZSCAN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// ZSCAN key cursor [MATCH pattern] [COUNT count]
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'zscan' command")
	}
	zSetName := string(args[0])
	if resp := h.checkAndHandleRedirect(state, zSetName); resp != nil {
		return resp
	}
	cursor, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		return proto.NewError("ERR invalid cursor")
	}
	pattern := ""
	count := 10
	// Parse optional MATCH and COUNT (strict, like Redis SCAN family).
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
			c, cErr := strconv.Atoi(string(args[i+1]))
			if cErr != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if c <= 0 {
				return proto.NewError("ERR syntax error")
			}
			count = c
			i++
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	result, err := h.Db.ZScan(
		zSetName,
		cursor,
		pattern,
		count,
	)
	if err != nil {
		return wrapStoreError(err)
	}
	if len(result.Members) == 0 {
		if exists, err := h.Db.Exists(zSetName); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	// 返回格式: [cursor, [member1, score1, member2, score2, ...]]
	membersArray := make([][]byte, len(result.Members)*2)
	for i, m := range result.Members {
		membersArray[i*2] = []byte(m.Member)
		membersArray[i*2+1] = []byte(formatScore(m.Score))
	}
	return &proto.NestedArray{
		Elems: []proto.RESP{
			proto.NewBulkString([]byte(strconv.FormatUint(result.Cursor, 10))),
			&proto.Array{Args: membersArray},
		},
	}
}

// handleZRANGESTORE 实现 ZRANGESTORE 命令
type zrangeStoreOptions struct {
	dstKey       string
	srcKey       string
	min          string
	max          string
	byScore      bool
	byLex        bool
	rev          bool
	limitOffset  int64
	limitCount   int64
	minScore     float64
	maxScore     float64
	minExclusive bool
	maxExclusive bool
}

// parseZRangeStoreOptions validates and parses ZRANGESTORE arguments.
func parseZRangeStoreOptions(args [][]byte) (zrangeStoreOptions, proto.RESP) {
	opts := zrangeStoreOptions{limitCount: -1}
	if len(args) < 4 {
		return opts, proto.NewError("ERR wrong number of arguments for 'zrangestore' command")
	}
	opts.dstKey = string(args[0])
	opts.srcKey = string(args[1])
	opts.min = string(args[2])
	opts.max = string(args[3])
	limitGiven := false
	i := 4
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "BYSCORE":
			opts.byScore = true
			i++
		case "BYLEX":
			opts.byLex = true
			i++
		case "REV":
			opts.rev = true
			i++
		case "LIMIT":
			if i+2 >= len(args) {
				return opts, proto.NewError("ERR syntax error")
			}
			offset, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return opts, proto.NewError("ERR value is not an integer or out of range")
			}
			count, err := strconv.ParseInt(string(args[i+2]), 10, 64)
			if err != nil {
				return opts, proto.NewError("ERR value is not an integer or out of range")
			}
			opts.limitOffset = offset
			opts.limitCount = count
			limitGiven = true
			i += 3
		case "WITHSCORES":
			// Redis 7.4 accepts WITHSCORES for ZRANGESTORE (deprecated no-op).
			i++
		default:
			return opts, proto.NewError("ERR syntax error")
		}
	}
	if opts.byScore && opts.byLex {
		return opts, proto.NewError("ERR syntax error")
	}
	if limitGiven && !opts.byScore && !opts.byLex {
		return opts, proto.NewError("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX")
	}
	if opts.byScore {
		minArg, maxArg := opts.min, opts.max
		if opts.rev {
			minArg, maxArg = opts.max, opts.min
		}
		var err error
		opts.minScore, opts.minExclusive, err = parseScoreExclusive(minArg)
		if err != nil {
			return opts, proto.NewError("ERR min value is not a float")
		}
		opts.maxScore, opts.maxExclusive, err = parseScoreExclusive(maxArg)
		if err != nil {
			return opts, proto.NewError("ERR max value is not a float")
		}
	}
	if opts.byLex {
		// With REV the caller passes max then min; validate both bounds.
		minArg, maxArg := opts.min, opts.max
		if opts.rev {
			minArg, maxArg = opts.max, opts.min
		}
		if err := store.ValidateLexBound(minArg); err != nil {
			return opts, proto.NewError(err.Error())
		}
		if err := store.ValidateLexBound(maxArg); err != nil {
			return opts, proto.NewError(err.Error())
		}
	}
	if !opts.byScore && !opts.byLex {
		if _, err := strconv.ParseInt(opts.min, 10, 64); err != nil {
			return opts, proto.NewError("ERR min value is not an integer")
		}
		if _, err := strconv.ParseInt(opts.max, 10, 64); err != nil {
			return opts, proto.NewError("ERR max value is not an integer")
		}
	}
	return opts, nil
}

// handleZRANGESTORE implements ZRANGESTORE atomically via the store method.
func (h *Handler) handleZRANGESTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	opts, errResp := parseZRangeStoreOptions(args)
	if errResp != nil {
		return errResp
	}
	if resp := h.checkAndHandleMultiKeyRedirect([]string{opts.dstKey, opts.srcKey}); resp != nil {
		return resp
	}
	count, err := h.Db.ZRangeStore(store.ZRangeStoreOptions{
		DstKey:       opts.dstKey,
		SrcKey:       opts.srcKey,
		Min:          opts.min,
		Max:          opts.max,
		ByScore:      opts.byScore,
		ByLex:        opts.byLex,
		Rev:          opts.rev,
		LimitOffset:  opts.limitOffset,
		LimitCount:   opts.limitCount,
		MinScore:     opts.minScore,
		MaxScore:     opts.maxScore,
		MinExclusive: opts.minExclusive,
		MaxExclusive: opts.maxExclusive,
	})
	if err != nil {
		return wrapStoreError(err)
	}
	h.markDirtyKeys(state, opts.dstKey)
	return proto.NewInteger(count)
}
