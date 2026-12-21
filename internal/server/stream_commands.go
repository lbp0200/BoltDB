package server

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// handleXADD 实现 XADD 命令
func (h *Handler) handleXADD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		// ST-03：Redis 对字段数不足统一报 arity（小写命令名）
		return proto.NewError("ERR wrong number of arguments for 'xadd' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	var opts store.StreamXAddOptions
	var id string
	fields := make(map[string]string)

	// Parse options (MAXLEN / MINID / NOMKSTREAM 在 ID 之前；未知 token 即 ID)
	i := 1
parseOptions:
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "NOMKSTREAM":
			opts.NoMkStream = true
			i++
		case "MAXLEN":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			approx := false
			j := i + 1
			if string(args[j]) == "~" {
				approx = true
				j++
			}
			if j >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			maxlen, err := strconv.ParseInt(string(args[j]), 10, 64)
			if err != nil || maxlen < 0 {
				// ST-54：负数 MAXLEN 与 Redis 文案对齐
				return proto.NewError("ERR The MAXLEN argument must be >= 0.")
			}
			if approx {
				opts.MaxLenApprox = 1
			}
			opts.MaxLen = maxlen
			opts.MaxLenSet = true
			i = j + 1
		case "MINID":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			opts.MinID = string(args[i+1])
			i += 2
		default:
			break parseOptions
		}
	}
	if i >= len(args) {
		return proto.NewError("ERR wrong number of arguments for 'xadd' command")
	}

	// ID (e.g. "*" or explicit "1234567890-0")
	idPos := i
	id = string(args[i])
	// ID 有效性优先于字段奇偶检查（Redis：无效 ID 报 invalid stream ID）
	if id != "*" && !strings.HasSuffix(id, "-*") {
		if _, _, idErr := store.ParseStreamIDForServer(id); idErr != nil {
			return proto.NewError(idErr.Error())
		}
	}
	i++

	// Remaining args are field-value pairs（必须成对，ST-03）
	if (len(args)-i)%2 != 0 {
		return proto.NewError("ERR wrong number of arguments for 'xadd' command")
	}
	order := make([]string, 0, (len(args)-i)/2)
	values := make([]string, 0, (len(args)-i)/2)
	for ; i+1 < len(args); i += 2 {
		field := string(args[i])
		value := string(args[i+1])
		fields[field] = value
		order = append(order, field)
		values = append(values, value)
	}
	opts.FieldOrder = order
	opts.FieldValues = values

	h.markDirtyKeys(state, key)
	resultID, created, err := h.Db.XAdd(
		key,
		opts,
		id,
		fields,
	)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		if errors.Is(err, store.ErrStreamNotFound) {
			// NOMKSTREAM：stream 不存在 → nil（Redis 语义，非错误）
			return proto.NewBulkString(nil)
		}
		return wrapLogError(err)
	}
	if !created {
		return proto.NewBulkString(nil)
	}
	if h.Replication != nil && h.Replication.IsMaster() && id == "*" {
		args[idPos] = []byte(resultID)
	}
	return proto.NewBulkString([]byte(resultID))
}

// handleXLEN 实现 XLEN 命令
func (h *Handler) handleXLEN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'XLEN' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	length, err := h.Db.XLen(key)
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
	return proto.NewInteger(length)
}

// handleXREAD 实现 XREAD 命令
func (h *Handler) handleXREAD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	var count int64 = 0
	var block int64 = -1

	// Parse options
	i := 0
	if i < len(args) && strings.EqualFold(string(args[i]), "COUNT") {
		if i+1 >= len(args) {
			return proto.NewError("ERR syntax error")
		}
		c, err := strconv.ParseInt(string(args[i+1]), 10, 64)
		if err != nil {
			return proto.NewError("ERR value is not an integer")
		}
		count = c
		i += 2
	}
	if i < len(args) && strings.EqualFold(string(args[i]), "BLOCK") {
		if i+1 >= len(args) {
			return proto.NewError("ERR syntax error")
		}
		// block=-1 doubles as the "no BLOCK given" sentinel below, so an
		// explicit negative must be rejected here rather than wrapped around.
		b, bResp, bOk := parseXreadBlockMs(args[i+1])
		if !bOk {
			return bResp
		}
		block = b
		i += 2
	}

	// Check for STREAMS
	if i >= len(args) || !strings.EqualFold(string(args[i]), "STREAMS") {
		// ST-18：与 Redis 8 对齐——无 STREAMS 关键字报 arity
		return proto.NewError("ERR wrong number of arguments for 'xread' command")
	}
	i++

	// Parse stream IDs
	// Format: key1 id1 key2 id2 ...
	remaining := len(args) - i
	if remaining < 2 {
		return proto.NewError("ERR wrong number of arguments for 'xread' command")
	}
	if remaining%2 != 0 {
		return proto.NewError(
			"ERR Unbalanced 'xread' list of streams: " +
				"for each stream key an ID or '$' must be specified.")
	}
	// Redis 语法：STREAMS key [key ...] id [id ...]——先所有 key，后所有 ID
	numStreams := remaining / 2
	streamKeys := make([]string, numStreams)
	streamIDs := make([]string, numStreams)
	for j := range numStreams {
		streamKeys[j] = string(args[i+j])
	}
	for j := range numStreams {
		streamIDs[j] = string(args[i+numStreams+j])
	}
	if resp := h.checkAndHandleMultiKeyRedirect(streamKeys); resp != nil {
		return resp
	}

	// Combine keys and IDs
	allArgs := make([]string, 0)
	for j := range numStreams {
		allArgs = append(allArgs, streamKeys[j])
		allArgs = append(allArgs, streamIDs[j])
	}

	if block >= 0 {
		state.blocking.Store(true)
	}
	results, err := h.Db.XRead(
		state.blockCtx(),
		count,
		block,
		allArgs...,
	)
	if block >= 0 {
		state.blocking.Store(false)
	}
	if err != nil {
		// redis-server 8.2.1 empirically records TWO lookups per stream key
		// on the success path, but aborts after a single lookup when it
		// errors (e.g. NOGROUP); replicate both behaviors for INFO parity.
		for _, k := range streamKeys {
			h.recordKeyspaceLookup(k)
		}
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	for _, k := range streamKeys {
		h.recordKeyspaceLookup(k)
		h.recordKeyspaceLookup(k)
	}

	// Format response
	if len(results) == 0 {
		// XREAD 无数据（key 不存在 / 无新条目 / BLOCK 超时）→ Redis 回 nil 数组
		// （RESP2 *-1，RESP3 _），修正 ST-17 此前误置的空数组。
		return h.nilArrayOrNull(state)
	}
	streamResults := make([]proto.RESP, 0, len(results))
	for _, streamMap := range results {
		for streamKey, entries := range streamMap {
			entriesResp := make([]proto.RESP, 0, len(entries))
			for _, entry := range entries {
				fieldsResp := make([]proto.RESP, 0, len(entry.Fields)*2)
				for _, fv := range entry.OrderedFields() {
					fieldsResp = append(fieldsResp,
						proto.NewBulkString([]byte(fv[0])),
						proto.NewBulkString([]byte(fv[1])),
					)
				}
				entriesResp = append(entriesResp, &proto.NestedArray{Elems: []proto.RESP{
					proto.NewBulkString([]byte(entry.ID)),
					&proto.NestedArray{Elems: fieldsResp},
				}})
			}
			streamResults = append(streamResults, &proto.NestedArray{Elems: []proto.RESP{
				proto.NewBulkString([]byte(streamKey)),
				&proto.NestedArray{Elems: entriesResp},
			}})
		}
	}
	// RESP3: XREAD must be a Map of stream name → entries. The map is a
	// flat [key, value, ...] list, so unwrap the [key, entries] pairs.
	if state.respVersion == 3 {
		flat := make([]proto.RESP, 0, len(streamResults)*2)
		for _, pair := range streamResults {
			if pairArr, ok := pair.(*proto.NestedArray); ok && len(pairArr.Elems) == 2 {
				flat = append(flat, pairArr.Elems[0], pairArr.Elems[1])
			}
		}
		return &proto.Map{Elems: flat}
	}
	return &proto.NestedArray{Elems: streamResults}
}

// handleXRANGE 实现 XRANGE 命令
func (h *Handler) handleXRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'xrange' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	start := string(args[1])
	stop := string(args[2])
	count := int64(-1) // 未指定 = 不限制（store 层 <0 语义）

	// Parse COUNT option（严格：多余参数报 syntax error；负数报 out of range）
	if len(args) > 3 {
		if !strings.EqualFold(string(args[3]), "COUNT") || len(args) > 5 {
			return proto.NewError("ERR syntax error")
		}
		if len(args) == 5 {
			c, err := strconv.ParseInt(string(args[4]), 10, 64)
			if err != nil || c < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			count = c
		}
	}

	entries, err := h.Db.XRange(
		key,
		start,
		stop,
		count,
	)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	keyExists := false
	if len(entries) == 0 {
		exists, existsErr := h.Db.Exists(key)
		if existsErr != nil {
			return wrapStoreError(existsErr)
		}
		keyExists = exists
		if exists {
			h.recordKeyspaceHit()
		} else {
			h.recordKeyspaceMiss()
		}
	} else {
		h.recordKeyspaceHit()
	}

	// XRANGE returns [[entryID, [field, value, ...]], ...]
	// go-redis parses nested arrays as flat when structure is [id, [fields...]]
	// Format expected by test: [[id1, field1, value1], [id2, field2, value2]]
	if len(entries) == 0 {
		// Redis：存在的流 + COUNT 0 回 nil array / RESP3 Null；缺失流仍回空数组。
		if count == 0 && keyExists {
			return h.nilArrayOrNull(state)
		}
		return &proto.Array{Args: [][]byte{}}
	}
	resultElems := []proto.RESP{}
	for _, entry := range entries {
		fieldElems := []proto.RESP{}
		for _, fv := range entry.OrderedFields() {
			bsK := proto.BulkString(fv[0])
			bsV := proto.BulkString(fv[1])
			fieldElems = append(fieldElems, &bsK, &bsV)
		}
		bsID := proto.BulkString(entry.ID)
		// Entry: [id, [field, value, ...]]
		resultElems = append(resultElems, &proto.NestedArray{
			Elems: []proto.RESP{
				&bsID,
				&proto.NestedArray{Elems: fieldElems},
			},
		})
	}
	return &proto.NestedArray{Elems: resultElems}
}

// handleXREVRANGE 实现 XREVRANGE 命令
func (h *Handler) handleXREVRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'xrevrange' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	start := string(args[1])
	stop := string(args[2])
	count := int64(-1) // 未指定 = 不限制（store 层 <0 语义）

	// Parse COUNT option（严格：多余参数报 syntax error；负数报 out of range）
	if len(args) > 3 {
		if !strings.EqualFold(string(args[3]), "COUNT") || len(args) > 5 {
			return proto.NewError("ERR syntax error")
		}
		if len(args) == 5 {
			c, err := strconv.ParseInt(string(args[4]), 10, 64)
			if err != nil || c < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			count = c
		}
	}

	entries, err := h.Db.XRevRange(
		key,
		start,
		stop,
		count,
	)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	keyExists := false
	if len(entries) == 0 {
		exists, existsErr := h.Db.Exists(key)
		if existsErr != nil {
			return wrapStoreError(existsErr)
		}
		keyExists = exists
		if exists {
			h.recordKeyspaceHit()
		} else {
			h.recordKeyspaceMiss()
		}
	} else {
		h.recordKeyspaceHit()
	}

	// XREVRANGE returns [[entryID, [field, value, ...]], ...] (reverse order)
	if len(entries) == 0 {
		if count == 0 && keyExists {
			return h.nilArrayOrNull(state)
		}
		return &proto.Array{Args: [][]byte{}}
	}
	resultElems := []proto.RESP{}
	for _, entry := range entries {
		fieldElems := []proto.RESP{}
		for _, fv := range entry.OrderedFields() {
			bsK := proto.BulkString(fv[0])
			bsV := proto.BulkString(fv[1])
			fieldElems = append(fieldElems, &bsK, &bsV)
		}
		bsID := proto.BulkString(entry.ID)
		resultElems = append(resultElems, &proto.NestedArray{
			Elems: []proto.RESP{
				&bsID,
				&proto.NestedArray{Elems: fieldElems},
			},
		})
	}
	return &proto.NestedArray{Elems: resultElems}
}

// handleXDEL 实现 XDEL 命令
func (h *Handler) handleXDEL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'XDEL' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	ids := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		ids[i-1] = string(args[i])
	}
	h.markDirtyKeys(state, key)
	deleted, err := h.Db.XDel(key, ids...)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	return proto.NewInteger(deleted)
}

// handleXACK 实现 XACK 命令
func (h *Handler) handleXACK(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'XACK' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	group := string(args[1])
	ids := make([]string, len(args)-2)
	for i := 2; i < len(args); i++ {
		ids[i-2] = string(args[i])
	}
	acknowledged, err := h.Db.XAck(key, group, ids...)
	if err != nil {
		return wrapStoreError(err)
	}
	return proto.NewInteger(acknowledged)
}

// handleXGROUP 实现 XGROUP 命令
func (h *Handler) handleXGROUP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'XGROUP' command")
	}
	subcommand := strings.ToUpper(string(args[0]))

	// All XGROUP subcommands access the stream key at args[1]
	if len(args) >= 2 {
		key := string(args[1])
		if resp := h.checkAndHandleRedirect(state, key); resp != nil {
			return resp
		}
	}

	switch subcommand {
	case "CREATE":
		if len(args) < 4 {
			return proto.NewError("ERR wrong number of arguments for 'xgroup|create' command")
		}
		key := string(args[1])
		group := string(args[2])
		startID := string(args[3])
		// MKSTREAM：stream 不存在时自动创建空流（Redis 语义）
		// ENTRIESREAD <n>：接受（值忽略）
		mkStream := false
		for i := 4; i < len(args); i++ {
			opt := strings.ToUpper(string(args[i]))
			switch opt {
			case "MKSTREAM":
				mkStream = true
			case "ENTRIESREAD":
				if i+1 >= len(args) {
					return proto.NewError("ERR syntax error")
				}
				i++
			default:
				return proto.NewError("ERR syntax error")
			}
		}
		h.markDirtyKeys(state, key)
		err := h.Db.XGroupCreate(key, group, startID, mkStream)
		if err != nil {
			return h.xgroupError(err)
		}
		return proto.OK
	case "DESTROY":
		if len(args) < 3 {
			return proto.NewError("ERR wrong number of arguments for 'xgroup|destroy' command")
		}
		key := string(args[1])
		group := string(args[2])
		h.markDirtyKeys(state, key)
		destroyed, err := h.Db.XGroupDestroy(key, group)
		if err != nil {
			return h.xgroupError(err)
		}
		if destroyed {
			return proto.NewInteger(1)
		}
		return proto.NewInteger(0)
	case "SETID":
		if len(args) < 4 {
			return proto.NewError("ERR wrong number of arguments for 'xgroup|setid' command")
		}
		key := string(args[1])
		group := string(args[2])
		id := string(args[3])
		for i := 4; i < len(args); i++ {
			opt := strings.ToUpper(string(args[i]))
			switch opt {
			case "ENTRIESREAD":
				if i+1 >= len(args) {
					return proto.NewError("ERR syntax error")
				}
				i++
			default:
				return proto.NewError("ERR syntax error")
			}
		}
		h.markDirtyKeys(state, key)
		err := h.Db.XGroupSetID(key, group, id)
		if err != nil {
			return h.xgroupError(err)
		}
		return proto.OK
	case "DELCONSUMER":
		if len(args) < 4 {
			return proto.NewError("ERR wrong number of arguments for 'xgroup|delconsumer' command")
		}
		key := string(args[1])
		group := string(args[2])
		consumer := string(args[3])
		h.markDirtyKeys(state, key)
		removed, err := h.Db.XGroupDelConsumer(key, group, consumer)
		if err != nil {
			return h.xgroupError(err)
		}
		return proto.NewInteger(removed)
	case "CREATECONSUMER":
		// XGROUP CREATECONSUMER key group consumer — 显式创建消费者，
		// 返回 1 = 新建，0 = 已存在（Redis 语义）。
		if len(args) < 4 {
			return proto.NewError("ERR wrong number of arguments for 'xgroup|createconsumer' command")
		}
		key := string(args[1])
		group := string(args[2])
		consumer := string(args[3])
		h.markDirtyKeys(state, key)
		created, err := h.Db.XGroupCreateConsumer(key, group, consumer)
		if err != nil {
			return h.xgroupError(err)
		}
		return proto.NewInteger(created)
	case "HELP":
		return &proto.Array{Args: [][]byte{
			[]byte("XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:"),
			[]byte("CREATE <key> <groupname> <id|$> [option]"),
			[]byte("    Create a new consumer group. Options are:"),
			[]byte("    * MKSTREAM"),
			[]byte("      Create the empty stream if it does not exist."),
			[]byte("    * ENTRIESREAD entries_read"),
			[]byte("      Set the group's entries_read counter (internal use)."),
			[]byte("CREATECONSUMER <key> <groupname> <consumer>"),
			[]byte("    Create a new consumer in the specified group."),
			[]byte("DELCONSUMER <key> <groupname> <consumer>"),
			[]byte("    Remove the specified consumer."),
			[]byte("DESTROY <key> <groupname>"),
			[]byte("    Remove the specified group."),
			[]byte("SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]"),
			[]byte("    Set the current group ID and entries_read counter."),
			[]byte("HELP"),
			[]byte("    Print this help."),
		}}
	default:
		// ST-23：未知子命令与 Redis 8 文案对齐
		return proto.NewError("ERR unknown subcommand '" + string(args[0]) + "'. Try XGROUP HELP.")
	}
}

// xgroupError 统一包装 XGROUP 路径错误（WRONGTYPE/NOGROUP 变体/BUSYGROUP/ID 格式）。
func (h *Handler) xgroupError(err error) proto.RESP {
	if errors.Is(err, store.ErrWrongType) {
		return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
	}
	if errors.Is(err, store.ErrBusyGroup) {
		return proto.NewError(err.Error())
	}
	if errors.Is(err, store.ErrXGroupKeyRequired) {
		return proto.NewError(err.Error())
	}
	if ncg, ok := errors.AsType[*store.ErrNoSuchConsumerGroup](err); ok {
		return proto.NewError(ncg.Error())
	}
	if errors.Is(err, store.ErrInvalidStreamID) {
		return proto.NewError(err.Error())
	}
	return wrapLogError(err)
}

// xReadGroupArgs holds parsed XREADGROUP options and stream IDs.
type xReadGroupArgs struct {
	group      string
	consumer   string
	count      int64
	block      int64
	noAck      bool
	streamKeys []string
	streamIDs  []string
}

// parseXReadGroupArgs parses XREADGROUP arguments.
func parseXReadGroupArgs(args [][]byte) (xReadGroupArgs, proto.RESP) {
	out := xReadGroupArgs{block: -1}
	groupIdx := -1
	for i := range args {
		if strings.EqualFold(string(args[i]), "GROUP") {
			groupIdx = i
			break
		}
	}
	if groupIdx < 0 {
		return out, proto.NewError("ERR syntax error, missing GROUP keyword")
	}

	i := 0
	for i < groupIdx {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "COUNT":
			if i+1 >= groupIdx {
				return out, proto.NewError("ERR syntax error")
			}
			c, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return out, proto.NewError("ERR value is not an integer")
			}
			out.count = c
			i += 2
		case "BLOCK":
			if i+1 >= groupIdx {
				return out, proto.NewError("ERR syntax error")
			}
			b, bResp, bOk := parseXreadBlockMs(args[i+1])
			if !bOk {
				return out, bResp
			}
			out.block = b
			i += 2
		default:
			return out, proto.NewError("ERR syntax error")
		}
	}

	if groupIdx+2 >= len(args) {
		return out, proto.NewError("ERR syntax error")
	}
	out.group = string(args[groupIdx+1])
	out.consumer = string(args[groupIdx+2])
	i = groupIdx + 3

	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		if opt == "STREAMS" {
			break
		}
		switch opt {
		case "COUNT":
			if i+1 >= len(args) {
				return out, proto.NewError("ERR syntax error")
			}
			c, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return out, proto.NewError("ERR value is not an integer")
			}
			out.count = c
			i += 2
		case "BLOCK":
			if i+1 >= len(args) {
				return out, proto.NewError("ERR syntax error")
			}
			b, bResp, bOk := parseXreadBlockMs(args[i+1])
			if !bOk {
				return out, bResp
			}
			out.block = b
			i += 2
		case "NOACK":
			// NOACK：读取后立即确认，消息不留在 PEL（Redis 语义）
			out.noAck = true
			i++
		default:
			return out, proto.NewError("ERR syntax error")
		}
	}

	if i >= len(args) || !strings.EqualFold(string(args[i]), "STREAMS") {
		return out, proto.NewError("ERR syntax error, missing STREAMS keyword")
	}
	i++

	remaining := len(args) - i
	if remaining < 2 || remaining%2 != 0 {
		return out, proto.NewError(
			"ERR Unbalanced 'xreadgroup' list of streams: " +
				"for each stream key an ID or '>' must be specified.")
	}
	// Redis 语法：STREAMS key [key ...] id [id ...]——先所有 key，后所有 ID
	numStreams := remaining / 2
	out.streamKeys = make([]string, numStreams)
	out.streamIDs = make([]string, numStreams)
	for j := range numStreams {
		out.streamKeys[j] = string(args[i+j])
	}
	for j := range numStreams {
		out.streamIDs[j] = string(args[i+numStreams+j])
	}
	return out, nil
}

// formatXReadGroupResponse builds the XREADGROUP reply for RESP2/RESP3.
func (h *Handler) formatXReadGroupResponse(state *connState, results []map[string][]store.StreamEntry) proto.RESP {
	response := []proto.RESP{}
	for _, streamMap := range results {
		for streamKey, entries := range streamMap {
			entryArrayElems := []proto.RESP{}
			for _, entry := range entries {
				fieldElems := []proto.RESP{}
				for _, fv := range entry.OrderedFields() {
					bsK := proto.BulkString(fv[0])
					bsV := proto.BulkString(fv[1])
					fieldElems = append(fieldElems, &bsK, &bsV)
				}
				bsID := proto.BulkString(entry.ID)
				entryArrayElems = append(entryArrayElems, &proto.NestedArray{
					Elems: []proto.RESP{&bsID, &proto.NestedArray{Elems: fieldElems}},
				})
			}
			bsKey := proto.BulkString(streamKey)
			response = append(response, &proto.NestedArray{
				Elems: []proto.RESP{
					&bsKey,
					&proto.NestedArray{Elems: entryArrayElems},
				},
			})
		}
	}
	if len(response) == 0 {
		// XREADGROUP `>` 无新消息（含 key 不存在）→ Redis 回 nil 数组
		// （RESP2 *-1，RESP3 _）；具体 ID 的 PEL 读不会走此分支（流必现）。
		return h.nilArrayOrNull(state)
	}
	// RESP3: XREADGROUP must be a Map of stream name → entries. The map is
	// a flat [key, value, ...] list, so unwrap the [key, entries] pairs.
	if state.respVersion == 3 {
		flat := make([]proto.RESP, 0, len(response)*2)
		for _, pair := range response {
			if pairArr, ok := pair.(*proto.NestedArray); ok && len(pairArr.Elems) == 2 {
				flat = append(flat, pairArr.Elems[0], pairArr.Elems[1])
			}
		}
		return &proto.Map{Elems: flat}
	}
	return &proto.NestedArray{Elems: response}
}

// handleXREADGROUP 实现 XREADGROUP 命令
func (h *Handler) handleXREADGROUP(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	parsed, errResp := parseXReadGroupArgs(args)
	if errResp != nil {
		return errResp
	}
	if resp := h.checkAndHandleMultiKeyRedirect(parsed.streamKeys); resp != nil {
		return resp
	}

	if parsed.block >= 0 {
		state.blocking.Store(true)
	}
	results, err := h.Db.XReadGroup(state.blockCtx(), store.XReadGroupOptions{
		Group:    parsed.group,
		Consumer: parsed.consumer,
		Count:    parsed.count,
		Block:    parsed.block,
		Keys:     parsed.streamKeys,
		IDs:      parsed.streamIDs,
	})
	if parsed.block >= 0 {
		state.blocking.Store(false)
	}
	if err != nil {
		// Same single-lookup-on-error behavior as XREAD.
		for _, k := range parsed.streamKeys {
			h.recordKeyspaceLookup(k)
		}
		if noGroup, ok := errors.AsType[*store.ErrNOGroup](err); ok {
			// redis appends a command-specific suffix on the XREADGROUP path
			return proto.NewError(noGroup.Error() + " in XREADGROUP with GROUP option")
		}
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	// Same double-lookup-per-key stats behavior as XREAD in redis-server 8.2.1.
	for _, k := range parsed.streamKeys {
		h.recordKeyspaceLookup(k)
		h.recordKeyspaceLookup(k)
	}

	// PEL / LastDeliveredID mutations must reach replicas (live XCLAIM/XACK)
	for _, k := range parsed.streamKeys {
		h.markDirtyKeys(state, k)
	}

	// NOACK：读取后立即确认，消息不留在 PEL（Redis 语义）
	if parsed.noAck {
		for _, result := range results {
			for streamKey, entries := range result {
				if len(entries) == 0 {
					continue
				}
				ids := make([]string, len(entries))
				for i, e := range entries {
					ids[i] = e.ID
				}
				if _, err := h.Db.XAck(streamKey, parsed.group, ids...); err != nil {
					return wrapLogError(err)
				}
			}
		}
	}
	return h.formatXReadGroupResponse(state, results)
}

// handleXCLAIM 实现 XCLAIM 命令。
// Redis 返回：默认 [[id, [field, value, ...]], ...]；JUSTID 时返回 [id, id, ...]。
// 选项解析（ID 之后）：IDLE/TIME/RETRYCOUNT/LASTID 带一参数，FORCE/JUSTID 无参数。
func (h *Handler) handleXCLAIM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 5 {
		return proto.NewError("ERR wrong number of arguments for 'xclaim' command")
	}
	key := string(args[0])
	group := string(args[1])
	consumer := string(args[2])
	minIdleTime, err := strconv.ParseInt(string(args[3]), 10, 64)
	if err != nil || minIdleTime < 0 {
		// ST-38：min-idle-time 无效/负数与 Redis 文案对齐
		return proto.NewError("ERR Invalid min-idle-time argument for XCLAIM")
	}
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}

	justID := false
	opts := store.XClaimOptions{MinIdleTime: minIdleTime}
	ids := make([]string, 0, len(args)-4)
	for i := 4; i < len(args); i++ {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "JUSTID":
			justID = true
		case "FORCE":
			opts.Force = true
		case "IDLE":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.IdleMS = v
			i++
		case "TIME":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.TimeMS = v
			i++
		case "RETRYCOUNT":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.RetryCount = v
			i++
		case "LASTID":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			opts.LastID = string(args[i+1])
			i++
		default:
			ids = append(ids, string(args[i]))
		}
	}
	if len(ids) == 0 {
		return proto.NewError("ERR wrong number of arguments for 'xclaim' command")
	}

	h.markDirtyKeys(state, key)
	claimed, err := h.Db.XClaim(
		key,
		group,
		consumer,
		opts,
		ids...,
	)
	// The key lookup happens before group resolution in redis, so the NOGROUP
	// error path still records a hit/miss for the key.
	h.recordKeyspaceLookup(key)
	if err != nil {
		if noGroup, ok := errors.AsType[*store.ErrNOGroup](err); ok {
			return proto.NewError(noGroup.Error())
		}
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}

	if justID {
		result := make([][]byte, len(claimed))
		for i, id := range claimed {
			result[i] = []byte(id)
		}
		return &proto.Array{Args: result}
	}

	// Full Redis entry shape: NestedArray of [id, NestedArray(field, value, ...)]
	entries := make([]proto.RESP, 0, len(claimed))
	for _, id := range claimed {
		entry, getErr := h.Db.GetStreamEntry(key, id)
		if getErr != nil || entry == nil {
			// 条目不存在（PEL 残留）：跳过（Redis 回复只含流内存在的条目）
			continue
		}
		fields := make([]proto.RESP, 0, len(entry.Fields)*2)
		for _, fv := range entry.OrderedFields() {
			fields = append(fields, proto.NewBulkString([]byte(fv[0])), proto.NewBulkString([]byte(fv[1])))
		}
		entries = append(entries, &proto.NestedArray{
			Elems: []proto.RESP{
				proto.NewBulkString([]byte(id)),
				&proto.NestedArray{Elems: fields},
			},
		})
	}
	return &proto.NestedArray{Elems: entries}
}

// handleXAUTOCLAIM 实现 XAUTOCLAIM 命令
func (h *Handler) handleXAUTOCLAIM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 5 {
		return proto.NewError("ERR wrong number of arguments for 'xautoclaim' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	group := string(args[1])
	consumer := string(args[2])
	minIdleTime, err := strconv.ParseInt(string(args[3]), 10, 64)
	if err != nil || minIdleTime < 0 {
		return proto.NewError("ERR Invalid min-idle-time argument for XAUTOCLAIM")
	}
	start := string(args[4])
	if _, _, serr := store.ParseStreamIDForServer(start); serr != nil {
		return proto.NewError(serr.Error())
	}

	// Parse options
	opts := store.XAutoClaimOptions{Count: 100, JustID: false}
	i := 5
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "COUNT":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			count, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer")
			}
			opts.Count = count
			i += 2
		case "JUSTID":
			opts.JustID = true
			i++
		case "IDLE":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.IdleMS = v
			i += 2
		case "TIME":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.TimeMS = v
			i += 2
		case "RETRYCOUNT":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			opts.RetryCount = v
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}

	h.markDirtyKeys(state, key)
	result, err := h.Db.XAutoClaim(
		key,
		group,
		consumer,
		minIdleTime,
		start,
		opts,
	)
	if err != nil {
		if noGroup, ok := errors.AsType[*store.ErrNOGroup](err); ok {
			return proto.NewError(noGroup.Error())
		}
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}

	// ST-43：Redis 7.0+ 三元素回复 [next-id, entries, deleted-ids]
	deletedElems := make([]proto.RESP, 0, len(result.DeletedIDs))
	for _, id := range result.DeletedIDs {
		deletedElems = append(deletedElems, proto.NewBulkString([]byte(id)))
	}

	if opts.JustID {
		entries := make([]proto.RESP, len(result.ClaimedIDs))
		for i, id := range result.ClaimedIDs {
			entries[i] = proto.NewBulkString([]byte(id))
		}
		return &proto.NestedArray{
			Elems: []proto.RESP{
				proto.NewBulkString([]byte(result.NextID)),
				&proto.NestedArray{Elems: entries},
				&proto.NestedArray{Elems: deletedElems},
			},
		}
	}

	entries := make([]proto.RESP, 0, len(result.Messages))
	for _, msg := range result.Messages {
		fields := make([]proto.RESP, 0, len(msg.Fields)*2)
		for _, fv := range msg.OrderedFields() {
			fields = append(fields, proto.NewBulkString([]byte(fv[0])), proto.NewBulkString([]byte(fv[1])))
		}
		entries = append(entries, &proto.NestedArray{
			Elems: []proto.RESP{
				proto.NewBulkString([]byte(msg.ID)),
				&proto.NestedArray{Elems: fields},
			},
		})
	}
	return &proto.NestedArray{
		Elems: []proto.RESP{
			proto.NewBulkString([]byte(result.NextID)),
			&proto.NestedArray{Elems: entries},
			&proto.NestedArray{Elems: deletedElems},
		},
	}
}

// handleXPENDING 实现 XPENDING 命令。
// 摘要：XPENDING key group → [count, min, max, [[consumer, count], ...]]
// 明细：XPENDING key group [IDLE <ms>] start end count [consumer]
// ST-31/32/33/34/35/36：NOGROUP、bulk count、有序、limit 0、ID 数值比较。
func (h *Handler) handleXPENDING(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'xpending' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	group := string(args[1])
	entries, err := h.Db.XPending(key, group)
	if err != nil {
		if ng, ok := errors.AsType[*store.ErrNOGroup](err); ok {
			return proto.NewError(ng.Error())
		}
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(entries) == 0 {
		if exists, err := h.Db.Exists(key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}

	// Extended form: [IDLE min-idle-time] start end count [consumer]
	if len(args) >= 5 {
		var minIdleTime int64
		idx := 2
		if strings.EqualFold(string(args[2]), "IDLE") {
			if len(args) < 7 {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[3]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			minIdleTime = v
			idx = 4
		}
		startID, endID := string(args[idx]), string(args[idx+1])
		limit, err := strconv.ParseInt(string(args[idx+2]), 10, 64)
		if err != nil || limit < 0 {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		var filterConsumer string
		if len(args) >= idx+4 {
			filterConsumer = string(args[idx+3])
		}
		// ID 数值比较（ST-36：跨位数 ID 不受字典序影响）
		var startTS, startSeq int64
		var endTS, endSeq int64
		if startID != "-" {
			ts, seq, perr := store.ParseStreamIDForServer(startID)
			if perr != nil {
				return proto.NewError(perr.Error())
			}
			startTS, startSeq = ts, seq
		} else {
			startTS = math.MinInt64
		}
		if endID != "+" {
			ts, seq, perr := store.ParseStreamIDForServer(endID)
			if perr != nil {
				return proto.NewError(perr.Error())
			}
			endTS, endSeq = ts, seq
		} else {
			endTS = math.MaxInt64
			endSeq = math.MaxInt64
		}
		if limit == 0 {
			return &proto.NestedArray{Elems: []proto.RESP{}}
		}
		now := time.Now().UnixNano() / int64(time.Millisecond)
		out := make([]proto.RESP, 0)
		for _, e := range entries {
			eTS, eSeq, _ := store.ParseStreamIDForServer(e.ID)
			if startID != "-" {
				if eTS < startTS || (eTS == startTS && eSeq < startSeq) {
					continue
				}
			}
			if endID != "+" {
				if eTS > endTS || (eTS == endTS && eSeq > endSeq) {
					continue
				}
			}
			if filterConsumer != "" && e.Consumer != filterConsumer {
				continue
			}
			idle := max(now-e.LastDelivery, 0)
			if minIdleTime > 0 && idle < minIdleTime {
				continue
			}
			out = append(out, &proto.NestedArray{Elems: []proto.RESP{
				proto.NewBulkString([]byte(e.ID)),
				proto.NewBulkString([]byte(e.Consumer)),
				proto.Integer(idle),
				proto.Integer(e.DeliveryCount),
			}})
			if limit > 0 && int64(len(out)) >= limit {
				break
			}
		}
		return &proto.NestedArray{Elems: out}
	}

	// Summary form：[count, min, max, [[consumer, count], ...]]
	// （consumer 的 count 为 bulk string——Redis 历史行为，ST-31）
	count := len(entries)
	var minID, maxID string
	consumerCounts := make(map[string]int64)
	for _, e := range entries {
		if minID == "" || compareStreamIDStrings(e.ID, minID) < 0 {
			minID = e.ID
		}
		if maxID == "" || compareStreamIDStrings(e.ID, maxID) > 0 {
			maxID = e.ID
		}
		consumerCounts[e.Consumer]++
	}
	consumers := make([]proto.RESP, 0, len(consumerCounts))
	names := make([]string, 0, len(consumerCounts))
	for n := range consumerCounts {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, n := range names {
		consumers = append(consumers, &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte(n)),
			proto.NewBulkString([]byte(strconv.FormatInt(consumerCounts[n], 10))),
		}})
	}
	var minResp, maxResp proto.RESP
	if minID == "" {
		minResp = nullOrNilBulk(state.respVersion)
		maxResp = nullOrNilBulk(state.respVersion)
	} else {
		minResp = proto.NewBulkString([]byte(minID))
		maxResp = proto.NewBulkString([]byte(maxID))
	}
	var consumersResp proto.RESP = &proto.NestedArray{Elems: consumers}
	if len(consumers) == 0 {
		// Redis：RESP2 nil array *-1 / RESP3 Null _。
		if state.respVersion == 3 {
			consumersResp = &proto.Null{}
		} else {
			consumersResp = proto.NilArray{}
		}
	}
	return &proto.NestedArray{Elems: []proto.RESP{
		proto.Integer(count),
		minResp,
		maxResp,
		consumersResp,
	}}
}

// nullOrNilBulk 按 RESP 版本选择空值类型（RESP3 Null `_`；RESP2 nil bulk `$-1`）。
func nullOrNilBulk(respVersion int) proto.RESP {
	if respVersion == 3 {
		return &proto.Null{}
	}
	return proto.NewBulkString(nil)
}

// compareStreamIDStrings 按 (ts, seq) 数值比较两个 stream ID 字符串。
func compareStreamIDStrings(a, b string) int {
	at, aseq, _ := store.ParseStreamIDForServer(a)
	bt, bseq, _ := store.ParseStreamIDForServer(b)
	if at != bt {
		if at < bt {
			return -1
		}
		return 1
	}
	if aseq != bseq {
		if aseq < bseq {
			return -1
		}
		return 1
	}
	return 0
}

// streamFirstLastEntries returns the first and last entry of a stream as
// [id, [field, value, ...]] RESP values, or RESP3 Null / nil bulk when the
// stream is empty (Redis XINFO STREAM reply shape).
func (h *Handler) streamFirstLastEntries(key string, respVersion int) (proto.RESP, proto.RESP) {
	nilResp := nullOrNilBulk(respVersion)
	entryResp := func(entries []store.StreamEntry) proto.RESP {
		if len(entries) == 0 {
			return nilResp
		}
		e := entries[0]
		fields := make([]proto.RESP, 0, len(e.Fields)*2)
		for k, v := range e.Fields {
			fields = append(fields, proto.NewBulkString([]byte(k)), proto.NewBulkString([]byte(v)))
		}
		return &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte(e.ID)),
			&proto.NestedArray{Elems: fields},
		}}
	}
	first, err := h.Db.XRange(
		key,
		"-",
		"+",
		1,
	)
	if err != nil {
		return nilResp, nilResp
	}
	last, err := h.Db.XRevRange(
		key,
		"+",
		"-",
		1,
	)
	if err != nil {
		return entryResp(first), nilResp
	}
	return entryResp(first), entryResp(last)
}

// handleXINFO 实现 XINFO 命令（ST-59/62/63/64/65/66）。
func (h *Handler) handleXINFO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'xinfo' command")
	}
	subcommand := strings.ToUpper(string(args[0]))

	switch subcommand {
	case "HELP":
		response := [][]byte{
			[]byte("XINFO <subcommand> [<arg> ...]"),
			[]byte("Returns information about streams and consumer groups."),
			[]byte(""),
			[]byte("XINFO STREAM <key> [FULL]"),
			[]byte("  -- Returns information about a stream."),
			[]byte(""),
			[]byte("XINFO GROUPS <key>"),
			[]byte("  -- Returns the consumer groups of a stream."),
			[]byte(""),
			[]byte("XINFO CONSUMERS <key> <group>"),
			[]byte("  -- Returns the consumers of a consumer group."),
		}
		return &proto.Array{Args: response}
	case "STREAM":
		return h.handleXInfoStream(subcommand, state, args)
	case "GROUPS":
		return h.handleXInfoGroups(subcommand, state, args)
	case "CONSUMERS":
		return h.handleXInfoConsumers(subcommand, state, args)
	default:
		return proto.NewError("ERR unknown subcommand '" + string(args[0]) + "'. Try XINFO HELP.")
	}
}

// handleXTRIM 实现 XTRIM 命令。
// ST-51~57：MAXLEN 负数文案、MAXLEN 0 全删、MAXLEN+MINID 互斥、
// LIMIT 依赖 ~、严格语法（不再接受裸数字）。
func (h *Handler) handleXTRIM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'xtrim' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}

	var maxLen int64 = -1
	var minID string
	var limit int64
	hasMaxLen, hasMinID, hasLimit := false, false, false
	approx := false

	i := 1
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "MAXLEN":
			if hasMaxLen || hasMinID {
				return xtrimIncompatibleError()
			}
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			j := i + 1
			if string(args[j]) == "~" {
				approx = true
				j++
			} else if string(args[j]) == "=" {
				j++
			}
			if j >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[j]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR The MAXLEN argument must be >= 0.")
			}
			maxLen = v
			hasMaxLen = true
			i = j + 1
		case "MINID":
			if hasMaxLen || hasMinID {
				return xtrimIncompatibleError()
			}
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			j := i + 1
			if string(args[j]) == "~" {
				approx = true
				j++
			} else if string(args[j]) == "=" {
				j++
			}
			if j >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			if _, _, err := store.ParseStreamIDForServer(string(args[j])); err != nil {
				return proto.NewError(err.Error())
			}
			minID = string(args[j])
			hasMinID = true
			i = j + 1
		case "LIMIT":
			if hasLimit {
				return proto.NewError("ERR syntax error")
			}
			if !approx {
				return proto.NewError(
					"ERR syntax error, LIMIT cannot be used without the special ~ option")
			}
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			v, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || v < 0 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			limit = v
			hasLimit = true
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	if !hasMaxLen && !hasMinID {
		return proto.NewError("ERR syntax error")
	}

	h.markDirtyKeys(state, key)
	trimmed, err := h.Db.XTrim(key, maxLen, minID, limit)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	return proto.NewInteger(trimmed)
}

// xtrimIncompatibleError 返回 MAXLEN/MINID 互斥错误。
func xtrimIncompatibleError() proto.RESP {
	return proto.NewError("ERR syntax error, MAXLEN and MINID options at the same time are not compatible")
}

// handleXACKDEL 实现 XACKDEL 命令（Redis 8.2+），确认并条件删除流条目
// XACKDEL key group [KEEPREF | DELREF | ACKED] IDS numids id [id ...]
func (h *Handler) handleXACKDEL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'XACKDEL' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	group := string(args[1])

	// Parse optional mode: KEEPREF | DELREF | ACKED
	mode := "KEEPREF"
	nextArg := strings.ToUpper(string(args[2]))
	if nextArg == "KEEPREF" || nextArg == "DELREF" || nextArg == "ACKED" {
		mode = nextArg
		// IDS keyword expected next
		if len(args) < 6 {
			return proto.NewError("ERR wrong number of arguments for 'XACKDEL' command")
		}
		if !strings.EqualFold(string(args[3]), "IDS") {
			return proto.NewError("ERR syntax error")
		}
		// Parse numids and ids
		numIDs, err := strconv.Atoi(string(args[4]))
		if err != nil || numIDs < 1 {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		if 5+numIDs > len(args) {
			return proto.NewError("ERR wrong number of arguments for 'XACKDEL' command")
		}
		ids := make([]string, numIDs)
		for i := range numIDs {
			ids[i] = string(args[5+i])
		}
		return h.executeXACKDEL(executeXACKDELOptions{
			State: state,
			Key:   key,
			Group: group,
			Mode:  mode,
			IDs:   ids,
		})
	}

	// Without mode keyword: args[2] should be "IDS"
	if nextArg != "IDS" {
		return proto.NewError("ERR syntax error")
	}
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'XACKDEL' command")
	}
	numIDs, err := strconv.Atoi(string(args[3]))
	if err != nil || numIDs < 1 {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	if 4+numIDs > len(args) {
		return proto.NewError("ERR wrong number of arguments for 'XACKDEL' command")
	}
	ids := make([]string, numIDs)
	for i := range numIDs {
		ids[i] = string(args[4+i])
	}
	return h.executeXACKDEL(executeXACKDELOptions{
		State: state,
		Key:   key,
		Group: group,
		Mode:  mode,
		IDs:   ids,
	})
}

// executeXACKDELOptions holds parameters for executeXACKDEL.
type executeXACKDELOptions struct {
	State *connState
	Key   string
	Group string
	Mode  string
	IDs   []string
}

// executeXACKDEL 执行 XACKDEL 的核心逻辑
func (h *Handler) executeXACKDEL(opts executeXACKDELOptions) proto.RESP {
	state := opts.State
	key := opts.Key
	group := opts.Group
	mode := opts.Mode
	ids := opts.IDs
	h.markDirtyKeys(state, key)

	// Step 1: Acknowledge in the consumer group
	acknowledged, err := h.Db.XAck(key, group, ids...)
	if err != nil {
		return wrapStoreError(err)
	}
	_ = acknowledged // we use per-id results instead

	// Step 2: Delete entries based on mode
	results := make([]proto.RESP, len(ids))
	switch mode {
	case "KEEPREF":
		// Delete from stream, keep PEL refs in other groups
		for i, id := range ids {
			deleted, err := h.Db.XDel(key, id)
			if err != nil {
				return wrapStoreError(err)
			}
			if deleted > 0 {
				results[i] = proto.NewInteger(1)
			} else {
				results[i] = proto.NewInteger(-1)
			}
		}
	case "DELREF":
		// Delete from stream + remove PEL refs from ALL groups
		for i, id := range ids {
			deleted, err := h.Db.XDel(key, id)
			if err != nil {
				return wrapStoreError(err)
			}
			// Always remove PEL refs from all groups, regardless of deletion
			if refErr := h.Db.XAckDelRemoveRefs(key, id); refErr != nil {
				logger.Logger.Warn().Err(refErr).Str("key", key).Str("id", id).
					Msg("XACKDEL: failed to remove PEL refs")
			}
			// Align with KEEPREF / Redis-style codes: 1 if stream entry
			// deleted, -1 if the ID was already missing.
			if deleted > 0 {
				results[i] = proto.NewInteger(1)
			} else {
				results[i] = proto.NewInteger(-1)
			}
		}
	case "ACKED":
		// Only delete if ALL consumer groups have acknowledged
		for i, id := range ids {
			allAcked, err := h.Db.XIsAckedByAllGroups(key, id)
			if err != nil {
				return wrapStoreError(err)
			}
			if allAcked {
				deleted, err := h.Db.XDel(key, id)
				if err != nil {
					return wrapStoreError(err)
				}
				if deleted > 0 {
					results[i] = proto.NewInteger(1)
				} else {
					results[i] = proto.NewInteger(-1)
				}
			} else {
				results[i] = proto.NewInteger(2) // acked but not deleted
			}
		}
	}
	return &proto.NestedArray{Elems: results}
}

// handleXDELEX 实现 XDELEX 命令，删除流条目（功能等同 XDEL）
func (h *Handler) handleXDELEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'XDELEX' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	ids := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		ids[i-1] = string(args[i])
	}
	h.markDirtyKeys(state, key)
	deleted, err := h.Db.XDel(key, ids...)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	return proto.NewInteger(deleted)
}

// handleXNACK 实现 XNACK 命令，释放 PEL 消息重新投递
// XNACK key group consumer id [id ...]
func (h *Handler) handleXNACK(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		return proto.NewError("ERR wrong number of arguments for 'XNACK' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	group := string(args[1])
	consumer := string(args[2])
	ids := make([]string, len(args)-3)
	for i := 3; i < len(args); i++ {
		ids[i-3] = string(args[i])
	}
	h.markDirtyKeys(state, key)
	released, err := h.Db.XNack(
		key,
		group,
		consumer,
		ids...,
	)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapStoreError(err)
	}
	return proto.NewInteger(released)
}

// handleXSETID 实现 XSETID 命令（内部复制命令）
// XSETID key last-id [ENTRIESADDED entries-added] [MAXDELETEDID max-deleted-id]
func (h *Handler) handleXSETID(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'XSETID' command")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	lastID := string(args[1])

	// Parse optional arguments
	var entriesAdded int64 = -1
	var maxDeletedID string
	i := 2
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "ENTRIESADDED":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			var err error
			entriesAdded, err = strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			i += 2
		case "MAXDELETEDID":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			maxDeletedID = string(args[i+1])
			i += 2
		default:
			return proto.NewError("ERR syntax error")
		}
	}

	h.markDirtyKeys(state, key)
	err := h.Db.XSetID(
		key,
		lastID,
		entriesAdded,
		maxDeletedID,
	)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapStoreError(err)
	}
	return proto.NewSimpleString("OK")
}

// handleXCFGSET 实现 XCFGSET 命令（IDMP 配置参数，内部命令）
func (h *Handler) handleXCFGSET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// XCFGSET is an internal Redis command; accept and return OK for compatibility
	if len(args) < 1 {
		return proto.NewError("ERR wrong number of arguments for 'XCFGSET' command")
	}
	return proto.NewSimpleString("OK")
}

// handleXInfoStream handles the XINFO STREAM subcommand.
func (h *Handler) handleXInfoStream(subcommand string, state *connState, args [][]byte) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'xinfo|stream' command")
	}
	key := string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	info, err := h.Db.XInfo(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		if errors.Is(err, store.ErrNoSuchKey) {
			return proto.NewError("ERR no such key")
		}
		return wrapLogError(err)
	}
	h.recordKeyspaceHit()
	groupsCount := int64(0)
	if info.Groups != nil {
		groupsCount = int64(len(info.Groups))
	}
	entriesAdded := max(info.EntriesAdded, info.Length)
	firstEntry, lastEntry := h.streamFirstLastEntries(key, state.respVersion)
	response := []proto.RESP{
		proto.NewBulkString([]byte("length")),
		proto.Integer(info.Length),
		proto.NewBulkString([]byte("radix-tree-keys")),
		proto.Integer(info.RadixTreeKeys),
		proto.NewBulkString([]byte("radix-tree-nodes")),
		proto.Integer(info.RadixTreeNodes),
		proto.NewBulkString([]byte("last-generated-id")),
		proto.NewBulkString([]byte(info.LastID)),
		proto.NewBulkString([]byte("max-deleted-entry-id")),
		proto.NewBulkString([]byte(info.MaxDeletedID)),
		proto.NewBulkString([]byte("entries-added")),
		proto.Integer(entriesAdded),
		proto.NewBulkString([]byte("recorded-first-entry-id")),
		proto.NewBulkString([]byte(info.FirstID)),
		proto.NewBulkString([]byte("groups")),
		proto.Integer(groupsCount),
		proto.NewBulkString([]byte("first-entry")),
		firstEntry,
		proto.NewBulkString([]byte("last-entry")),
		lastEntry,
	}
	if state.respVersion == 3 {
		return &proto.Map{Elems: response}
	}
	return &proto.NestedArray{Elems: response}
}

// handleXInfoGroups handles the XINFO GROUPS subcommand.
func (h *Handler) handleXInfoGroups(subcommand string, state *connState, args [][]byte) proto.RESP {
	if len(args) < 2 {
		return proto.NewError("ERR wrong number of arguments for 'xinfo|groups' command")
	}
	key := string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	groups, err := h.Db.XInfoGroups(key)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		if errors.Is(err, store.ErrNoSuchKey) {
			return proto.NewError("ERR no such key")
		}
		return wrapLogError(err)
	}
	h.recordKeyspaceHit()
	response := []proto.RESP{}
	// lag = 未投递条数（LastDeliveredID 之后的条目数）；SETID 显式后不可知（nil）
	lags := h.streamGroupLags(key, groups)
	for gi, g := range groups {
		var entriesRead, lag proto.RESP
		if g.EntriesRead > 0 {
			entriesRead = proto.Integer(g.EntriesRead)
		} else {
			entriesRead = nullOrNilBulk(state.respVersion)
		}
		if g.LagKnown {
			lag = proto.Integer(lags[gi])
		} else {
			lag = nullOrNilBulk(state.respVersion)
		}
		groupInfo := []proto.RESP{
			proto.NewBulkString([]byte("name")),
			proto.NewBulkString([]byte(g.Name)),
			proto.NewBulkString([]byte("consumers")),
			proto.Integer(int64(len(g.Consumers))),
			proto.NewBulkString([]byte("pending")),
			proto.Integer(int64(len(g.Pending))),
			proto.NewBulkString([]byte("last-delivered-id")),
			proto.NewBulkString([]byte(g.LastDeliveredID)),
			proto.NewBulkString([]byte("entries-read")),
			entriesRead,
			proto.NewBulkString([]byte("lag")),
			lag,
		}
		if state.respVersion == 3 {
			response = append(response, &proto.Map{Elems: groupInfo})
		} else {
			response = append(response, &proto.NestedArray{Elems: groupInfo})
		}
	}
	return &proto.NestedArray{Elems: response}
}

// streamGroupLags 计算每个组当前未投递条数（LastDeliveredID 之后的条目数）。
func (h *Handler) streamGroupLags(key string, groups []*store.StreamGroup) []int64 {
	lags := make([]int64, len(groups))
	for i, g := range groups {
		ts, seq, err := store.ParseStreamIDForServer(g.LastDeliveredID)
		if err != nil {
			continue
		}
		entries, err := h.Db.XRange(key, fmt.Sprintf("%d-%d", ts, seq+1), "+", -1)
		if err != nil {
			continue
		}
		lags[i] = int64(len(entries))
	}
	return lags
}

// handleXInfoConsumers handles the XINFO CONSUMERS subcommand.
// ST-65：补 pending 计数与 inactive 字段。
func (h *Handler) handleXInfoConsumers(subcommand string, state *connState, args [][]byte) proto.RESP {
	if len(args) < 3 {
		return proto.NewError("ERR wrong number of arguments for 'xinfo|consumers' command")
	}
	key := string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	group := string(args[2])
	consumers, pendingByConsumer, err := h.Db.XInfoConsumersWithPending(key, group)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		if ncg, ok := errors.AsType[*store.ErrNoSuchConsumerGroup](err); ok {
			return proto.NewError(ncg.Error())
		}
		if errors.Is(err, store.ErrNoSuchKey) {
			return proto.NewError("ERR no such key")
		}
		return wrapLogError(err)
	}
	h.recordKeyspaceHit()
	response := []proto.RESP{}
	now := time.Now().UnixMilli()
	for _, c := range consumers {
		idle := max(now-c.LastSeen, 0)
		var inactive int64
		if c.LastRead > 0 {
			inactive = max(now-c.LastRead, 0)
		} else {
			inactive = -1
		}
		consumerInfo := []proto.RESP{
			proto.NewBulkString([]byte("name")),
			proto.NewBulkString([]byte(c.Name)),
			proto.NewBulkString([]byte("pending")),
			proto.Integer(pendingByConsumer[c.Name]),
			proto.NewBulkString([]byte("idle")),
			proto.Integer(idle),
			proto.NewBulkString([]byte("inactive")),
			proto.Integer(inactive),
		}
		if state.respVersion == 3 {
			response = append(response, &proto.Map{Elems: consumerInfo})
		} else {
			response = append(response, &proto.NestedArray{Elems: consumerInfo})
		}
	}
	return &proto.NestedArray{Elems: response}
}
