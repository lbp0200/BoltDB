package server

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// executeQueuedCommand 执行事务队列中的命令
func (h *Handler) executeQueuedCommand(cmd string, args [][]byte, respVersion int) proto.RESP {
	switch cmd {
	case "SET", "GET", "INCR", "DECR", "INCRBY", "DECRBY", "APPEND", "STRLEN":
		return h.executeQueuedString(cmd, args, respVersion)
	case "DEL", "EXISTS", "EXPIRE", "TTL", "PERSIST", "TYPE":
		return h.executeQueuedKey(cmd, args, respVersion)
	case "LPUSH", "RPUSH", "LPOP", "RPOP", "LLEN", "LRANGE":
		return h.executeQueuedList(cmd, args, respVersion)
	case "HSET", "HGET", "HGETALL", "HDEL":
		return h.executeQueuedHash(cmd, args, respVersion)
	case "SADD", "SMEMBERS", "SISMEMBER", "SCARD", "SREM", "SPOP":
		return h.executeQueuedSet(cmd, args, respVersion)
	case "ZADD", "ZREM", "ZCARD", "ZSCORE", "ZINCRBY":
		return h.executeQueuedZSet(cmd, args, respVersion)
	default:
		return proto.NewError(fmt.Sprintf("ERR command '%s' not supported in transaction", cmd))
	}
}

// executeQueuedString runs a family of queued transaction commands.
func (h *Handler) executeQueuedString(cmd string, args [][]byte, respVersion int) proto.RESP {
	switch cmd {
	case "SET":
		if len(args) < 2 {
			return proto.NewError("ERR wrong number of arguments for 'set' command")
		}
		key, value := string(args[0]), string(args[1])
		opts, err := store.ParseSetOptionsArgs(args[2:])
		if err != nil {
			return wrapLogError(err)
		}
		return h.setKeyWithOpts(setKeyWithOptsOptions{
			RespVersion: respVersion,
			Key:         key,
			Value:       value,
			NX:          opts.NX,
			XX:          opts.XX,
			Get:         opts.Get,
			KeepTTL:     opts.KeepTTL,
			HasExpiry:   opts.HasExpiry,
			ExpireAtSec: opts.ExpireAtSec,
		})
	case "GET":
		key := string(args[0])
		value, err := h.Db.Get(key)
		if err != nil {
			if errors.Is(err, store.ErrKeyNotFound) {
				return nilBulkString(respVersion)
			}
			return wrapStoreError(err)
		}
		return proto.NewBulkString([]byte(value))
	case "INCR":
		key := string(args[0])
		val, err := h.Db.INCR(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(val)
	case "DECR":
		key := string(args[0])
		val, err := h.Db.DECR(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(val)
	case "INCRBY":
		key := string(args[0])
		delta, ok := store.ParseRedisInt64(string(args[1]))
		if !ok {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		val, err := h.Db.INCRBY(key, delta)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(val)
	case "DECRBY":
		key := string(args[0])
		delta, ok := store.ParseRedisInt64(string(args[1]))
		if !ok {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		val, err := h.Db.DECRBY(key, delta)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(val)
	case "APPEND":
		key, value := string(args[0]), string(args[1])
		length, err := h.Db.APPEND(key, value)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(length))
	case "STRLEN":
		key := string(args[0])
		length, err := h.Db.StrLen(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(length))
	}
	return nil
}

// executeQueuedKey runs a family of queued transaction commands.
func (h *Handler) executeQueuedKey(cmd string, args [][]byte, respVersion int) proto.RESP {
	switch cmd {
	case "DEL":
		count := int64(0)
		for _, arg := range args {
			deleted, err := h.Db.Del(string(arg))
			if err != nil {
				return wrapStoreError(err)
			}
			count += deleted
		}
		return proto.NewInteger(count)
	case "EXISTS":
		key := string(args[0])
		exists, err := h.Db.Exists(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if exists {
			return proto.NewInteger(1)
		}
		return proto.NewInteger(0)
	case "EXPIRE":
		key := string(args[0])
		seconds, err := strconv.Atoi(string(args[1]))
		if err != nil {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		success, err := h.Db.Expire(key, seconds)
		if err != nil {
			return wrapStoreError(err)
		}
		if success {
			return proto.NewInteger(1)
		}
		return proto.NewInteger(0)
	case "TTL":
		key := string(args[0])
		ttl, err := h.Db.TTL(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(ttl)
	case "PERSIST":
		key := string(args[0])
		success, err := h.Db.Persist(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if success {
			return proto.NewInteger(1)
		}
		return proto.NewInteger(0)
	case "TYPE":
		key := string(args[0])
		keyType, err := h.Db.Type(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewSimpleString(keyType)
	}
	return nil
}

// executeQueuedList runs a family of queued transaction commands.
func (h *Handler) executeQueuedList(cmd string, args [][]byte, respVersion int) proto.RESP {
	switch cmd {
	case "LPUSH":
		key := string(args[0])
		values := make([]string, len(args)-1)
		for i := 1; i < len(args); i++ {
			values[i-1] = string(args[i])
		}
		count, err := h.Db.LPush(key, values...)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(count))
	case "RPUSH":
		key := string(args[0])
		values := make([]string, len(args)-1)
		for i := 1; i < len(args); i++ {
			values[i-1] = string(args[i])
		}
		count, err := h.Db.RPush(key, values...)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(count))
	case "LPOP":
		key := string(args[0])
		val, ok, err := h.Db.LPop(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if !ok {
			return nilBulkString(respVersion)
		}
		return proto.NewBulkString([]byte(val))
	case "RPOP":
		key := string(args[0])
		val, ok, err := h.Db.RPop(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if !ok {
			return nilBulkString(respVersion)
		}
		return proto.NewBulkString([]byte(val))
	case "LLEN":
		key := string(args[0])
		length, err := h.Db.LLen(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(length))
	case "LRANGE":
		key := string(args[0])
		start, err := strconv.ParseInt(string(args[1]), 10, 64)
		if err != nil {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		stop, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		items, err := h.Db.LRange(key, start, stop)
		if err != nil {
			return wrapStoreError(err)
		}
		results := make([][]byte, len(items))
		for i, item := range items {
			results[i] = []byte(item)
		}
		return &proto.Array{Args: results}
	}
	return nil
}

// executeQueuedHash runs a family of queued transaction commands.
func (h *Handler) executeQueuedHash(cmd string, args [][]byte, respVersion int) proto.RESP {
	switch cmd {
	case "HSET":
		key := string(args[0])
		field, value := string(args[1]), string(args[2])
		if err := h.Db.HSet(key, field, value); err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(1)
	case "HGET":
		key, field := string(args[0]), string(args[1])
		val, err := h.Db.HGet(key, field)
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		if err != nil || val == nil {
			return nilBulkString(respVersion)
		}
		return proto.NewBulkString(val)
	case "HGETALL":
		key := string(args[0])
		data, err := h.Db.HGetAll(key)
		if err != nil {
			return wrapStoreError(err)
		}
		flatArgs := make([][]byte, 0)
		for k, v := range data {
			flatArgs = append(flatArgs, []byte(k), []byte(v))
		}
		return &proto.Array{Args: flatArgs}
	case "HDEL":
		key := string(args[0])
		fields := make([]string, len(args)-1)
		for i := 1; i < len(args); i++ {
			fields[i-1] = string(args[i])
		}
		count, err := h.Db.HDel(key, fields...)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(count))
	}
	return nil
}

// executeQueuedSet runs a family of queued transaction commands.
func (h *Handler) executeQueuedSet(cmd string, args [][]byte, respVersion int) proto.RESP {
	switch cmd {
	case "SADD":
		key := string(args[0])
		members := make([]string, len(args)-1)
		for i := 1; i < len(args); i++ {
			members[i-1] = string(args[i])
		}
		count, err := h.Db.SAdd(key, members...)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(count))
	case "SMEMBERS":
		key := string(args[0])
		members, err := h.Db.SMembers(key)
		if err != nil {
			return wrapStoreError(err)
		}
		results := make([][]byte, len(members))
		for i, m := range members {
			results[i] = []byte(m)
		}
		return &proto.Array{Args: results}
	case "SISMEMBER":
		key, member := string(args[0]), string(args[1])
		exists, err := h.Db.SIsMember(key, member)
		if err != nil {
			return wrapStoreError(err)
		}
		if exists {
			return proto.NewInteger(1)
		}
		return proto.NewInteger(0)
	case "SCARD":
		key := string(args[0])
		count, err := h.Db.SCard(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(count))
	case "SREM":
		key := string(args[0])
		members := make([]string, len(args)-1)
		for i := 1; i < len(args); i++ {
			members[i-1] = string(args[i])
		}
		count, err := h.Db.SRem(key, members...)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(count))
	case "SPOP":
		key := string(args[0])
		if len(args) >= 2 {
			count, err := strconv.Atoi(string(args[1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			members, err := h.Db.SPopN(key, count)
			if err != nil {
				return wrapStoreError(err)
			}
			if len(members) == 0 {
				return &proto.Array{Args: [][]byte{}}
			}
			results := make([][]byte, len(members))
			for i, m := range members {
				results[i] = []byte(m)
			}
			return &proto.Array{Args: results}
		}
		member, found, err := h.Db.SPop(key)
		if err != nil {
			return wrapStoreError(err)
		}
		if !found {
			return nilBulkString(respVersion)
		}
		return proto.NewBulkString([]byte(member))
	}
	return nil
}

// executeQueuedZSet runs a family of queued transaction commands.
func (h *Handler) executeQueuedZSet(cmd string, args [][]byte, respVersion int) proto.RESP {
	switch cmd {
	case "ZADD":
		key := string(args[0])
		members := make([]store.ZSetMember, 0)
		for i := 1; i < len(args); i += 2 {
			score, err := strconv.ParseFloat(string(args[i]), 64)
			if err != nil {
				return proto.NewError("ERR value is not a valid float")
			}
			members = append(members, store.ZSetMember{Score: score, Member: string(args[i+1])})
		}
		if err := h.Db.ZAdd(key, members); err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(len(members)))
	case "ZREM":
		key := string(args[0])
		member := string(args[1])
		count, err := h.Db.ZRem(key, member)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(count)
	case "ZCARD":
		key := string(args[0])
		count, err := h.Db.ZCard(key)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewInteger(int64(count))
	case "ZSCORE":
		key, member := string(args[0]), string(args[1])
		score, exists, err := h.Db.ZScore(key, member)
		if err != nil {
			return wrapStoreError(err)
		}
		if !exists {
			return nilBulkString(respVersion)
		}
		return proto.NewBulkString([]byte(formatScore(score)))
	case "ZINCRBY":
		key, member := string(args[0]), string(args[2])
		delta, err := strconv.ParseFloat(string(args[1]), 64)
		if err != nil {
			return proto.NewError("ERR value is not a valid float")
		}
		newScore, err := h.Db.ZIncrBy(key, member, delta)
		if err != nil {
			return wrapStoreError(err)
		}
		return proto.NewBulkString([]byte(formatScore(newScore)))
	}
	return nil
}

// copyList 复制列表
func (h *Handler) copyList(srcKey, dstKey string) bool {
	length, err := h.Db.LLen(srcKey)
	if err != nil {
		return false
	}
	if length == 0 {
		return true
	}
	items, err := h.Db.LRange(srcKey, 0, int64(length-1))
	if err != nil {
		return false
	}
	if _, err := h.Db.Del(dstKey); err != nil {
		return false
	}
	_, err = h.Db.RPush(dstKey, items...)
	return err == nil
}

// copyHash 复制Hash
func (h *Handler) copyHash(srcKey, dstKey string) bool {
	data, err := h.Db.HGetAll(srcKey)
	if err != nil {
		return false
	}
	if len(data) == 0 {
		return true
	}
	if _, err := h.Db.Del(dstKey); err != nil {
		return false
	}
	for k, v := range data {
		if err := h.Db.HSet(dstKey, k, v); err != nil {
			return false
		}
	}
	return true
}

// copySet 复制Set
func (h *Handler) copySet(srcKey, dstKey string) bool {
	members, err := h.Db.SMembers(srcKey)
	if err != nil {
		return false
	}
	if len(members) == 0 {
		return true
	}
	if _, err := h.Db.Del(dstKey); err != nil {
		return false
	}
	_, err = h.Db.SAdd(dstKey, members...)
	return err == nil
}

// copySortedSet 复制SortedSet
func (h *Handler) copySortedSet(srcKey, dstKey string) bool {
	members, err := h.Db.ZRange(srcKey, 0, -1)
	if err != nil {
		return false
	}
	if len(members) == 0 {
		return true
	}
	if _, err := h.Db.Del(dstKey); err != nil {
		return false
	}
	zMembers := make([]store.ZSetMember, len(members))
	for i, m := range members {
		zMembers[i] = store.ZSetMember{Score: m.Score, Member: m.Member}
	}
	err = h.Db.ZAdd(dstKey, zMembers)
	return err == nil
}

// copyJSON 复制 JSON（直接复制序列化后的 JSON 字符串，避免类型不匹配）
func (h *Handler) copyJSON(srcKey, dstKey string) bool {
	vals, err := h.Db.JSONGet(srcKey, "$")
	if err != nil || len(vals) == 0 {
		return false
	}
	raw := vals[0]
	if _, _, err := h.Db.JSONSet(store.JSONSetOptions{
		Key:   dstKey,
		Path:  "$",
		Value: raw,
		NX:    false,
		XX:    false,
	}); err != nil {
		return false
	}
	return true
}

// copyStream 复制 Stream（全量 XRange + XAdd 保留原始 ID）
func (h *Handler) copyStream(srcKey, dstKey string) bool {
	entries, err := h.Db.XRange(
		srcKey,
		"-",
		"+",
		-1,
	)
	if err != nil {
		return false
	}
	if len(entries) == 0 {
		if _, err := h.Db.Del(dstKey); err != nil {
			return false
		}
		// 建一个空 stream 占位（保持与源一致：空 stream 仍为 stream 类型）
		if err := h.Db.CreateEmptyStream(dstKey); err != nil {
			return false
		}
		return true
	}
	if _, err := h.Db.Del(dstKey); err != nil {
		return false
	}
	for _, e := range entries {
		fields := make(map[string]string, len(e.Fields))
		for k, v := range e.Fields {
			fields[k] = string(v)
		}
		opts := store.StreamXAddOptions{}
		pairs := e.OrderedFields()
		order := make([]string, 0, len(pairs))
		values := make([]string, 0, len(pairs))
		for _, fv := range pairs {
			order = append(order, fv[0])
			values = append(values, fv[1])
		}
		opts.FieldOrder = order
		opts.FieldValues = values
		if _, _, err := h.Db.XAdd(
			dstKey,
			opts,
			e.ID,
			fields,
		); err != nil {
			return false
		}
	}
	return true
}

// copyHLL 复制 HyperLogLog（通过 Dump/Restore 的底层 bytes 更稳妥则走 PF 合并）
func (h *Handler) copyHLL(srcKey, dstKey string) bool {
	data, err := h.Db.Dump(srcKey)
	if err != nil {
		return false
	}
	if _, err := h.Db.Del(dstKey); err != nil {
		return false
	}
	if err := h.Db.Restore(
		dstKey,
		data,
		0,
		false,
	); err != nil {
		return false
	}
	return true
}

// copyTimeSeries 复制 TimeSeries（全量 TSRange + TSAdd 保留原始时间戳）
func (h *Handler) copyTimeSeries(srcKey, dstKey string) bool {
	dps, err := h.Db.TSRange(
		srcKey,
		"-",
		"+",
		0,
	)
	if err != nil {
		return false
	}
	if len(dps) == 0 {
		if _, err := h.Db.Del(dstKey); err != nil {
			return false
		}
		return true
	}
	if _, err := h.Db.Del(dstKey); err != nil {
		return false
	}
	// 尝试保留原始时间戳：用 TSAdd 带显式 timestamp（若不可则回退为当前时间）
	for _, dp := range dps {
		if _, err := h.Db.TSAdd(
			dstKey,
			dp.Timestamp,
			dp.Value,
			store.TSAddOptions{},
		); err != nil {
			// 若 TSAdd 对已存在 timestamp 报错或类型冲突，则中断
			return false
		}
	}
	return true
}

// setKeyWithOptsOptions holds parameters for setKeyWithOpts.
type setKeyWithOptsOptions struct {
	State       *connState
	RespVersion int
	Key         string
	Value       string
	NX          bool
	XX          bool
	Get         bool
	KeepTTL     bool
	HasExpiry   bool
	ExpireAtSec uint64
}

// setKeyWithOpts 执行 SET（ST-03：完整选项/类型/条件语义经 store.SetWithOptions 原子完成）。
func (h *Handler) setKeyWithOpts(opts setKeyWithOptsOptions) proto.RESP {
	if opts.Get {
		h.recordKeyspaceLookup(opts.Key)
	}
	out, err := h.Db.SetWithOptions(store.SetOptions{
		Key:         opts.Key,
		Value:       opts.Value,
		NX:          opts.NX,
		XX:          opts.XX,
		Get:         opts.Get,
		KeepTTL:     opts.KeepTTL,
		HasExpiry:   opts.HasExpiry,
		ExpireAtSec: opts.ExpireAtSec,
	})
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError(wrongTypeErr)
		}
		return wrapStoreError(err)
	}
	if out.Written && opts.State != nil {
		h.markDirtyKeys(opts.State, opts.Key)
	}
	if opts.Get {
		if !out.OldExists {
			return nilBulkString(opts.RespVersion)
		}
		return proto.NewBulkString([]byte(out.OldValue))
	}
	if !out.Written {
		return nilBulkString(opts.RespVersion)
	}
	return proto.OK
}

// nilBulkString 返回 RESP2 或 RESP3 格式的 null bulk string
func nilBulkString(respVersion int) proto.RESP {
	if respVersion == 3 {
		return &proto.Null{}
	}
	return proto.NewBulkString(nil)
}
