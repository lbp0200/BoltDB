package server

import (
	"errors"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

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
