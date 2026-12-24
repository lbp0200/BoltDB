package server

import (
	"encoding/binary"
	"math"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// vectorFormatFloat 格式化浮点（Redis 用 %.17g 风格去尾零）。
func vectorFormatFloat(v float64) []byte {
	return []byte(strconv.FormatFloat(v, 'g', -1, 64))
}

// handleVADD 实现 VADD key [REDUCE dim] {FP32|VALUES} ... element [CAS] [Q8|BIN|NOQUANT]
// [EF n] [SETATTR json] [M n]。VALUES 语法：VALUES <dim> <v1>...<vn> <element>。
func (h *Handler) handleVADD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return arityError("vadd")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	i := 1
	// REDUCE dim（原型接受但不做降维投影）。
	if i < len(args) && strings.EqualFold(string(args[i]), "REDUCE") {
		i += 2
	}
	if i >= len(args) {
		return proto.NewError("ERR invalid vector specification")
	}
	format := strings.ToUpper(string(args[i]))
	i++
	var values []float32
	switch format {
	case "VALUES":
		if i >= len(args) {
			return proto.NewError("ERR invalid vector specification")
		}
		dim, err := strconv.Atoi(string(args[i]))
		if err != nil || dim <= 0 {
			return proto.NewError("ERR invalid vector specification")
		}
		i++
		if i+dim > len(args) {
			return proto.NewError("ERR invalid vector specification")
		}
		for d := range dim {
			f, err := strconv.ParseFloat(string(args[i+d]), 32)
			if err != nil {
				return proto.NewError("ERR invalid vector specification")
			}
			values = append(values, float32(f))
		}
		i += dim
	case "FP32":
		if i >= len(args) {
			return proto.NewError("ERR invalid vector specification")
		}
		blob := args[i]
		if len(blob)%4 != 0 || len(blob) == 0 {
			return proto.NewError("ERR invalid vector specification")
		}
		for off := 0; off < len(blob); off += 4 {
			values = append(values, math.Float32frombits(binary.LittleEndian.Uint32(blob[off:])))
		}
		i++
	default:
		return proto.NewError("ERR invalid vector specification")
	}
	if i >= len(args) {
		return proto.NewError("ERR invalid vector specification")
	}
	element := string(args[i])
	i++
	// 可选标志。
	quantType := store.VectorQuantQ8
	setAttr := ""
	for i < len(args) {
		switch strings.ToUpper(string(args[i])) {
		case "Q8", "BIN", "NOQUANT":
			quantType = strings.ToUpper(string(args[i]))
		case "SETATTR":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			setAttr = string(args[i+1])
			i++
		case "CAS", "EF", "M":
			// 接受（原型无 HNSW，EF/M 无索引效果）。
			if strings.EqualFold(string(args[i]), "EF") || strings.EqualFold(string(args[i]), "M") {
				i++
			}
		default:
			return proto.NewError("ERR invalid option after element")
		}
		i++
	}
	added, err := h.Db.VAdd(key, element, values, quantType)
	if err != nil {
		return proto.NewError(err.Error())
	}
	if setAttr != "" {
		if _, err := h.Db.VSetAttr(key, element, setAttr); err != nil {
			return proto.NewError(err.Error())
		}
	}
	if added {
		return proto.NewInteger(1)
	}
	return proto.NewInteger(0)
}

// handleVREM 实现 VREM key element [element ...]。
func (h *Handler) handleVREM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return arityError("vrem")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	elems := make([]string, 0, len(args)-1)
	for _, a := range args[1:] {
		elems = append(elems, string(a))
	}
	n, err := h.Db.VRem(key, elems)
	if err != nil {
		return proto.NewError(err.Error())
	}
	return proto.NewInteger(n)
}

// handleVCARD 实现 VCARD key。
func (h *Handler) handleVCARD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return arityError("vcard")
	}
	n, err := h.Db.VCard(string(args[0]))
	if err != nil {
		return proto.NewError(err.Error())
	}
	return proto.NewInteger(n)
}

// handleVDIM 实现 VDIM key。
func (h *Handler) handleVDIM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return arityError("vdim")
	}
	n, err := h.Db.VDim(string(args[0]))
	if err != nil {
		return proto.NewError(err.Error())
	}
	return proto.NewInteger(n)
}

// handleVISMEMBER 实现 VISMEMBER key element。
func (h *Handler) handleVISMEMBER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return arityError("vismember")
	}
	ok, err := h.Db.VIsMember(string(args[0]), string(args[1]))
	if err != nil {
		return proto.NewError(err.Error())
	}
	if ok {
		return proto.NewInteger(1)
	}
	return proto.NewInteger(0)
}

// handleVEMB 实现 VEMB key element [RAW]。
func (h *Handler) handleVEMB(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 || len(args) > 3 {
		return arityError("vemb")
	}
	raw := len(args) == 3 && strings.EqualFold(string(args[2]), "RAW")
	values, rawBytes, err := h.Db.VEmb(string(args[0]), string(args[1]), raw)
	if err != nil {
		return proto.NewError(err.Error())
	}
	if raw {
		return proto.NewBulkString(rawBytes)
	}
	elems := make([]proto.RESP, len(values))
	for i, v := range values {
		elems[i] = proto.NewBulkString(vectorFormatFloat(v))
	}
	return &proto.NestedArray{Elems: elems}
}

// handleVSIM 实现 VSIM key {ELE|FP32|VALUES} ... [WITHSCORES] [WITHATTRIBS]
// [COUNT n] [EPSILON d] [EF n] [FILTER expr] [FILTER-EF n] [TRUTH]。
func (h *Handler) handleVSIM(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return arityError("vsim")
	}
	key := string(args[0])
	format := strings.ToUpper(string(args[1]))
	i := 2
	var query []float64
	// VALUES/FP32 的查询向量需按集合量化类型量化（对齐 Redis 相同向量 score=1）；
	// ELE 取元素反量化值，已是量化域，不再量化。
	quantizeQuery := format != "ELE"
	switch format {
	case "ELE":
		if i >= len(args) {
			return proto.NewError("ERR invalid vector specification")
		}
		values, _, err := h.Db.VEmb(key, string(args[i]), false)
		if err != nil {
			return proto.NewError(err.Error())
		}
		query = values
		i++
	case "VALUES":
		if i >= len(args) {
			return proto.NewError("ERR invalid vector specification")
		}
		dim, err := strconv.Atoi(string(args[i]))
		if err != nil || dim <= 0 {
			return proto.NewError("ERR invalid vector specification")
		}
		i++
		if i+dim > len(args) {
			return proto.NewError("ERR invalid vector specification")
		}
		for d := range dim {
			f, err := strconv.ParseFloat(string(args[i+d]), 64)
			if err != nil {
				return proto.NewError("ERR invalid vector specification")
			}
			query = append(query, f)
		}
		i += dim
	case "FP32":
		if i >= len(args) {
			return proto.NewError("ERR invalid vector specification")
		}
		blob := args[i]
		if len(blob)%4 != 0 || len(blob) == 0 {
			return proto.NewError("ERR invalid vector specification")
		}
		for off := 0; off < len(blob); off += 4 {
			query = append(query, float64(math.Float32frombits(binary.LittleEndian.Uint32(blob[off:]))))
		}
		i++
	default:
		return proto.NewError("ERR invalid vector specification")
	}
	// 可选标志。
	withScores, withAttribs := false, false
	count := 0
	epsilon := 0.0
	filter := ""
	for i < len(args) {
		switch strings.ToUpper(string(args[i])) {
		case "WITHSCORES":
			withScores = true
		case "WITHATTRIBS":
			withAttribs = true
		case "COUNT":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			n, err := strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			count = n
			i++
		case "EPSILON":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			d, err := strconv.ParseFloat(string(args[i+1]), 64)
			if err != nil {
				return proto.NewError("ERR value is not a valid float")
			}
			epsilon = d
			i++
		case "FILTER":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			filter = string(args[i+1])
			i++
		case "EF", "FILTER-EF":
			i++
		case "TRUTH":
			// 原型检索本就精确（O(N) 暴力），TRUTH 语义天然成立。
		default:
			return proto.NewError("ERR syntax error")
		}
		i++
	}
	results, err := h.Db.VSim(key, query, quantizeQuery, filter, count, epsilon)
	if err != nil {
		return proto.NewError(err.Error())
	}
	elems := []proto.RESP{}
	for _, r := range results {
		elems = append(elems, proto.NewBulkString([]byte(r.Element)))
		if withScores {
			elems = append(elems, proto.NewBulkString(vectorFormatFloat(r.Score)))
		}
		if withAttribs {
			elems = append(elems, proto.NewBulkString([]byte(r.Attr)))
		}
	}
	return &proto.NestedArray{Elems: elems}
}

// handleVINFO 实现 VINFO key（扁平键值数组；HNSW 字段为原型占位）。
func (h *Handler) handleVINFO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return arityError("vinfo")
	}
	info, err := h.Db.VInfo(string(args[0]))
	if err != nil {
		return proto.NewError(err.Error())
	}
	// 与 Redis VINFO 输出顺序对齐。
	order := []string{
		"quant-type", "hnsw-m", "vector-dim", "projection-input-dim",
		"size", "max-level", "attributes-count", "vset-uid", "hnsw-max-node-uid",
	}
	elems := []proto.RESP{}
	for _, k := range order {
		v, ok := info[k]
		if !ok {
			continue
		}
		elems = append(elems, proto.NewBulkString([]byte(k)))
		switch val := v.(type) {
		case int64:
			elems = append(elems, proto.NewInteger(val))
		case string:
			elems = append(elems, proto.NewBulkString([]byte(val)))
		}
	}
	return &proto.NestedArray{Elems: elems}
}

// handleVLINKS 实现 VLINKS key element（原型占位：无 HNSW 图，返回空数组）。
func (h *Handler) handleVLINKS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return arityError("vlinks")
	}
	ok, err := h.Db.VIsMember(string(args[0]), string(args[1]))
	if err != nil {
		return proto.NewError(err.Error())
	}
	if !ok {
		return proto.NewError("ERR key does not exist")
	}
	// 原型无 HNSW 图：返回空数组（声明偏差，不伪造图连接）。
	return &proto.NestedArray{Elems: []proto.RESP{}}
}

// handleVSETATTR 实现 VSETATTR key element json（空串清除）。
func (h *Handler) handleVSETATTR(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return arityError("vsetattr")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	ok, err := h.Db.VSetAttr(key, string(args[1]), string(args[2]))
	if err != nil {
		return proto.NewError(err.Error())
	}
	if ok {
		return proto.NewInteger(1)
	}
	return proto.NewInteger(0)
}

// handleVGETATTR 实现 VGETATTR key element。
func (h *Handler) handleVGETATTR(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return arityError("vgetattr")
	}
	attr, found, err := h.Db.VGetAttr(string(args[0]), string(args[1]))
	if err != nil {
		return proto.NewError(err.Error())
	}
	if !found || attr == "" {
		return nilBulkString(state.respVersion)
	}
	return proto.NewBulkString([]byte(attr))
}

// handleVRANDMEMBER 实现 VRANDMEMBER key [count]。
func (h *Handler) handleVRANDMEMBER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 || len(args) > 2 {
		return arityError("vrandmember")
	}
	count := 1
	if len(args) == 2 {
		n, err := strconv.Atoi(string(args[1]))
		if err != nil {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		count = n
	}
	elems, err := h.Db.VRandMember(string(args[0]), count)
	if err != nil {
		return proto.NewError(err.Error())
	}
	out := make([]proto.RESP, len(elems))
	for i, e := range elems {
		out[i] = proto.NewBulkString([]byte(e))
	}
	return &proto.NestedArray{Elems: out}
}
