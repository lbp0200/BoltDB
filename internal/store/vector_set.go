package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

// KeyTypeVectorSet 是 Vector Set 的内部类型名（TYPE 映射为 "vectorset"）。
const KeyTypeVectorSet = "VECTORSET"

// 向量量化类型（对齐 Redis VADD quant_type）。
const (
	VectorQuantQ8      = "Q8"      // 默认：int8 每维
	VectorQuantBIN     = "BIN"     // 符号二值化
	VectorQuantNOQUANT = "NOQUANT" // 原始 FP32
)

// vectorSetMeta 是向量集合的元数据。
type vectorSetMeta struct {
	Dim       int    `json:"dim"`
	QuantType string `json:"quant_type"`
}

// vectorSetElement 是单个元素的存储形式（序列化到 Badger value）。
type vectorSetElement struct {
	// Scale 为 Q8 量化 scale（max_abs/127）；NOQUANT/BIN 不用。
	Scale float32 `json:"scale,omitempty"`
	// Q 为量化值：Q8/BIN 为 int8（Q8=q，BIN=±1）；NOQUANT 为空。
	Q []int8 `json:"q,omitempty"`
	// F 为 NOQUANT 的原始 FP32。
	F []float32 `json:"f,omitempty"`
	// QuantType 冗余记录该元素的量化类型（与 meta 一致，便于独立解码）。
	QuantType string `json:"quant_type"`
}

// VectorSimResult 是 VSIM 单个命中。
type VectorSimResult struct {
	Element string
	Score   float64 // 余弦相似度映射到 [0,1]：同向=1、正交=0.5、反向=0
	Attr    string  // 元素属性 JSON（可能为空）
}

// vectorSetMetaKey / vectorSetElemKey / vectorSetAttrKey 为长度定界键空间。
func vectorSetMetaKey(key string) []byte {
	return []byte(fmt.Sprintf("VSET|%d|%s|meta", len(key), key))
}
func vectorSetElemKey(key, element string) []byte {
	return []byte(fmt.Sprintf("VSET|%d|%s|e|%s", len(key), key, element))
}
func vectorSetAttrKey(key, element string) []byte {
	return []byte(fmt.Sprintf("VSET|%d|%s|a|%s", len(key), key, element))
}
func vectorSetElemPrefix(key string) []byte {
	return []byte(fmt.Sprintf("VSET|%d|%s|e|", len(key), key))
}
func vectorSetAttrPrefix(key string) []byte {
	return []byte(fmt.Sprintf("VSET|%d|%s|a|", len(key), key))
}

// quantizeVector 按量化类型编码向量。
func quantizeVector(values []float32, quantType string) (*vectorSetElement, error) {
	el := &vectorSetElement{QuantType: quantType}
	switch quantType {
	case VectorQuantNOQUANT:
		el.F = append([]float32(nil), values...)
	case VectorQuantBIN:
		el.Q = make([]int8, len(values))
		for i, v := range values {
			if v >= 0 {
				el.Q[i] = 1
			} else {
				el.Q[i] = -1
			}
		}
	default: // Q8
		var maxAbs float32
		for _, v := range values {
			if a := float32(math.Abs(float64(v))); a > maxAbs {
				maxAbs = a
			}
		}
		el.Q = make([]int8, len(values))
		if maxAbs == 0 {
			el.Scale = 0
			for i := range el.Q {
				el.Q[i] = 0
			}
			break
		}
		el.Scale = maxAbs / 127
		for i, v := range values {
			q := int(math.Floor(float64(v/el.Scale) + 0.5))
			if q > 127 {
				q = 127
			} else if q < -127 {
				q = -127
			}
			el.Q[i] = int8(q)
		}
	}
	return el, nil
}

// dequantize 返回元素的反量化向量（用于 VEMB 与距离计算）。
func (el *vectorSetElement) dequantize() []float64 {
	switch el.QuantType {
	case VectorQuantNOQUANT:
		out := make([]float64, len(el.F))
		for i, v := range el.F {
			out[i] = float64(v)
		}
		return out
	case VectorQuantBIN:
		out := make([]float64, len(el.Q))
		for i, q := range el.Q {
			out[i] = float64(q)
		}
		return out
	default: // Q8
		out := make([]float64, len(el.Q))
		if el.Scale == 0 {
			return out
		}
		for i, q := range el.Q {
			out[i] = float64(q) * float64(el.Scale)
		}
		return out
	}
}

// rawBytes 返回元素的原始量化字节（VEMB RAW）。
func (el *vectorSetElement) rawBytes() []byte {
	switch el.QuantType {
	case VectorQuantNOQUANT:
		out := make([]byte, 4*len(el.F))
		for i, v := range el.F {
			binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(v))
		}
		return out
	default:
		out := make([]byte, 4+len(el.Q))
		binary.LittleEndian.PutUint32(out[:4], math.Float32bits(el.Scale))
		for i, q := range el.Q {
			out[4+i] = byte(q)
		}
		return out
	}
}

// cosineScore 计算两个向量的余弦相似度并映射到 [0,1]（同向=1、正交=0.5、反向=0）。
func cosineScore(a, b []float64) float64 {
	if len(a) != len(b) || len(a) == 0 {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		dot += a[i] * b[i]
		na += a[i] * a[i]
		nb += b[i] * b[i]
	}
	if na == 0 || nb == 0 {
		return 0
	}
	cos := dot / (math.Sqrt(na) * math.Sqrt(nb))
	if cos > 1 {
		cos = 1
	} else if cos < -1 {
		cos = -1
	}
	return (cos + 1) / 2
}

// getVectorSetMeta 读取集合元数据（不存在返回 nil）。
func (s *BotreonStore) getVectorSetMeta(key string) (*vectorSetMeta, error) {
	var meta *vectorSetMeta
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(vectorSetMetaKey(key))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		var m vectorSetMeta
		if err := json.Unmarshal(val, &m); err != nil {
			return err
		}
		meta = &m
		return nil
	})
	if err != nil {
		return nil, err
	}
	return meta, nil
}

// fp32Blob 把 FP32 向量编码为小端二进制（传播帧 VADD ... FP32 <blob> 用）。
func fp32Blob(values []float32) []byte {
	out := make([]byte, 4*len(values))
	for i, v := range values {
		binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(v))
	}
	return out
}

// VAdd 添加/更新元素向量。values 为原始 FP32；quantType 归一化由调用方完成。
// 返回是否新增元素（true）或更新（false）。
func (s *BotreonStore) VAdd(key, element string, values []float32, quantType string) (bool, error) {
	if len(values) == 0 {
		return false, errors.New("ERR invalid vector specification")
	}
	el, err := quantizeVector(values, quantType)
	if err != nil {
		return false, err
	}
	added := false
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err = s.retryUpdate(func(txn *badger.Txn) error {
		added = false // 重试时重置，避免脏值残留
		// 维度一致性。
		meta, err := s.getVectorSetMetaInTxn(txn, key)
		if err != nil {
			return err
		}
		if meta != nil && meta.Dim != len(values) {
			return fmt.Errorf("ERR vector dimension mismatch: expected %d, got %d", meta.Dim, len(values))
		}
		if meta == nil {
			meta = &vectorSetMeta{Dim: len(values), QuantType: quantType}
		}
		if meta.QuantType != quantType {
			return fmt.Errorf("ERR vector quantization mismatch: set is %s, got %s", meta.QuantType, quantType)
		}
		// 是否新增。
		_, err = txn.Get(vectorSetElemKey(key, element))
		added = errors.Is(err, badger.ErrKeyNotFound)
		if err != nil && !added {
			return err
		}
		// 写 meta。
		mb, err := json.Marshal(meta)
		if err != nil {
			return err
		}
		if err := txn.Set(vectorSetMetaKey(key), mb); err != nil {
			return err
		}
		// 写元素。
		eb, err := json.Marshal(el)
		if err != nil {
			return err
		}
		if err := txn.Set(vectorSetElemKey(key, element), eb); err != nil {
			return err
		}
		// 注册类型。
		return txn.Set(TypeOfKeyGet(key), []byte(KeyTypeVectorSet))
	}, 30, encodePropagateCommand(
		[]byte("VADD"), []byte(key), []byte("FP32"), fp32Blob(values), []byte(element), []byte(quantType),
	))
	if err != nil {
		return false, err
	}
	return added, nil
}

// vAddElementDirect 直接写入已量化的元素（DUMP/RESTORE 自回环，避免重新量化引入误差）。
// attr 为空字符串表示无属性。
func (s *BotreonStore) vAddElementDirect(key, element string, el *vectorSetElement, attr string) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	// RESTORE 命令在 server 层传播 RESTORE 帧，此处无需独立传播帧。
	return s.retryUpdate(func(txn *badger.Txn) error {
		meta, err := s.getVectorSetMetaInTxn(txn, key)
		if err != nil {
			return err
		}
		dim := len(el.dequantize())
		if meta != nil && meta.Dim != dim {
			return fmt.Errorf("ERR vector dimension mismatch: expected %d, got %d", meta.Dim, dim)
		}
		if meta == nil {
			meta = &vectorSetMeta{Dim: dim, QuantType: el.QuantType}
		}
		mb, err := json.Marshal(meta)
		if err != nil {
			return err
		}
		if err := txn.Set(vectorSetMetaKey(key), mb); err != nil {
			return err
		}
		eb, err := json.Marshal(el)
		if err != nil {
			return err
		}
		if err := txn.Set(vectorSetElemKey(key, element), eb); err != nil {
			return err
		}
		if attr != "" {
			if err := txn.Set(vectorSetAttrKey(key, element), []byte(attr)); err != nil {
				return err
			}
		}
		return txn.Set(TypeOfKeyGet(key), []byte(KeyTypeVectorSet))
	}, 30)
}

// vectorSetDumpEntry 是 DUMP/复制用的单元素导出。
type vectorSetDumpEntry struct {
	Element string
	Elem    *vectorSetElement
	Attr    string
}

// vectorSetDump 导出集合全部元素（含量化值与属性），供 RDB 序列化。
func (s *BotreonStore) vectorSetDump(key string) (*vectorSetMeta, []vectorSetDumpEntry, error) {
	meta, err := s.getVectorSetMeta(key)
	if err != nil {
		return nil, nil, err
	}
	if meta == nil {
		return nil, nil, errors.New("ERR no such key")
	}
	names, err := s.vectorSetElements(key)
	if err != nil {
		return nil, nil, err
	}
	entries := make([]vectorSetDumpEntry, 0, len(names))
	for _, name := range names {
		el, err := s.getVectorElement(key, name)
		if err != nil {
			continue
		}
		attr, _, err := s.VGetAttr(key, name)
		if err != nil {
			return nil, nil, err
		}
		entries = append(entries, vectorSetDumpEntry{Element: name, Elem: el, Attr: attr})
	}
	return meta, entries, nil
}

// VectorSetRDBEntry 是 FULLRESYNC 序列化用的单元素导出（元素名为 JSON 的量化元素）。
type VectorSetRDBEntry struct {
	Element  string
	ElemJSON string
	Attr     string
}

// VectorSetRDBEntries 导出集合用于 RDB 序列化（dim、quantType、逐元素 JSON + 属性）。
func (s *BotreonStore) VectorSetRDBEntries(key string) (int, string, []VectorSetRDBEntry, error) {
	meta, entries, err := s.vectorSetDump(key)
	if err != nil {
		return 0, "", nil, err
	}
	out := make([]VectorSetRDBEntry, 0, len(entries))
	for _, e := range entries {
		eb, err := json.Marshal(e.Elem)
		if err != nil {
			return 0, "", nil, err
		}
		out = append(out, VectorSetRDBEntry{Element: e.Element, ElemJSON: string(eb), Attr: e.Attr})
	}
	return meta.Dim, meta.QuantType, out, nil
}

// LoadVectorSetEntry 反序列化单个元素（RDB loader / FULLRESYNC 用）。
func (s *BotreonStore) LoadVectorSetEntry(key, name, elemJSON, attr string) error {
	var el vectorSetElement
	if err := json.Unmarshal([]byte(elemJSON), &el); err != nil {
		return err
	}
	return s.vAddElementDirect(key, name, &el, attr)
}

func (s *BotreonStore) getVectorSetMetaInTxn(txn *badger.Txn, key string) (*vectorSetMeta, error) {
	item, err := txn.Get(vectorSetMetaKey(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	val, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	var m vectorSetMeta
	if err := json.Unmarshal(val, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// VCard 返回元素数。
func (s *BotreonStore) VCard(key string) (int64, error) {
	meta, err := s.getVectorSetMeta(key)
	if err != nil || meta == nil {
		return 0, err
	}
	count := int64(0)
	err = s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := vectorSetElemPrefix(key)
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			count++
		}
		return nil
	})
	return count, err
}

// VDim 返回向量维度（不存在报错）。
func (s *BotreonStore) VDim(key string) (int64, error) {
	meta, err := s.getVectorSetMeta(key)
	if err != nil {
		return 0, err
	}
	if meta == nil {
		return 0, errors.New("ERR key does not exist")
	}
	return int64(meta.Dim), nil
}

// VIsMember 返回元素是否存在。
func (s *BotreonStore) VIsMember(key, element string) (bool, error) {
	exists := false
	err := s.db.View(func(txn *badger.Txn) error {
		_, err := txn.Get(vectorSetElemKey(key, element))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		exists = true
		return nil
	})
	return exists, err
}

// VRem 删除元素，返回实际删除数。
func (s *BotreonStore) VRem(key string, elements []string) (int64, error) {
	var removed int64
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	frame := make([][]byte, 0, 2+len(elements))
	frame = append(frame, []byte("VREM"), []byte(key))
	for _, e := range elements {
		frame = append(frame, []byte(e))
	}
	err := s.retryUpdate(func(txn *badger.Txn) error {
		removed = 0 // 重试重置
		for _, element := range elements {
			ek := vectorSetElemKey(key, element)
			_, err := txn.Get(ek)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if err := txn.Delete(ek); err != nil {
				return err
			}
			_ = txn.Delete(vectorSetAttrKey(key, element))
			removed++
		}
		// 空集合清理：无元素则删除 meta 与类型注册。
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := vectorSetElemPrefix(key)
		it.Seek(prefix)
		if !it.ValidForPrefix(prefix) {
			if err := txn.Delete(vectorSetMetaKey(key)); err != nil {
				return err
			}
			if err := txn.Delete(TypeOfKeyGet(key)); err != nil {
				return err
			}
		}
		return nil
	}, 30, encodePropagateCommand(frame...))
	return removed, err
}

// VEmb 返回元素的反量化向量；raw=true 返回原始量化字节。
func (s *BotreonStore) VEmb(key, element string, raw bool) ([]float64, []byte, error) {
	var el *vectorSetElement
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(vectorSetElemKey(key, element))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return errors.New("ERR key does not exist")
		}
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		var e vectorSetElement
		if err := json.Unmarshal(val, &e); err != nil {
			return err
		}
		el = &e
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if raw {
		return nil, el.rawBytes(), nil
	}
	return el.dequantize(), nil, nil
}

// VSetAttr 设置元素属性 JSON（空字符串表示清除）。返回是否设置了属性。
func (s *BotreonStore) VSetAttr(key, element, attr string) (bool, error) {
	// 元素必须存在。
	exists, err := s.VIsMember(key, element)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	if attr != "" && !json.Valid([]byte(attr)) {
		return false, errors.New("ERR invalid JSON attribute")
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err = s.retryUpdate(func(txn *badger.Txn) error {
		if attr == "" {
			return txn.Delete(vectorSetAttrKey(key, element))
		}
		return txn.Set(vectorSetAttrKey(key, element), []byte(attr))
	}, 30, encodePropagateCommand(
		[]byte("VSETATTR"), []byte(key), []byte(element), []byte(attr),
	))
	if err != nil {
		return false, err
	}
	return attr != "", nil
}

// VGetAttr 返回元素属性 JSON（无属性/元素不存在返回空）。
func (s *BotreonStore) VGetAttr(key, element string) (string, bool, error) {
	var attr string
	found := false
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(vectorSetAttrKey(key, element))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		attr = string(val)
		found = true
		return nil
	})
	return attr, found, err
}

// VRandMember 随机返回 count 个元素（count<0 时可重复）。
func (s *BotreonStore) VRandMember(key string, count int) ([]string, error) {
	elems, err := s.vectorSetElements(key)
	if err != nil || len(elems) == 0 {
		return nil, err
	}
	rng := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	out := make([]string, 0, count)
	if count < 0 {
		for range -count {
			out = append(out, elems[rng.IntN(len(elems))])
		}
		return out, nil
	}
	// count>=0 不重复。
	shuffled := append([]string(nil), elems...)
	rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	if count > len(shuffled) {
		count = len(shuffled)
	}
	return shuffled[:count], nil
}

// vectorSetElements 返回集合全部元素名。
func (s *BotreonStore) vectorSetElements(key string) ([]string, error) {
	elems := []string{}
	prefix := vectorSetElemPrefix(key)
	err := s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			elems = append(elems, string(it.Item().Key()[len(prefix):]))
		}
		return nil
	})
	return elems, err
}

// getVectorElement 读取单个元素。
func (s *BotreonStore) getVectorElement(key, element string) (*vectorSetElement, error) {
	var el *vectorSetElement
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(vectorSetElemKey(key, element))
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		var e vectorSetElement
		if err := json.Unmarshal(val, &e); err != nil {
			return err
		}
		el = &e
		return nil
	})
	return el, err
}

// VSim 执行 O(N) 精确余弦相似度检索。
// query 为 FP32 查询向量；quantizeQuery=true 时按集合量化类型对查询向量做
// "量化→反量化"（对齐 Redis：查询与存储向量在同一量化精度下比较，相同向量 score=1）；
// filter 为可选属性过滤表达式；count<=0 表示全量；epsilon>0 时仅保留 score>=epsilon 的元素。
func (s *BotreonStore) VSim(
	key string,
	query []float64,
	quantizeQuery bool,
	filter string,
	count int,
	epsilon float64,
) ([]VectorSimResult, error) {
	if quantizeQuery {
		if meta, err := s.getVectorSetMeta(key); err == nil && meta != nil {
			q32 := make([]float32, len(query))
			for i, v := range query {
				q32[i] = float32(v)
			}
			if el, err := quantizeVector(q32, meta.QuantType); err == nil {
				query = el.dequantize()
			}
		}
	}
	elems, err := s.vectorSetElements(key)
	if err != nil {
		return nil, err
	}
	results := []VectorSimResult{}
	for _, element := range elems {
		el, err := s.getVectorElement(key, element)
		if err != nil {
			continue
		}
		score := cosineScore(el.dequantize(), query)
		if epsilon > 0 && score < epsilon {
			continue
		}
		attr, _, err := s.VGetAttr(key, element)
		if err != nil {
			return nil, err
		}
		if filter != "" && !vectorFilterMatch(filter, attr) {
			continue
		}
		results = append(results, VectorSimResult{Element: element, Score: score, Attr: attr})
	}
	sort.SliceStable(results, func(i, j int) bool {
		if results[i].Score != results[j].Score {
			return results[i].Score > results[j].Score
		}
		return results[i].Element < results[j].Element
	})
	if count > 0 && len(results) > count {
		results = results[:count]
	}
	return results, nil
}

// VInfo 返回集合元数据（HNSW 字段为原型占位）。
func (s *BotreonStore) VInfo(key string) (map[string]any, error) {
	meta, err := s.getVectorSetMeta(key)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return nil, errors.New("ERR key does not exist")
	}
	card, err := s.VCard(key)
	if err != nil {
		return nil, err
	}
	attrCount := int64(0)
	err = s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := vectorSetAttrPrefix(key)
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			attrCount++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	quantType := "int8"
	switch meta.QuantType {
	case VectorQuantBIN:
		quantType = "bin"
	case VectorQuantNOQUANT:
		quantType = "f32"
	}
	return map[string]any{
		"quant-type":       quantType,
		"vector-dim":       int64(meta.Dim),
		"size":             card,
		"attributes-count": attrCount,
		// HNSW 字段为原型占位（无图）：hnsw-m/max-level/vset-uid/hnsw-max-node-uid。
		"hnsw-m":               int64(16),
		"max-level":            int64(1),
		"vset-uid":             int64(0),
		"hnsw-max-node-uid":    card,
		"projection-input-dim": int64(0),
	}, nil
}

// vectorFilterMatch 实现 VSIM FILTER 表达式子集：'.field == v' / '!=' / '>' / '<' /
// '>=' / '<='，支持 AND / OR 组合。属性为 JSON。
func vectorFilterMatch(expr, attrJSON string) bool {
	if attrJSON == "" {
		return false
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(attrJSON), &obj); err != nil {
		return false
	}
	// 支持 OR（顶层拆分）与 AND。
	for _, orPart := range splitFilterExpr(expr, "OR") {
		andOK := true
		for _, andPart := range splitFilterExpr(orPart, "AND") {
			if !evalFilterTerm(strings.TrimSpace(andPart), obj) {
				andOK = false
				break
			}
		}
		if andOK {
			return true
		}
	}
	return false
}

func splitFilterExpr(expr, kw string) []string {
	return strings.Split(expr, " "+kw+" ")
}

// evalFilterTerm 评估单个比较项：'.field op value'。
func evalFilterTerm(term string, obj map[string]any) bool {
	ops := []string{"==", "!=", ">=", "<=", ">", "<"}
	var op string
	idx := -1
	for _, o := range ops {
		if i := strings.Index(term, o); i > 0 {
			op = o
			idx = i
			break
		}
	}
	if idx < 0 {
		return false
	}
	field := strings.TrimSpace(term[:idx])
	field = strings.TrimPrefix(field, ".")
	rhs := strings.TrimSpace(term[idx+len(op):])
	rhs = strings.Trim(rhs, `"'`)
	lhs, ok := obj[field]
	if !ok {
		return false
	}
	// 数值比较。
	if lf, ok := lhs.(float64); ok {
		rf, err := strconv.ParseFloat(rhs, 64)
		if err != nil {
			return false
		}
		switch op {
		case "==":
			return lf == rf
		case "!=":
			return lf != rf
		case ">":
			return lf > rf
		case "<":
			return lf < rf
		case ">=":
			return lf >= rf
		case "<=":
			return lf <= rf
		}
	}
	// 字符串比较。
	ls := fmt.Sprintf("%v", lhs)
	switch op {
	case "==":
		return ls == rhs
	case "!=":
		return ls != rhs
	}
	return false
}
