package store

// hyperloglog.go — Redis 兼容 HyperLogLog。
//
// Redis 中 HLL 不是独立类型，而是一个 string：值为带 "HYLL" 魔数的二进制
// 序列化对象（稀疏 / 密集编码）。因此 GET/SET/STRLEN/APPEND/COPY/DUMP 等
// 字符串命令对 HLL 键天然可用，TYPE 返回 "string"。本实现把 HLL 直接存为
// 字符串（KeyTypeString），并使用与 Redis 完全一致的：
//   - MurmurHash64A（seed 0xadc83b19）
//   - m = 16384（2^14）个 6 位寄存器的密集编码
//   - 寄存器索引 = hash 低 14 位，rho = 其余位（置位第 50 位界）尾随零 + 1
//   - 估计式 E = α·m²/Σ2^-M，小基数（raw ≤ 2.5m 且有空寄存器）用线性计数
//
// 因此对同一组元素，PFCOUNT 与 Redis 8.2.1 逐值一致（已实测 n=1,2,3,5,10,100,1000）。
//
// 已声明偏差：只写**密集**编码（Redis 对小基数用稀疏编码），故 GET/STRLEN 的
// 字节长度与 Redis 小 HLL 不同；稀疏编码的读取（跨引擎 RESTORE）不支持。

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"

	"github.com/dgraph-io/badger/v4"
)

const (
	hllP            = 14               // 寄存器索引位数
	hllRegisters    = 1 << hllP        // 16384
	hllRegisterMask = hllRegisters - 1 // 0x3FFF
	hllDenseBytes   = hllRegisters * 6 / 8
	hllHdrSize      = 16
	hllDenseSize    = hllHdrSize + hllDenseBytes // 12304
	hllDenseEnc     = 0                          // Redis HLL_DENSE
	hllSparseEnc    = 1                          // Redis HLL_SPARSE
	hllAlpha        = 0.721347520444481703680
)

var (
	hllMagic = []byte("HYLL")
	// hllCardNotCached：头部 cached cardinality 的"未缓存"哨兵（与 Redis 一致，
	// 本实现每次现算，不写缓存）。
	hllCardNotCached = uint64(0x8000000000000000)

	// errHLLNotValid：字符串不是合法 HLL（含普通字符串、空串、错误魔数）。
	errHLLNotValid = errors.New("WRONGTYPE Key is not a valid HyperLogLog string value.")
	// errHLLCorrupt：带 HYLL 密集头但长度/结构损坏（如 APPEND/SETRANGE 后）。
	errHLLCorrupt = errors.New("INVALIDOBJ Corrupted HLL object detected")
)

// murmur64a 是 Redis MurmurHash64A 的逐位复刻（小端、seed 0xadc83b19）。
func murmur64a(data []byte, seed uint64) uint64 {
	const m = uint64(0xc6a4a7935bd1e995)
	const r = 47
	h := seed ^ (uint64(len(data)) * m)

	n := len(data) / 8
	for i := range n {
		k := binary.LittleEndian.Uint64(data[i*8:])
		k *= m
		k ^= k >> r
		k *= m
		h ^= k
		h *= m
	}
	tail := data[n*8:]
	if len(tail) > 0 {
		var t uint64
		for i, b := range tail {
			t |= uint64(b) << (8 * i)
		}
		h ^= t
		h *= m
	}
	h ^= h >> r
	h *= m
	h ^= h >> r
	return h
}

// hllGetReg 读取密集寄存器（6 位，LSB-first 绝对位序）。
func hllGetReg(regs []byte, i int) uint8 {
	bit := i * 6
	byteIdx := bit >> 3
	shift := uint(bit & 7)
	v := uint32(regs[byteIdx]) >> shift
	if shift > 2 { // 6 位跨入下一字节
		v |= uint32(regs[byteIdx+1]) << (8 - shift)
	}
	return uint8(v & 0x3F)
}

// hllSetReg 写入密集寄存器（6 位，LSB-first 绝对位序，与 GET 严格互逆）。
func hllSetReg(regs []byte, i int, val uint8) {
	bit := i * 6
	byteIdx := bit >> 3
	shift := uint(bit & 7)
	v := uint32(val&0x3F) << shift
	// byte0：清 [shift,shift+5]∩[0,7]，写入 v 的低 8 位。
	clear0 := uint32(0x3F) << shift
	regs[byteIdx] = byte((uint32(regs[byteIdx]) & ^clear0) | (v & 0xFF))
	if shift > 2 { // 有高位溢入 byte1
		overflowBits := 6 - (8 - shift) // 落在 byte1 的位数（shift>2 时 = shift-2）
		clear1 := (uint32(0x3F) >> (8 - shift)) & ((uint32(1) << overflowBits) - 1)
		regs[byteIdx+1] = byte((uint32(regs[byteIdx+1]) & ^clear1) | ((v >> 8) & 0xFF))
	}
}

// hllAddReg 向寄存器组添加一个元素，返回是否有寄存器变大。
func hllAddReg(regs []byte, elem string) bool {
	hash := murmur64a([]byte(elem), 0xadc83b19)
	idx := hash & hllRegisterMask
	hash >>= hllP
	hash |= 1 << 50 // 界定位：保证 rho ≤ 51
	rho := uint8(bits.TrailingZeros64(hash) + 1)
	if hllGetReg(regs, int(idx)) < rho {
		hllSetReg(regs, int(idx), rho)
		return true
	}
	return false
}

// hllSigma / hllTau 是 Redis hll-t（Otmar Ertl 最大似然估计）使用的辅助函数。
// 逐行复刻 redis/src/hll.c，保证与 Redis 逐值一致。
func hllSigma(x float64) float64 {
	if x == 1 {
		return math.Inf(1)
	}
	y := 1.0
	z := x
	var zp float64
	for zp != z {
		zp = z
		x *= x
		z += x * y
		y += y
	}
	return z
}

func hllTau(x float64) float64 {
	if x == 0 || x == 1 {
		return 0
	}
	y := 1.0
	z := 1 - x
	var zp float64
	for zp != z {
		zp = z
		x = math.Sqrt(x)
		y *= 0.5
		t := 1 - x
		z -= t * t * y
	}
	return z / 3
}

// hllCount 由寄存器组（hllRegisters 个 6 位）计算基数，采用 Redis 的
// Otmar Ertl 最大似然估计——与 Redis 8.2.1 PFCOUNT 逐值一致（实测 n=1..50000）。
func hllCount(regs []byte) int64 {
	const q = 50
	m := float64(hllRegisters)
	var hist [64]int64
	for i := range hllRegisters {
		hist[hllGetReg(regs, i)]++
	}
	// index register j is at bit position j (0-based), so hist[q+1] counts
	// registers whose rho == q+1.
	z := m * hllTau((m-float64(hist[q+1]))/m)
	for j := q; j >= 1; j-- {
		z += float64(hist[j])
		z *= 0.5
	}
	z += m * hllSigma(float64(hist[0])/m)
	return int64(math.Round(hllAlpha * m * m / z))
}

// hllEstimate 由密集寄存器计算基数（保留旧名，内部转 hllCount）。
func hllEstimate(regs []byte) int64 { return hllCount(regs) }

// hllNewDenseBlob 生成一个全零寄存器的密集 HLL 字符串值。
func hllNewDenseBlob() []byte {
	blob := make([]byte, hllDenseSize)
	copy(blob, hllMagic)
	blob[4] = hllDenseEnc
	binary.LittleEndian.PutUint64(blob[8:16], hllCardNotCached)
	return blob
}

// hllPackDense 把寄存器组封装为完整 HYLL 密集字符串值。
func hllPackDense(regs []byte) []byte {
	blob := hllNewDenseBlob()
	copy(blob[hllHdrSize:], regs)
	return blob
}

// hllParse 校验并解析字符串值为密集寄存器。
//   - 非 HLL 字符串 / 空串 / 错误魔数 / 稀疏编码 → errHLLNotValid
//   - 带 HYLL 密集头但长度不符（APPEND 等破坏）→ errHLLCorrupt
func hllParse(blob []byte) ([]byte, error) {
	if len(blob) < hllHdrSize {
		return nil, errHLLNotValid
	}
	if string(blob[:4]) != string(hllMagic) {
		return nil, errHLLNotValid
	}
	enc := blob[4]
	if enc != hllDenseEnc && enc != hllSparseEnc {
		return nil, errHLLNotValid
	}
	if enc == hllSparseEnc {
		// 稀疏编码（仅 Redis 写出）：本实现只写密集，稀疏输入按不支持处理。
		return nil, errHLLNotValid
	}
	if len(blob) != hllDenseSize {
		return nil, errHLLCorrupt
	}
	return blob[hllHdrSize:], nil
}

// hllReadStringInTxn 读取键的字符串值与存活/类型。
// 返回 (blob, exists, error)；类型非 string → ErrWrongType。
func (s *BotreonStore) hllReadStringInTxn(txn *badger.Txn, key string) ([]byte, bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return nil, false, err
	}
	if !alive {
		return nil, false, nil
	}
	if keyType != KeyTypeString {
		return nil, false, ErrWrongType
	}
	blob, err := s.getStringBytes(txn, key)
	if err != nil {
		return nil, false, err
	}
	return blob, true, nil
}

// PFAdd 实现 Redis PFADD。
// 返回值：1 = HLL 被创建或有寄存器更新；0 = 无变化。
// 空元素：键不存在 → 创建空 HLL 回 1；键存在（合法 HLL）→ 回 0。
func (s *BotreonStore) PFAdd(key string, elements ...string) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var changed int64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		changed = 0
		blob, exists, err := s.hllReadStringInTxn(txn, key)
		if err != nil {
			return err
		}
		var regs []byte
		if exists {
			regs, err = hllParse(blob)
			if err != nil {
				return err
			}
			// 拷贝，避免在错误路径上原地修改共享缓冲。
			regs = append([]byte(nil), regs...)
		} else {
			regs = make([]byte, hllDenseBytes)
		}

		if len(elements) == 0 {
			if exists {
				return nil // 空操作：不建不写
			}
			changed = 1
		} else {
			for _, e := range elements {
				if hllAddReg(regs, e) {
					changed = 1
				}
			}
			if changed == 0 && exists {
				return nil
			}
			if changed == 0 {
				changed = 1 // 新键即使元素落在同寄存器，也算创建
			}
		}

		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		// 保留既有 TTL（PFADD 原地修改，Redis 语义）；新键无 TTL。
		return setEntryPreserveTTL(txn, []byte(s.stringKey(key)), hllPackDense(regs))
	}, 30, encodePropagateStringArgs([]byte("PFADD"), append([]string{key}, elements...)))
	return changed, err
}

// PFCount 实现 Redis PFCOUNT（单键直接估计，多键先合并再估计）。
func (s *BotreonStore) PFCount(keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	var estimate int64
	err := s.db.View(func(txn *badger.Txn) error {
		var acc []byte // 多键合并累加器
		for _, key := range keys {
			blob, exists, err := s.hllReadStringInTxn(txn, key)
			if err != nil {
				return err
			}
			if !exists {
				continue // 缺失键按空 HLL 参与（不影响）
			}
			regs, err := hllParse(blob)
			if err != nil {
				return err
			}
			if acc == nil {
				acc = append([]byte(nil), regs...)
			} else {
				for i := range hllRegisters {
					if hllGetReg(regs, i) > hllGetReg(acc, i) {
						hllSetReg(acc, i, hllGetReg(regs, i))
					}
				}
			}
		}
		if acc != nil {
			estimate = hllEstimate(acc)
		}
		return nil
	})
	return estimate, err
}

// PFMerge 实现 Redis PFMERGE：dest = dest ∪ 各 source（逐寄存器取最大）。
// 总是写 dest（覆盖、清 TTL）；源/目标的类型与合法性错误先于写入返回。
func (s *BotreonStore) PFMerge(destKey string, sourceKeys ...string) error {
	unlock := s.keyLockMgr.LockMulti(append([]string{destKey}, sourceKeys...))
	defer unlock()
	return s.retryUpdate(func(txn *badger.Txn) error {
		var destRegs []byte
		// 目标（若存在）先参与合并。
		if blob, exists, err := s.hllReadStringInTxn(txn, destKey); err != nil {
			return err
		} else if exists {
			regs, err := hllParse(blob)
			if err != nil {
				return err
			}
			destRegs = append([]byte(nil), regs...)
		}
		if destRegs == nil {
			destRegs = make([]byte, hllDenseBytes)
		}
		for _, src := range sourceKeys {
			blob, exists, err := s.hllReadStringInTxn(txn, src)
			if err != nil {
				return err
			}
			if !exists {
				continue
			}
			regs, err := hllParse(blob)
			if err != nil {
				return err
			}
			for i := range hllRegisters {
				if hllGetReg(regs, i) > hllGetReg(destRegs, i) {
					hllSetReg(destRegs, i, hllGetReg(regs, i))
				}
			}
		}
		// 写入 dest。dest 只可能是"缺失"或"合法 HLL 字符串"（其它类型/普通
		// 字符串已在上面报错），故用 setEntryPreserveTTL：保留既有 HLL 的 TTL
		// （Redis PFMERGE 原地合并、保留 dest TTL），新键无 TTL。
		if err := txn.Set(TypeOfKeyGet(destKey), []byte(KeyTypeString)); err != nil {
			return err
		}
		return setEntryPreserveTTL(txn, []byte(s.stringKey(destKey)), hllPackDense(destRegs))
	}, 30, encodePropagateStringArgs([]byte("PFMERGE"), append([]string{destKey}, sourceKeys...)))
}

// RestoreHLL 恢复旧格式（内部 hyperloglog 类型）RDB 数据：
// 旧值为 [enc byte][每寄存器 1 字节的寄存器组]，转换为 Redis 密集字符串值。
// 新数据不再有该类型（HLL 已是 string），此路径仅兼容旧 DUMP 载荷。
func (s *BotreonStore) RestoreHLL(key string, data []byte) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	regs := make([]byte, hllDenseBytes)
	if len(data) > 1 {
		for i := 0; i < len(data)-1 && i < hllRegisters; i++ {
			hllSetReg(regs, i, data[1+i]&0x3F)
		}
	}
	return s.retryUpdate(func(txn *badger.Txn) error {
		if _, _, err := s.stringOverwritePrepareInTxn(txn, key); err != nil {
			return err
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeString)); err != nil {
			return err
		}
		return s.setValueWithCompression(txn, []byte(s.stringKey(key)), hllPackDense(regs))
	}, 30)
}

// PFInfo 是项目自有扩展（Redis 核心无 PFINFO 命令），返回编码/基数/大小。
func (s *BotreonStore) PFInfo(key string) (map[string]int64, error) {
	info := make(map[string]int64)
	err := s.db.View(func(txn *badger.Txn) error {
		blob, exists, err := s.hllReadStringInTxn(txn, key)
		if err != nil {
			return err
		}
		if !exists {
			return errors.New("key does not exist")
		}
		regs, err := hllParse(blob)
		if err != nil {
			return err
		}
		info["encoding"] = hllDenseEnc
		info["card"] = hllEstimate(regs)
		info["size"] = int64(len(blob))
		return nil
	})
	return info, err
}
