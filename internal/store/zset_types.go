package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"strconv"
)

const (
	prefixKeySortedSetBytes = "zset:"
	sortedSetIndex          = ":index:"
	sortedSetData           = ":data:"
	UnderScore              = "_"
	KeyTypeSortedSet        = "zset"
)

// ZSetMember 定义排序集成员结构体
type ZSetMember struct {
	Member string
	Score  float64
}

// ZSetsMetaValue 定义元数据结构体，存储成员数量和版本
//
// Design note on Version (uint32):
//   - Version is bumped on every ZADD/ZINCRBY/ZREM that modifies the sorted set.
//   - uint32 wraps at ~4.3 billion. After wrap, a new index key may collide with
//     an old index key from a previous version. In practice this requires ~4.3B
//     mutations on a single sorted set, which is virtually impossible under normal
//     workloads. If such scale is anticipated, consider migrating to uint64.
type ZSetsMetaValue struct {
	Card    int64
	Version uint32
}

// encodeScoreInto 把 score 编码写入 dst[:8]（调用方保证 len(dst) >= 8）。
func encodeScoreInto(dst []byte, score float64) {
	// Redis normalizes -0 to 0 for sorted-set scores; preserving the sign bit
	// would make decodeScore turn the key back into NaN.
	if score == 0 {
		score = 0
	}
	bits := math.Float64bits(score)
	if score >= 0 {
		bits ^= 0x8000000000000000
	} else {
		bits = ^bits
	}
	binary.BigEndian.PutUint64(dst, bits)
}

// FormatScoreStorage formats a score for RDB/DUMP persistence with full
// round-trip precision (Redis stores the shortest decimal representation).
func FormatScoreStorage(score float64) string {
	if score == 0 {
		return "0"
	}
	return strconv.FormatFloat(score, 'g', -1, 64)
}

// encodeScore 优化分数编码，确保负分数正确排序
func encodeScore(score float64) []byte {
	b := make([]byte, 8)
	encodeScoreInto(b, score)
	return b
}

// zsetIndexSeekKey 构造 prefix + encodeScore(score) 的 Seek 键（单次分配）。
// prefix 来自 keyBadgerGet（append 构造，cap 可能大于 len），直接 append 会与其
// 共享底层数组，因此必须复制到新缓冲区；旧写法 slices.Clone + encodeScore +
// append 扩容共产生 3 次分配。
func zsetIndexSeekKey(prefix []byte, score float64) []byte {
	b := make([]byte, len(prefix)+8)
	copy(b, prefix)
	encodeScoreInto(b[len(prefix):], score)
	return b
}

// decodeScore 从字节解码回 float64
func decodeScore(b []byte) float64 {
	bits := binary.BigEndian.Uint64(b)
	if bits&0x8000000000000000 == 0 {
		bits = ^bits
	} else {
		bits ^= 0x8000000000000000
	}
	return math.Float64frombits(bits)
}

// DecodeScore 是 decodeScore 的公开导出版本，供 replication 包使用。
// 将 encodeScore 编码的字节还原为 float64 分数值。
func DecodeScore(b []byte) float64 {
	return decodeScore(b)
}

// encodeMeta 编码元数据
func encodeMeta(meta ZSetsMetaValue) []byte {
	b := make([]byte, 12)
	// #nosec G115 - Card is bounded by practical sorted set size limits
	binary.BigEndian.PutUint64(b[:8], uint64(meta.Card))
	binary.BigEndian.PutUint32(b[8:], meta.Version)
	return b
}

// decodeMeta 解码元数据
func decodeMeta(b []byte) (ZSetsMetaValue, error) {
	if len(b) != 12 {
		return ZSetsMetaValue{}, errors.New("invalid meta data")
	}
	// #nosec G115 - card is bounded by practical sorted set size limits
	card := int64(binary.BigEndian.Uint64(b[:8]))
	version := binary.BigEndian.Uint32(b[8:])
	return ZSetsMetaValue{Card: card, Version: version}, nil
}

func sortedSetKeyMeta(zSetName string) []byte {
	return []byte(prefixKeySortedSetBytes + zSetName + ":meta")
}

func sortedSetKeyIndex(zSetName string, score float64, member string, version uint32) []byte {
	// zset:<name>:index:<8B score>:<member>:<4B version> —— 单次分配。
	b := make([]byte, 0, len(prefixKeySortedSetBytes)+len(zSetName)+len(sortedSetIndex)+8+1+len(member)+1+4)
	b = append(b, prefixKeySortedSetBytes...)
	b = append(b, zSetName...)
	b = append(b, sortedSetIndex...)
	b = append(
		b,
		0,
		0,
		0,
		0,
		0,
		0,
		0,
		0,
	)
	encodeScoreInto(b[len(b)-8:], score)
	b = append(b, ':')
	b = append(b, member...)
	b = append(b, ':')
	b = binary.BigEndian.AppendUint32(b, version)
	return b
}

func sortedSetKeyMember(zSetName, member string) []byte {
	return []byte(prefixKeySortedSetBytes + zSetName + sortedSetData + member)
}

// encodeDataValue packs score (8 bytes, sorted-ordered) + version (4 bytes) into
// a 12-byte value. The score bytes are the same as encodeScore (IEEE 754 bit-flip
// for correct byte-order sorting). This allows reading both score and version from
// a single key lookup, eliminating the need to read the meta key for version.
func encodeDataValue(score float64, version uint32) []byte {
	b := make([]byte, 12)
	copy(b[:8], encodeScore(score))
	binary.BigEndian.PutUint32(b[8:], version)
	return b
}

// decodeDataValue unpacks score + version from a data value.
// Backward compatible: accepts both old 8-byte (score-only, version=0)
// and new 12-byte (score+version) formats.
func decodeDataValue(val []byte) (float64, uint32) {
	if len(val) >= 12 {
		score := decodeScore(val[:8])
		version := binary.BigEndian.Uint32(val[8:])
		return score, version
	}
	// Legacy 8-byte format: score only, assume version 0
	if len(val) >= 8 {
		score := decodeScore(val[:8])
		return score, 0
	}
	return 0, 0
}

// parseZSetIndexKey extracts score, member, version from a zset index key.
// Key format: zset:<name>:index:<8 byte score>:<member>:<4 byte version>
// This handles zSet names containing ':' unlike bytes.Split-based parsing.
func parseZSetIndexKey(key, prefix []byte) (score float64, member string, version uint32, ok bool) {
	if !bytes.HasPrefix(key, prefix) {
		return 0, "", 0, false
	}
	remaining := key[len(prefix):]
	if len(remaining) < 14 {
		return 0, "", 0, false
	}
	score = decodeScore(remaining[:8])
	member = string(remaining[9 : len(remaining)-5])
	version = binary.BigEndian.Uint32(remaining[len(remaining)-4:])
	return score, member, version, true
}

func keyBadgerGet(prefix string, key []byte) []byte {
	b := make([]byte, len(prefix)+len(key))
	copy(b, prefix)
	copy(b[len(prefix):], key)
	return b
}
