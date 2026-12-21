package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// ErrStreamNotFound 表示 stream 不存在（XADD NOMKSTREAM 语义）
var ErrStreamNotFound = errors.New("the stream does not exist")

// ErrInvalidStreamID 与 Redis 8 的通用 stream ID 错误文案对齐。
var ErrInvalidStreamID = errors.New("ERR Invalid stream ID specified as stream command argument")

const (
	prefixStream  = "stream:"
	streamMeta    = ":meta"
	streamData    = ":data"
	streamGroups  = ":groups"
	streamPending = ":pending"

	// streamSeqAuto 表示 "<ts>-*" 形式的自动序列号（XADD 专有）。
	streamSeqAuto = int64(-1)
)

// StreamEntry represents a single entry in a stream
type StreamEntry struct {
	ID string
	// Fields 为字段名到值的映射（向后兼容）。重复字段（XADD k * f 1 f 2
	// 在 Redis 中合法且保留两条）时 Fields 只含最后一条，完整数据在
	// FieldOrder + FieldValues 中。
	Fields map[string]string
	// FieldOrder 按插入序记录字段名（可能含重复）；nil 表示旧格式数据，
	// 回复按字典序输出。
	FieldOrder []string
	// FieldValues 按 FieldOrder 对应的值。
	FieldValues []string
	Timestamp   int64
	Sequence    int64
}

// OrderedFields 返回按插入序的 (field, value) 对；旧格式数据按字典序。
func (e *StreamEntry) OrderedFields() [][2]string {
	if e.FieldOrder != nil {
		out := make([][2]string, 0, len(e.FieldOrder))
		for i, f := range e.FieldOrder {
			if i < len(e.FieldValues) {
				out = append(out, [2]string{f, e.FieldValues[i]})
			} else {
				out = append(out, [2]string{f, e.Fields[f]})
			}
		}
		return out
	}
	out := make([][2]string, 0, len(e.Fields))
	for _, f := range sortedKeysOf(e.Fields) {
		out = append(out, [2]string{f, e.Fields[f]})
	}
	return out
}

func sortedKeysOf(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

// encodeStreamFields 将字段按插入序编码为 JSON 对数组（[[f,v],...]，保留顺序与重复）。
func encodeStreamFields(order []string, values []string) []byte {
	var b strings.Builder
	b.WriteByte('[')
	for i := range order {
		if i > 0 {
			b.WriteByte(',')
		}
		v := ""
		if i < len(values) {
			v = values[i]
		}
		kb, _ := json.Marshal(order[i])
		vb, _ := json.Marshal(v)
		b.WriteByte('[')
		b.Write(kb)
		b.WriteByte(',')
		b.Write(vb)
		b.WriteByte(']')
	}
	b.WriteByte(']')
	return []byte(b.String())
}

// decodeStreamFields 解析条目字段载荷：新格式为 [[f,v],...]（保留顺序与重复），
// 旧格式为 {"f":"v",...}（无序，按字典序输出）。
func decodeStreamFields(val []byte) (map[string]string, []string, []string, error) {
	trimmed := strings.TrimSpace(string(val))
	if strings.HasPrefix(trimmed, "[") {
		var pairs [][2]string
		if err := json.Unmarshal(val, &pairs); err != nil {
			// 兼容读取损坏数据
			fields := map[string]string{}
			return fields, nil, nil, nil
		}
		fields := make(map[string]string, len(pairs))
		order := make([]string, 0, len(pairs))
		values := make([]string, 0, len(pairs))
		for _, p := range pairs {
			fields[p[0]] = p[1]
			order = append(order, p[0])
			values = append(values, p[1])
		}
		return fields, order, values, nil
	}
	fields := map[string]string{}
	if err := json.Unmarshal(val, &fields); err != nil {
		return nil, nil, nil, err
	}
	return fields, nil, nil, nil
}

// StreamGroup represents a consumer group
type StreamGroup struct {
	Name            string
	LastDeliveredID string
	Consumers       map[string]*StreamConsumer
	Pending         map[string]*StreamPendingEntry
	// EntriesRead：组已读取条数（Redis entries-read；<0 = 未知/未初始化）
	EntriesRead int64
	// LagKnown：lag 是否可计算（XGROUP SETID 显式 ID 后失效）
	LagKnown bool
}

// StreamConsumer represents a consumer within a group
type StreamConsumer struct {
	Name     string
	LastSeen int64
	// LastRead：最后一次成功读取的时间（ms）；0 = 从未读取（inactive=-1）
	LastRead int64
}

// touchStreamConsumer 更新消费者的 seen/active 时间，并在需要时创建消费者。
// XCLAIM/XAUTOCLAIM 即使没有认领条目也会创建消费者，但只有成功认领才刷新 LastRead。
func touchStreamConsumer(group *StreamGroup, name string, now int64, claimed bool) {
	if group.Consumers == nil {
		group.Consumers = make(map[string]*StreamConsumer)
	}
	consumer, exists := group.Consumers[name]
	if !exists {
		consumer = &StreamConsumer{Name: name}
		group.Consumers[name] = consumer
	}
	consumer.LastSeen = now
	if claimed {
		consumer.LastRead = now
	}
}

// StreamPendingEntry represents a pending entry in a consumer group
type StreamPendingEntry struct {
	ID            string
	Consumer      string
	DeliveryCount int64
	LastDelivery  int64
}

// StreamInfo contains stream metadata
type StreamInfo struct {
	Length         int64
	FirstID        string
	LastID         string
	MaxDeletedID   string
	Groups         map[string]*StreamGroup
	RadixTreeKeys  int64
	RadixTreeNodes int64
	// EntriesAdded：历史累计添加条数（Redis entries-added；trim 后不减）
	EntriesAdded int64
}

// StreamXAddOptions contains options for XADD
type StreamXAddOptions struct {
	// MaxLen：MAXLEN 值；仅 MaxLenSet 时生效（0 = 全删，Redis 语义）
	MaxLen       int64
	MaxLenSet    bool
	MaxLenApprox int64
	MinID        string
	NoMkStream   bool // NOMKSTREAM：stream 不存在时不创建（Redis 语义）
	// FieldOrder/FieldValues：字段插入序（保留重复字段）；nil 时按 Fields 字典序
	FieldOrder  []string
	FieldValues []string
}

// parseStreamID parses a stream ID string to (timestamp, sequence).
// 支持完整 "<ts>-<seq>"、部分 "<ts>"（seq=0）与 XADD 的 "<ts>-*"（seq=streamSeqAuto）。
// "<ts>-*" 仅在 allowAuto 下合法。无效格式返回 ErrInvalidStreamID。
func parseStreamID(id string) (int64, int64, error) {
	return parseStreamIDOpt(id, false)
}

func parseStreamIDOpt(id string, allowAuto bool) (int64, int64, error) {
	if id == "*" || id == "+" || id == "-" || id == "" {
		return 0, 0, ErrInvalidStreamID
	}
	parts := strings.Split(id, "-")
	switch len(parts) {
	case 1:
		ts, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return 0, 0, ErrInvalidStreamID
		}
		return ts, 0, nil
	case 2:
		ts, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return 0, 0, ErrInvalidStreamID
		}
		if parts[1] == "*" {
			if allowAuto {
				return ts, streamSeqAuto, nil
			}
			return 0, 0, ErrInvalidStreamID
		}
		seq, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || seq < 0 {
			return 0, 0, ErrInvalidStreamID
		}
		return ts, seq, nil
	default:
		return 0, 0, ErrInvalidStreamID
	}
}

// parseStreamRangeID 解析 XRANGE/XREVRANGE 的区间端点：
// "-" → (MinInt64, 0, inclusive)；"+" → (MaxInt64, MaxInt64, inclusive)；
// "(id" → exclusive；部分 ID "<ts>" 作为起点补 seq 0、作为终点补 seq MaxInt64。
func parseStreamRangeID(id string, isStart bool) (int64, int64, bool, error) {
	exclusive := false
	if strings.HasPrefix(id, "(") {
		exclusive = true
		id = id[1:]
	}
	if id == "" {
		return 0, 0, false, ErrInvalidStreamID
	}
	if id == "-" {
		if exclusive {
			return 0, 0, false, ErrInvalidStreamID
		}
		return minInt64Value(), 0, false, nil
	}
	if id == "+" {
		if exclusive {
			return 0, 0, false, ErrInvalidStreamID
		}
		return maxInt64Value(), maxInt64Value(), false, nil
	}
	ts, seq, err := parseStreamID(id)
	if err != nil {
		return 0, 0, false, err
	}
	if !strings.Contains(id, "-") && !isStart {
		// 部分终点 ID："<ts>" → "<ts>-<max-seq>"（Redis 语义）
		seq = maxInt64Value()
	}
	return ts, seq, exclusive, nil
}

func minInt64Value() int64 { return -1 << 63 }

func maxInt64Value() int64 { return 1<<63 - 1 }

// compareStreamIDParts 按数值比较 (ts, seq)。
func compareStreamIDParts(ts1, seq1, ts2, seq2 int64) int {
	if ts1 < ts2 {
		return -1
	}
	if ts1 > ts2 {
		return 1
	}
	if seq1 < seq2 {
		return -1
	}
	if seq1 > seq2 {
		return 1
	}
	return 0
}

// formatStreamID formats (timestamp, sequence) to string
func formatStreamID(timestamp, sequence int64) string {
	return fmt.Sprintf("%d-%d", timestamp, sequence)
}

// streamKey returns the key for stream metadata
func streamKey(key string) []byte {
	return []byte(prefixStream + key + streamMeta)
}

// streamDataKey returns the key for stream entry data.
// 编码为 16 字节大端（ts, seq）二进制（ST-02a）：字典序 == 数值序，
// 修复字符串 ID 下 "100-10" < "100-9" 的排序错误。
func streamDataKey(key string, ts, seq int64) []byte {
	b := make([]byte, 0, len(prefixStream)+len(key)+len(streamData)+1+16)
	b = append(b, prefixStream...)
	b = append(b, key...)
	b = append(b, streamData...)
	b = append(b, ':')
	var num [16]byte
	binary.BigEndian.PutUint64(num[:8], uint64(ts))
	binary.BigEndian.PutUint64(num[8:], uint64(seq))
	return append(b, num[:]...)
}

// streamDataPrefix returns the prefix for all entry data keys
func streamDataPrefix(key string) []byte {
	return []byte(prefixStream + key + streamData + ":")
}

// streamIDFromDataKey 从 16 字节二进制尾缀还原 (ts, seq)。
func streamIDFromDataKey(k, prefix []byte) (int64, int64, bool) {
	if len(k) != len(prefix)+16 {
		return 0, 0, false
	}
	ts := int64(binary.BigEndian.Uint64(k[len(prefix) : len(prefix)+8]))
	seq := int64(binary.BigEndian.Uint64(k[len(prefix)+8:]))
	return ts, seq, true
}

// streamGroupKey returns the key for consumer groups
func streamGroupKey(key string) []byte {
	return []byte(prefixStream + key + streamGroups)
}

// streamGroupDataKey returns the key for a specific group
func streamGroupDataKey(key, group string) []byte {
	return []byte(prefixStream + key + streamGroups + ":" + group)
}

// streamMetaData for encoding stream metadata
type streamMetaData struct {
	Length       int64
	FirstID      int64
	FirstSeq     int64
	LastID       int64
	LastSeq      int64
	MaxDeletedID int64
	MaxDelSeq    int64
	// EntriesAdded：历史累计添加条数（Redis entries-added）
	EntriesAdded int64
}

func encodeStreamMeta(m *streamMetaData) []byte {
	b := make([]byte, 64)
	binary.BigEndian.PutUint64(b[:8], uint64(m.Length))
	binary.BigEndian.PutUint64(b[8:16], uint64(m.FirstID))
	binary.BigEndian.PutUint64(b[16:24], uint64(m.FirstSeq))
	binary.BigEndian.PutUint64(b[24:32], uint64(m.LastID))
	binary.BigEndian.PutUint64(b[32:40], uint64(m.LastSeq))
	binary.BigEndian.PutUint64(b[40:48], uint64(m.MaxDeletedID))
	binary.BigEndian.PutUint64(b[48:56], uint64(m.MaxDelSeq))
	binary.BigEndian.PutUint64(b[56:64], uint64(m.EntriesAdded))
	return b
}

func decodeStreamMeta(b []byte) (*streamMetaData, error) {
	m := &streamMetaData{}
	switch len(b) {
	case 64:
		m.Length = int64(binary.BigEndian.Uint64(b[:8]))
		m.FirstID = int64(binary.BigEndian.Uint64(b[8:16]))
		m.FirstSeq = int64(binary.BigEndian.Uint64(b[16:24]))
		m.LastID = int64(binary.BigEndian.Uint64(b[24:32]))
		m.LastSeq = int64(binary.BigEndian.Uint64(b[32:40]))
		m.MaxDeletedID = int64(binary.BigEndian.Uint64(b[40:48]))
		m.MaxDelSeq = int64(binary.BigEndian.Uint64(b[48:56]))
		m.EntriesAdded = int64(binary.BigEndian.Uint64(b[56:64]))
	case 48:
		// 旧格式：MaxDelSeq 与 EntriesAdded 未持久化（0）
		m.Length = int64(binary.BigEndian.Uint64(b[:8]))
		m.FirstID = int64(binary.BigEndian.Uint64(b[8:16]))
		m.FirstSeq = int64(binary.BigEndian.Uint64(b[16:24]))
		m.LastID = int64(binary.BigEndian.Uint64(b[24:32]))
		m.LastSeq = int64(binary.BigEndian.Uint64(b[32:40]))
		m.MaxDeletedID = int64(binary.BigEndian.Uint64(b[40:48]))
	default:
		return nil, errors.New("invalid stream metadata size")
	}
	// 兼容历史数据：entries-added 缺失时以当前长度近似
	if m.EntriesAdded < m.Length {
		m.EntriesAdded = m.Length
	}
	return m, nil
}

// streamKeys extracts stream keys from the args array (key/startID pairs)
func streamKeys(args []string) []string {
	keys := make([]string, 0, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		keys = append(keys, args[i])
	}
	return keys
}

// StreamType checks if a key is a stream
func (s *BotreonStore) StreamType(key string) (bool, error) {
	var exists bool
	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		metaKey := streamKey(key)
		_, err := txn.Get(metaKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			exists = false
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

// nowMS 返回当前毫秒时间戳。
func nowMS() int64 {
	return time.Now().UnixNano() / int64(time.Millisecond)
}

// ParseStreamIDForServer 供 server 层校验 stream ID 格式（导出包装）。
func ParseStreamIDForServer(id string) (int64, int64, error) {
	return parseStreamID(id)
}

// StreamIDFromDataKeyOf 导出包装（RDB 生成路径用）。
func StreamIDFromDataKeyOf(k, prefix []byte) (int64, int64, bool) {
	return streamIDFromDataKey(k, prefix)
}

// FormatStreamIDOf 导出包装。
func FormatStreamIDOf(ts, seq int64) string {
	return formatStreamID(ts, seq)
}

// DecodeStreamFieldsOf 导出包装：解析条目载荷（新旧格式兼容）。
func DecodeStreamFieldsOf(val []byte) (map[string]string, []string, []string, error) {
	return decodeStreamFields(val)
}
