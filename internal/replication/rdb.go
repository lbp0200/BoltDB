package replication

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc64"
	"io"
	"math"

	"github.com/dgraph-io/badger/v4"
	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/store"
)

const (
	RDBMagicString = "REDIS"
	RDBVersion     = "0009" // Redis RDB version 9

	// RDB type bytes (BoltDB subset; not full Redis type map)
	rdbTypeString           byte = 0
	rdbTypeList             byte = 1
	rdbTypeSet              byte = 2
	rdbTypeHash             byte = 3
	rdbTypeZSet             byte = 4
	rdbTypeStream           byte = 5 // entries only (legacy)
	rdbTypeGeo              byte = 6
	rdbTypeJSON             byte = 7
	rdbTypeTimeSeries       byte = 8
	rdbTypeHLL              byte = 9
	rdbTypeStreamWithGroups byte = 15 // entries + consumer groups/PEL
)

// RDBEncoder RDB编码器
type RDBEncoder struct {
	// buf 保留给既有 GenerateRDB/测试 API；流式编码时 buf=nil、w 为目标文件。
	buf      *bytes.Buffer
	w        io.Writer
	checksum hash.Hash64
	err      error
	scratch  [8]byte
}

// writeUint32 写入小端 uint32（替代反射式 binary.Write）。
func (enc *RDBEncoder) writeUint32(v uint32) {
	binary.LittleEndian.PutUint32(enc.scratch[:4], v)
	enc.write(enc.scratch[:4])
}

// writeInt64 写入小端 int64（按二进制补码，与 binary.Write 字节一致）。
func (enc *RDBEncoder) writeInt64(v int64) {
	binary.LittleEndian.PutUint64(enc.scratch[:8], uint64(v))
	enc.write(enc.scratch[:8])
}

// writeFloat64 写入小端 IEEE 754 float64。
func (enc *RDBEncoder) writeFloat64(v float64) {
	binary.LittleEndian.PutUint64(enc.scratch[:8], math.Float64bits(v))
	enc.write(enc.scratch[:8])
}

// NewRDBEncoder 创建新的RDB编码器
func NewRDBEncoder() *RDBEncoder {
	buf := &bytes.Buffer{}
	enc := &RDBEncoder{
		buf:      buf,
		w:        buf,
		checksum: crc64.New(crc64.MakeTable(crc64.ECMA)),
	}
	enc.writeHeader()
	return enc
}

func newRDBEncoderWriter(w io.Writer) *RDBEncoder {
	enc := &RDBEncoder{
		w:        w,
		checksum: crc64.New(crc64.MakeTable(crc64.ECMA)),
	}
	enc.writeHeader()
	return enc
}

// write 写入正常 RDB 内容并增量计算 CRC；流式目标的首个错误会被保留并返回。
func (enc *RDBEncoder) write(p []byte) {
	enc.writeInternal(p, true)
}

func (enc *RDBEncoder) writeRaw(p []byte) {
	enc.writeInternal(p, false)
}

func (enc *RDBEncoder) writeInternal(p []byte, withChecksum bool) {
	if enc.err != nil {
		return
	}
	n, err := enc.w.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		enc.err = err
		return
	}
	if withChecksum {
		_, _ = enc.checksum.Write(p)
	}
}

func (enc *RDBEncoder) writeByte(b byte) {
	enc.write([]byte{b})
}

func (enc *RDBEncoder) writeLiteralString(s string) {
	if enc.err != nil {
		return
	}
	n, err := io.WriteString(enc.w, s)
	if err == nil && n != len(s) {
		err = io.ErrShortWrite
	}
	if err != nil {
		enc.err = err
		return
	}
	_, _ = io.WriteString(enc.checksum, s)
}

// writeHeader 写入RDB文件头
func (enc *RDBEncoder) writeHeader() {
	enc.writeLiteralString(RDBMagicString)
	enc.writeLiteralString(RDBVersion)
}

// WriteDatabaseSelector 写入数据库选择器
func (enc *RDBEncoder) WriteDatabaseSelector(dbNum int) {
	enc.writeByte(0xFE) // FE = database selector
	// #nosec G115 - dbNum is a small positive integer (database index)
	enc.writeLength(uint64(dbNum))
}

// WriteKeyValue 写入键值对（expireTimeUnix = 0 表示无过期）
func (enc *RDBEncoder) WriteKeyValue(key string, value any, keyType string, expireTimeUnix int64) error {
	// 如果有TTL，写入过期时间
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD) // FD = expire time in seconds
		// #nosec G115 - expireTimeUnix is a valid Unix timestamp within uint32 range
		enc.writeUint32(uint32(expireTimeUnix))
	}

	// 写入值类型
	var typeByte byte
	switch keyType {
	case store.KeyTypeString:
		typeByte = 0 // STRING
	case store.KeyTypeList:
		typeByte = 1 // LIST
	case store.KeyTypeSet:
		typeByte = 2 // SET
	case store.KeyTypeHash:
		typeByte = 3 // HASH
	case store.KeyTypeSortedSet:
		typeByte = 4 // ZSET
	case store.KeyTypeStream:
		typeByte = 5 // STREAM
	case store.KeyTypeJSON:
		typeByte = 7 // JSON
	case store.KeyTypeTimeSeries:
		typeByte = 8 // TIMESERIES
	default:
		return fmt.Errorf("unknown key type: %s", keyType)
	}

	enc.writeByte(typeByte)

	// 写入键
	enc.writeString(key)

	// 写入值
	switch v := value.(type) {
	case string:
		enc.writeString(v)
	case []string:
		// List
		enc.writeLength(uint64(len(v)))
		for _, item := range v {
			enc.writeString(item)
		}
	case map[string][]byte:
		// Hash
		enc.writeLength(uint64(len(v)))
		for field, val := range v {
			enc.writeString(field)
			enc.writeBytes(val)
		}
	case []store.GeoMember:
		// GEO
		enc.writeLength(uint64(len(v)))
		for _, m := range v {
			enc.writeString(m.Member)
			enc.writeFloat64(m.Lat)
			enc.writeFloat64(m.Lon)
		}
	case []store.TimeSeriesDataPoint:
		// TIMESERIES
		enc.writeLength(uint64(len(v)))
		for _, p := range v {
			enc.writeInt64(p.Timestamp)
			enc.writeFloat64(p.Value)
		}
	default:
		return errors.New("unsupported value type")
	}

	return nil
}

// WriteStringKeyValue 写入字符串键值对（expireTimeUnix = 0 表示无过期）
func (enc *RDBEncoder) WriteStringKeyValue(key, value string, expireTimeUnix int64) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115 - expireTimeUnix is a valid Unix timestamp within uint32 range
		enc.writeUint32(uint32(expireTimeUnix))
	}

	enc.writeByte(0) // STRING type
	enc.writeString(key)
	enc.writeString(value)
	return nil
}

// WriteListKeyValue 写入列表键值对（expireTimeUnix = 0 表示无过期）
func (enc *RDBEncoder) WriteListKeyValue(key string, values []string, expireTimeUnix int64) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115 - expireTimeUnix is a valid Unix timestamp within uint32 range
		enc.writeUint32(uint32(expireTimeUnix))
	}

	enc.writeByte(1) // LIST type
	enc.writeString(key)
	enc.writeLength(uint64(len(values)))
	for _, v := range values {
		enc.writeString(v)
	}
	return nil
}

// WriteHashKeyValue 写入哈希键值对（expireTimeUnix = 0 表示无过期）
func (enc *RDBEncoder) WriteHashKeyValue(key string, fields map[string][]byte, expireTimeUnix int64) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115 - expireTimeUnix is a valid Unix timestamp within uint32 range
		enc.writeUint32(uint32(expireTimeUnix))
	}

	enc.writeByte(3) // HASH type
	enc.writeString(key)
	enc.writeLength(uint64(len(fields)))
	for field, value := range fields {
		enc.writeString(field)
		enc.writeBytes(value)
	}
	return nil
}

// WriteSetKeyValue 写入集合键值对（expireTimeUnix = 0 表示无过期）
func (enc *RDBEncoder) WriteSetKeyValue(key string, members []string, expireTimeUnix int64) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115 - expireTimeUnix is a valid Unix timestamp within uint32 range
		enc.writeUint32(uint32(expireTimeUnix))
	}

	enc.writeByte(2) // SET type
	enc.writeString(key)
	enc.writeLength(uint64(len(members)))
	for _, member := range members {
		enc.writeString(member)
	}
	return nil
}

// WriteJSONKeyValue 写入 JSON 键值对
func (enc *RDBEncoder) WriteJSONKeyValue(key, value string) error {
	return enc.WriteJSONKeyValueWithTTL(key, value, 0)
}

// WriteJSONKeyValueWithTTL 写入 JSON 键值对（附带 TTL 时写入 0xFD 过期头）
func (enc *RDBEncoder) WriteJSONKeyValueWithTTL(key, value string, expireTimeUnix int64) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115
		enc.writeUint32(uint32(expireTimeUnix))
	}
	enc.writeByte(7) // JSON type
	enc.writeString(key)
	enc.writeString(value)
	return nil
}

// WriteTimeSeriesKeyValue 写入 time series 键值对
func (enc *RDBEncoder) WriteTimeSeriesKeyValue(key string, points []store.TimeSeriesDataPoint) error {
	return enc.WriteTimeSeriesKeyValueWithTTL(key, points, 0)
}

// WriteTimeSeriesKeyValueWithTTL 写入 time series 键值对（附带 TTL）
func (enc *RDBEncoder) WriteTimeSeriesKeyValueWithTTL(
	key string,
	points []store.TimeSeriesDataPoint,
	expireTimeUnix int64,
) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115
		enc.writeUint32(uint32(expireTimeUnix))
	}
	enc.writeByte(8) // TIMESERIES type
	enc.writeString(key)
	enc.writeLength(uint64(len(points)))
	for _, p := range points {
		enc.writeInt64(p.Timestamp)
		enc.writeFloat64(p.Value)
	}
	return nil
}

// WriteTimeSeriesExtendedKeyValueWithTTL writes samples plus labels/policies/rules as type 16.
func (enc *RDBEncoder) WriteTimeSeriesExtendedKeyValueWithTTL(
	key string,
	points []store.TimeSeriesDataPoint,
	info *store.TimeSeriesInfo,
	expireTimeUnix int64,
) error {
	metadata, err := json.Marshal(info)
	if err != nil {
		return err
	}
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115
		enc.writeUint32(uint32(expireTimeUnix))
	}
	enc.writeByte(16)
	enc.writeString(key)
	enc.writeString(string(metadata))
	enc.writeLength(uint64(len(points)))
	for _, point := range points {
		enc.writeInt64(point.Timestamp)
		enc.writeFloat64(point.Value)
	}
	return nil
}

// WriteVectorSetKeyValueWithTTL 写入 Vector Set（RDB 类型 17）：
// key → dim → quantType → 元素数 → 每元素(name, elemJSON, attr)。
func (enc *RDBEncoder) WriteVectorSetKeyValueWithTTL(
	key string,
	dim int,
	quantType string,
	entries []store.VectorSetRDBEntry,
	expireTimeUnix int64,
) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115
		enc.writeUint32(uint32(expireTimeUnix))
	}
	enc.writeByte(17) // VECTORSET
	enc.writeString(key)
	enc.writeLength(uint64(dim))
	enc.writeString(quantType)
	enc.writeLength(uint64(len(entries)))
	for _, e := range entries {
		enc.writeString(e.Element)
		enc.writeString(e.ElemJSON)
		enc.writeString(e.Attr)
	}
	return nil
}

// WriteGeoKeyValue 写入 geo 键值对（expireTimeUnix = 0 表示无过期）
func (enc *RDBEncoder) WriteGeoKeyValue(key string, members []store.GeoMember, expireTimeUnix int64) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115 - expireTimeUnix is a valid Unix timestamp within uint32 range
		enc.writeUint32(uint32(expireTimeUnix))
	}

	enc.writeByte(6) // GEO type
	enc.writeString(key)
	enc.writeLength(uint64(len(members)))
	for _, m := range members {
		enc.writeString(m.Member)
		enc.writeFloat64(m.Lat)
		enc.writeFloat64(m.Lon)
	}
	return nil
}

// WriteHLLKeyValue 写入 HyperLogLog 键值对
func (enc *RDBEncoder) WriteHLLKeyValue(key string, data []byte) error {
	return enc.WriteHLLKeyValueWithTTL(key, data, 0)
}

// WriteHLLKeyValueWithTTL 写入 HLL 键值对（附带 TTL）
func (enc *RDBEncoder) WriteHLLKeyValueWithTTL(key string, data []byte, expireTimeUnix int64) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115
		enc.writeUint32(uint32(expireTimeUnix))
	}
	enc.writeByte(9) // HLL type
	enc.writeString(key)
	enc.writeBytes(data) // encoding byte + registers
	return nil
}

// WriteStreamKeyValue 写入 stream 键值对（条目 + consumer groups/PEL）。
// 使用 type 15 (rdbTypeStreamWithGroups)。旧 type 5 仅条目格式仍可由 loader 读取。
func (enc *RDBEncoder) WriteStreamKeyValue(key string, entries []store.StreamEntry, groups []store.StreamGroup) error {
	return enc.WriteStreamKeyValueWithTTL(
		key,
		entries,
		groups,
		0,
	)
}

// WriteStreamKeyValueWithTTL 写入 stream 键值对（附带 TTL）
func (enc *RDBEncoder) WriteStreamKeyValueWithTTL(
	key string,
	entries []store.StreamEntry,
	groups []store.StreamGroup,
	expireTimeUnix int64,
) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115
		enc.writeUint32(uint32(expireTimeUnix))
	}
	enc.writeByte(rdbTypeStreamWithGroups)
	enc.writeString(key)

	// Write metadata: length, firstID (ts-seq), lastID (ts-seq) 用于重建
	enc.writeLength(uint64(len(entries)))
	if len(entries) > 0 {
		enc.writeString(entries[0].ID)
		enc.writeString(entries[len(entries)-1].ID)
	} else {
		enc.writeString("0-0")
		enc.writeString("0-0")
	}

	// Write entries
	enc.writeLength(uint64(len(entries)))
	for _, entry := range entries {
		enc.writeString(entry.ID)
		enc.writeLength(uint64(len(entry.Fields)))
		for k, v := range entry.Fields {
			enc.writeString(k)
			enc.writeString(v)
		}
	}

	// Consumer groups + PEL
	enc.writeLength(uint64(len(groups)))
	for i := range groups {
		g := &groups[i]
		enc.writeString(g.Name)
		enc.writeString(g.LastDeliveredID)
		// consumers
		consumers := []*store.StreamConsumer{}
		for _, c := range g.Consumers {
			if c != nil {
				consumers = append(consumers, c)
			}
		}
		enc.writeLength(uint64(len(consumers)))
		for _, c := range consumers {
			enc.writeString(c.Name)
			enc.writeInt64(c.LastSeen)
		}
		// pending
		pending := []*store.StreamPendingEntry{}
		for _, p := range g.Pending {
			if p != nil {
				pending = append(pending, p)
			}
		}
		enc.writeLength(uint64(len(pending)))
		for _, p := range pending {
			enc.writeString(p.ID)
			enc.writeString(p.Consumer)
			enc.writeInt64(p.DeliveryCount)
			enc.writeInt64(p.LastDelivery)
		}
	}
	return nil
}

// WriteSortedSetKeyValue 写入有序集合键值对（expireTimeUnix = 0 表示无过期）
func (enc *RDBEncoder) WriteSortedSetKeyValue(key string, members []store.ZSetMember, expireTimeUnix int64) error {
	if expireTimeUnix > 0 {
		enc.writeByte(0xFD)
		// #nosec G115 - expireTimeUnix is a valid Unix timestamp within uint32 range
		enc.writeUint32(uint32(expireTimeUnix))
	}

	enc.writeByte(4) // ZSET type
	enc.writeString(key)
	enc.writeLength(uint64(len(members)))
	for _, m := range members {
		enc.writeString(m.Member)
		scoreBytes := []byte(store.FormatScoreStorage(m.Score))
		enc.writeBytes(scoreBytes)
	}
	return nil
}

// WriteFooter 写入RDB文件尾。CRC 覆盖 EOF 标记在内的全部此前内容，
// 与旧版对完整 buffer 一次性计算的结果完全一致。
func (enc *RDBEncoder) WriteFooter() {
	enc.writeByte(0xFF) // FF = end of RDB file
	enc.writeRaw(enc.checksum.Sum(nil))
}

// Bytes 获取编码后的字节（仅 buffer 编码器；流式编码器返回 nil）。
func (enc *RDBEncoder) Bytes() []byte {
	if enc.buf == nil {
		return nil
	}
	return enc.buf.Bytes()
}

// WriteTo 写入到Writer（仅 buffer 编码器）。
func (enc *RDBEncoder) WriteTo(w io.Writer) (int64, error) {
	if enc.buf == nil {
		return 0, errors.New("streaming RDB encoder cannot be written again")
	}
	n, err := enc.buf.WriteTo(w)
	return n, err
}

// writeString 写入字符串（长度编码）
func (enc *RDBEncoder) writeString(s string) {
	enc.writeLength(uint64(len(s)))
	enc.writeLiteralString(s)
}

// writeBytes 写入字节数组
func (enc *RDBEncoder) writeBytes(b []byte) {
	enc.writeLength(uint64(len(b)))
	enc.write(b)
}

// writeLength 写入长度（使用Redis长度编码）
func (enc *RDBEncoder) writeLength(length uint64) {
	if length < 0x40 {
		// 6位长度
		enc.writeByte(byte(length))
	} else if length < 0x4000 {
		// 14位长度
		enc.writeByte(byte((length >> 8) | 0x40))
		enc.writeByte(byte(length & 0xFF))
	} else {
		// 32位长度
		enc.writeByte(0x80)
		// #nosec G115 - length is bounded by practical RDB size limits
		enc.writeUint32(uint32(length))
	}
}

// GenerateRDB 生成RDB快照
// 使用单个一致性视图事务，消除 TYPE_ 扫描与 value 读取之间的 TOCTOU。
// PrefetchValues: false 避免全库 value 预取导致的内存压力。
func GenerateRDB(s *store.BotreonStore) ([]byte, error) {
	rdb, _, err := GenerateRDBWithOffset(s, nil)
	return rdb, err
}

// GenerateRDBWithSnapshotLock 在调用方已持有 SnapshotMu 写锁的前提下
// 生成 RDB。与 processRequest 读锁（commit → PropagateCommand）配合，
// FULLRESYNC 看不到已提交未传播的写入。不绑定偏移的 BGSAVE 由 backup 层
// 在 Backup/BackupWithCompression 外包同一写栅栏，避免并发删除撕裂快照。
func GenerateRDBWithSnapshotLock(s *store.BotreonStore) ([]byte, error) {
	// 调用方已持写锁，这里直接复用 RDB 逻辑，不再额外加锁。
	return GenerateRDB(s)
}

// GenerateRDBWithOffset 生成RDB快照并返回快照对应的复制偏移量。
//
// snapshotOffset 在 badger View 事务内、所有数据读取完成后捕获（通过 offsetFn）。
// 注意：这是 View 内的一个时间点，不一定是 MVCC 快照的实际边界。
//
// 正确的 FULLRESYNC 用法：调用者在调用 GenerateRDB 之前应单独捕获
// GetMasterReplOffset()。这是安全的，因为所有写入的序关系是：
//
//	store.Set() (badger commit) → PropagateCommand() (offset 递增)
//
// 因此任何 offset < preViewSnapshotOffset 的写入在 badger View 开启前
// 已提交，一定在 MVCC 快照中可见。backlog 从 preViewSnapshotOffset 开始。
//
// offsetFn 如果为 nil，则不捕获偏移量（等效于 GenerateRDB）。
func GenerateRDBWithOffset(s *store.BotreonStore, offsetFn func() int64) ([]byte, int64, error) {
	enc := newRDBEncoderForStore(s)
	snapshotOffset, err := generateRDBWithEncoder(enc, s, offsetFn)
	return enc.finishRDB(snapshotOffset, err)
}

// GenerateRDBToWriter 以同一 View/编码逻辑把 RDB 直接流式写入 w。
// 与 GenerateRDB 的区别仅在输出目标：不为完整 RDB 构造 []byte，也不按 LSM
// 大小预分配堆内存；线格式（含 CRC footer）与 GenerateRDB 完全一致。
func GenerateRDBToWriter(s *store.BotreonStore, w io.Writer) error {
	if w == nil {
		return errors.New("RDB writer is nil")
	}
	enc := newRDBEncoderWriter(w)
	enc.WriteDatabaseSelector(0)
	_, err := generateRDBWithEncoder(enc, s, nil)
	_, _, err = enc.finishRDB(0, err)
	return err
}

func generateRDBWithEncoder(
	enc *RDBEncoder,
	s *store.BotreonStore,
	offsetFn func() int64,
) (int64, error) {
	var snapshotOffset int64

	// 遍历所有键，在同一个 View 事务中完成全部读取。
	// snapshotOffset 在 View 内部、所有读完成后捕获。
	err := s.GetDB().View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false // 显式读取，不预取任何值
		iter := txn.NewIterator(opts)
		defer iter.Close()

		prefix := []byte("TYPE_")
		for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
			if enc.err != nil {
				return enc.err
			}
			item := iter.Item()
			keyBytes := item.KeyCopy(nil)
			key := string(keyBytes[len(prefix):])

			typeVal, err := item.ValueCopy(nil)
			if err != nil {
				return fmt.Errorf("获取键类型失败 key=%s: %w", key, err)
			}
			keyType := string(typeVal)

			// HA-03：主值键（存活锚点）不存在的键是死键（过期容器/残留 TYPE_），
			// 不进 RDB——否则备份/FULLRESYNC 把已过期键连 TTL=0 一起复活。
			if vk := rdbPrimaryValueKey(keyType, key); vk != nil {
				if _, err := txn.Get(vk); err != nil {
					if errors.Is(err, badger.ErrKeyNotFound) {
						continue
					}
					return fmt.Errorf("检查键存活失败 key=%s: %w", key, err)
				}
			}

			ttl := readTTLFromValueTxn(txn, key, keyType)

			// 根据类型获取值并写入（同一 txn 内完成）
			switch keyType {
			case store.KeyTypeString:
				value, err := readStringInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取字符串值失败 key=%s: %w", key, err)
				}
				if err := enc.WriteStringKeyValue(key, value, ttl); err != nil {
					return fmt.Errorf("写入字符串值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeList:
				values, err := readListInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取列表值失败 key=%s: %w", key, err)
				}
				// 空列表（残留/竞态）不进 RDB——Redis 语义：空列表即不存在。
				if len(values) == 0 {
					continue
				}
				if err := enc.WriteListKeyValue(key, values, ttl); err != nil {
					return fmt.Errorf("写入列表值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeHash:
				fields, err := readHashInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取哈希值失败 key=%s: %w", key, err)
				}
				if err := enc.WriteHashKeyValue(key, fields, ttl); err != nil {
					return fmt.Errorf("写入哈希值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeSet:
				members, err := readSetInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取集合值失败 key=%s: %w", key, err)
				}
				if err := enc.WriteSetKeyValue(key, members, ttl); err != nil {
					return fmt.Errorf("写入集合值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeSortedSet:
				members, err := readZSetInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取有序集合值失败 key=%s: %w", key, err)
				}
				if err := enc.WriteSortedSetKeyValue(key, members, ttl); err != nil {
					return fmt.Errorf("写入有序集合值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeStream:
				entries, err := readStreamInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取stream值失败 key=%s: %w", key, err)
				}
				groups, gErr := readStreamGroupsInTxn(txn, key)
				if gErr != nil {
					logger.Logger.Warn().Str("key", key).Err(gErr).Msg("获取stream groups失败")
					groups = nil
				}
				if err := enc.WriteStreamKeyValueWithTTL(
					key,
					entries,
					groups,
					ttl,
				); err != nil {
					return fmt.Errorf("写入stream值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeJSON:
				value, err := readJSONInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取JSON值失败 key=%s: %w", key, err)
				}
				if err := enc.WriteJSONKeyValueWithTTL(key, value, ttl); err != nil {
					return fmt.Errorf("写入JSON值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeTimeSeries:
				points, err := readTimeSeriesInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取time series值失败 key=%s: %w", key, err)
				}
				info, err := store.ReadTimeSeriesInfoInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取time series元数据失败 key=%s: %w", key, err)
				}
				if err := enc.WriteTimeSeriesExtendedKeyValueWithTTL(key, points, info, ttl); err != nil {
					return fmt.Errorf("写入time series值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeHyperLogLog:
				data, err := readHLLInTxn(txn, key)
				if err != nil {
					return fmt.Errorf("获取HLL值失败 key=%s: %w", key, err)
				}
				if err := enc.WriteHLLKeyValueWithTTL(key, data, ttl); err != nil {
					return fmt.Errorf("写入HLL值到RDB失败 key=%s: %w", key, err)
				}

			case store.KeyTypeVectorSet:
				dim, quantType, entries, err := s.VectorSetRDBEntries(key)
				if err != nil {
					return fmt.Errorf("获取vectorset值失败 key=%s: %w", key, err)
				}
				if err := enc.WriteVectorSetKeyValueWithTTL(key, dim, quantType, entries, ttl); err != nil {
					return fmt.Errorf("写入vectorset值到RDB失败 key=%s: %w", key, err)
				}

			default:
				logger.Logger.Debug().Str("key", key).Str("type", keyType).Msg("跳过不支持的RDB键类型")
			}
		}

		// 在所有数据读取完成后、同一 View 事务内捕获偏移量。
		// 此时所有 RDB 中可见写入的 offset 已递增（写入 -> badger commit -> offset incr
		// 在同一 handler goroutine 中顺序执行，且在 View 开始前已完成）。
		if offsetFn != nil {
			snapshotOffset = offsetFn()
		}
		return nil
	})

	return snapshotOffset, err
}

// finishRDB validates err, writes the RDB footer and returns the bytes.
func (enc *RDBEncoder) finishRDB(snapshotOffset int64, err error) ([]byte, int64, error) {
	if err == nil {
		err = enc.err
	}
	if err != nil {
		return nil, 0, fmt.Errorf("生成RDB失败: %w", err)
	}
	enc.WriteFooter()
	if enc.err != nil {
		return nil, 0, fmt.Errorf("生成RDB失败: %w", enc.err)
	}
	return enc.Bytes(), snapshotOffset, nil
}

// readTTLFromValueTxn 从事务中读取值键的绝对过期时间（Unix 秒时间戳）。
// 返回 0 表示无过期或已过期。返回正值 = 应写入 RDB 的过期时间戳。
// rdbPrimaryValueKey 返回各类型的主值键（存活锚点）；nil 表示未知 keyType。
func rdbPrimaryValueKey(keyType, key string) []byte {
	switch keyType {
	case store.KeyTypeString:
		return []byte("STRING:" + key)
	case store.KeyTypeList:
		return store.ListCountKeyOf(key)
	case store.KeyTypeHash:
		return store.HashCountKeyOf(key)
	case store.KeyTypeSet:
		return store.SetCountKeyOf(key)
	case store.KeyTypeSortedSet:
		return []byte("zset:" + key + ":meta")
	case store.KeyTypeJSON:
		return []byte("JSON:" + key)
	case store.KeyTypeTimeSeries:
		return []byte("TS:" + key + ":meta")
	case store.KeyTypeHyperLogLog:
		return []byte(store.HyperLogLogPrefix + key)
	case store.KeyTypeStream:
		return []byte("stream:" + key + ":meta")
	}
	return nil
}

func readTTLFromValueTxn(txn *badger.Txn, key, keyType string) int64 {
	valueKey := rdbPrimaryValueKey(keyType, key)
	if valueKey == nil {
		return 0
	}
	valItem, err := txn.Get(valueKey)
	if err != nil {
		return 0
	}
	if expiresAt := valItem.ExpiresAt(); expiresAt > 0 {
		// ExpiresAt 是秒级 Unix 时间戳（统一格式，由 Expire/PExpire/WithTTL 写入）
		return int64(expiresAt)
	}
	return 0
}

// readStringInTxn 从事务中读取字符串值（解压缩后）
func readStringInTxn(txn *badger.Txn, key string) (string, error) {
	item, err := txn.Get([]byte("STRING:" + key))
	if err != nil {
		return "", err
	}
	raw, err := item.ValueCopy(nil)
	if err != nil {
		return "", err
	}
	decoded, err := store.DecompressData(raw)
	if err != nil {
		return "", err
	}
	return string(decoded), nil
}

// readListInTxn 从事务中读取列表的全部元素（长度定界键空间；节点值
// 原样存储也原样读取——LS-05：不再对未压缩值做 DecompressData 魔法数
// 猜测，元素以 SNAP/LZ4\x01/ZSTD 开头不再炸掉 SAVE/FULLRESYNC）。
func readListInTxn(txn *badger.Txn, key string) ([]string, error) {
	root := store.ListRootOf(key)
	lengthKey := append(append([]byte{}, root...), []byte("length")...)
	startKey := append(append([]byte{}, root...), []byte("start")...)

	lengthItem, err := txn.Get(lengthKey)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, nil
		}
		return nil, err
	}
	lengthBytes, err := lengthItem.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	length := int64(binary.BigEndian.Uint64(lengthBytes))
	if length <= 0 {
		return nil, nil
	}

	startItem, err := txn.Get(startKey)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, nil
		}
		return nil, err
	}
	startBytes, err := startItem.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	currentNodeID := string(startBytes)

	nodeKey := func(id string) []byte {
		return append(append([]byte{}, root...), []byte(id)...)
	}
	nextKeyOf := func(id string) []byte {
		return append(append([]byte{}, root...), []byte(id+":next")...)
	}

	result := make([]string, 0, length)
	visited := make(map[string]bool)
	for int64(len(result)) < length {
		if visited[currentNodeID] {
			break
		}
		visited[currentNodeID] = true

		valItem, err := txn.Get(nodeKey(currentNodeID))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				break
			}
			return nil, err
		}
		raw, err := valItem.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		result = append(result, string(raw))

		nextItem, err := txn.Get(nextKeyOf(currentNodeID))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				break
			}
			return nil, err
		}
		nextBytes, err := nextItem.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		currentNodeID = string(nextBytes)
	}
	return result, nil
}

// readHashInTxn 从事务中读取哈希的全部字段和值
func readHashInTxn(txn *badger.Txn, key string) (map[string][]byte, error) {
	// 长度定界字段前缀（HASH|<len>|<key>|f|）：计数键不在前缀内，
	// 字段可含任意字节；字段 TTL 过期的条目由迭代器自动过滤。
	prefix := store.HashFieldPrefixOf(key)
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()

	result := make(map[string][]byte)
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		k := it.Item().Key()
		field := string(k[len(prefix):])
		raw, err := it.Item().ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		decoded, err := store.DecompressData(raw)
		if err != nil {
			return nil, err
		}
		result[field] = decoded
	}
	return result, nil
}

// readSetInTxn 从事务中读取集合的全部成员（长度定界键空间 SET|<len>|<key>|m|）
func readSetInTxn(txn *badger.Txn, key string) ([]string, error) {
	prefix := store.SetMemberPrefixOf(key)
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()

	result := []string{}
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		member := string(it.Item().Key()[len(prefix):])
		result = append(result, member)
	}
	return result, nil
}

// readZSetInTxn 从事务中读取有序集合的全部成员
func readZSetInTxn(txn *badger.Txn, key string) ([]store.ZSetMember, error) {
	prefix := []byte("zset:" + key + ":data:")
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = true
	opts.PrefetchSize = 100
	it := txn.NewIterator(opts)
	defer it.Close()

	result := []store.ZSetMember{}
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		member := string(item.Key()[len(prefix):])
		scoreBytes, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		score := store.DecodeScore(scoreBytes)
		result = append(result, store.ZSetMember{Member: member, Score: score})
	}
	return result, nil
}

// readJSONInTxn 从事务中读取 JSON 值
func readJSONInTxn(txn *badger.Txn, key string) (string, error) {
	item, err := txn.Get([]byte("JSON:" + key))
	if err != nil {
		return "", err
	}
	raw, err := item.ValueCopy(nil)
	if err != nil {
		return "", err
	}
	decoded, err := store.DecompressData(raw)
	if err != nil {
		return "", err
	}
	return string(decoded), nil
}

// readTimeSeriesInTxn 从事务中读取 time series 的全部数据点
func readTimeSeriesInTxn(txn *badger.Txn, key string) ([]store.TimeSeriesDataPoint, error) {
	prefix := []byte("TS:" + key + ":data:")
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = true
	opts.PrefetchSize = 100
	it := txn.NewIterator(opts)
	defer it.Close()

	result := []store.TimeSeriesDataPoint{}
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		raw, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		if len(raw) < 16 {
			continue
		}
		timestamp := int64(binary.BigEndian.Uint64(raw[:8]))
		value := math.Float64frombits(binary.BigEndian.Uint64(raw[8:16]))
		result = append(result, store.TimeSeriesDataPoint{Timestamp: timestamp, Value: value})
	}
	return result, nil
}

// readHLLInTxn 从事务中读取 HyperLogLog 原始字节
func readHLLInTxn(txn *badger.Txn, key string) ([]byte, error) {
	hllKey := []byte(store.HyperLogLogPrefix + key)
	item, err := txn.Get(hllKey)
	if err != nil {
		return nil, err
	}
	return item.ValueCopy(nil)
}

// readStreamInTxn 从事务中读取 stream 的全部条目
func readStreamInTxn(txn *badger.Txn, key string) ([]store.StreamEntry, error) {
	prefix := []byte("stream:" + key + ":data:")
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = true
	opts.PrefetchSize = 100
	it := txn.NewIterator(opts)
	defer it.Close()

	entries := []store.StreamEntry{}
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		// ST-02a：数据键尾缀为 16 字节大端 (ts, seq)
		ts, seq, ok := store.StreamIDFromDataKeyOf(item.Key(), prefix)
		if !ok {
			continue // 旧格式残留：跳过
		}
		id := store.FormatStreamIDOf(ts, seq)
		raw, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}

		fields, order, values, derr := store.DecodeStreamFieldsOf(raw)
		if derr != nil {
			logger.Logger.Warn().Str("key", key).Str("id", id).Err(derr).Msg("解码stream条目失败，跳过")
			continue
		}

		entries = append(entries, store.StreamEntry{
			ID:          id,
			Fields:      fields,
			FieldOrder:  order,
			FieldValues: values,
		})
	}
	return entries, nil
}

// readStreamGroupsInTxn loads consumer groups (with consumers + PEL) for a stream key.
func readStreamGroupsInTxn(txn *badger.Txn, key string) ([]store.StreamGroup, error) {
	prefix := []byte("stream:" + key + ":groups:")
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = true
	it := txn.NewIterator(opts)
	defer it.Close()

	groups := []store.StreamGroup{}
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		raw, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		var g store.StreamGroup
		if err := json.Unmarshal(raw, &g); err != nil {
			logger.Logger.Warn().Str("key", key).Err(err).Msg("解码stream group失败，跳过")
			continue
		}
		if g.Name == "" {
			// fallback: group name from key suffix stream:key:groups:NAME
			if _, after, ok := bytes.CutLast(item.Key(), []byte(":")); ok {
				g.Name = string(after)
			}
		}
		groups = append(groups, g)
	}
	return groups, nil
}

// newRDBEncoderForStore creates an encoder pre-sized from the store's LSM size
// and writes the database selector.
func newRDBEncoderForStore(s *store.BotreonStore) *RDBEncoder {
	enc := NewRDBEncoder()
	// RDB 是未压缩编码，按 LSM 活跃数据量预分配初始容量（不取 vlog，
	// 避免被旧 value 垃圾高估），避免大快照时 bytes.Buffer 多次翻倍扩容拷贝。
	if db := s.GetDB(); db != nil {
		if lsm, _ := db.Size(); lsm > 0 && lsm <= math.MaxInt {
			enc.buf.Grow(int(lsm))
		}
	}
	// 选择数据库0
	enc.WriteDatabaseSelector(0)
	return enc
}
