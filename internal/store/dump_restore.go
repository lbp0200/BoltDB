package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc64"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/lbp0200/BoltDB/internal/helper"
)

// writeRDBLength 写入 RDB 长度编码
func writeRDBLength(buf *bytes.Buffer, length uint64) {
	switch {
	case length < 0x40:
		buf.WriteByte(byte(length))
	case length < 0x4000:
		buf.WriteByte(byte(((length >> 8) & 0x3F) | 0x40))
		buf.WriteByte(byte(length & 0xFF))
	default:
		buf.WriteByte(0x80)
		// #nosec G115 - length is bounded by practical RDB size limits
		_ = binary.Write(buf, binary.LittleEndian, uint32(length))
	}
}

// writeRDBString 写入 RDB 字符串（先长度后内容）
func writeRDBString(buf *bytes.Buffer, s string) {
	writeRDBLength(buf, uint64(len(s)))
	buf.WriteString(s)
}

// writeRDBBytes 写入 RDB 字节数组
func writeRDBBytes(buf *bytes.Buffer, b []byte) {
	writeRDBLength(buf, uint64(len(b)))
	buf.Write(b)
}

// Dump 实现 Redis DUMP 命令，使用标准 RDB 格式序列化键值
func (s *BotreonStore) Dump(key string) ([]byte, error) {
	serializedData := []byte{}
	err := s.db.View(func(txn *badger.Txn) error {
		// 获取键类型
		typeKey := TypeOfKeyGet(key)
		item, err := txn.Get(typeKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return errors.New("ERR no such key")
		}
		if err != nil {
			return err
		}
		valCopy, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		keyType := string(valCopy)

		// 获取 TTL（毫秒）— 从值键的 ExpiresAt 读取（需处理双格式）
		var ttl int64 = 0
		valueKey, err := s.getKeyValueKey(key, keyType)
		if err == nil {
			valItem, valErr := txn.Get(valueKey)
			if errors.Is(valErr, badger.ErrKeyNotFound) {
				// HA-04：TYPE_ 存在但主值键（存活锚点）已过期/缺失——键不存在
				return errors.New("ERR no such key")
			}
			if valErr != nil {
				return valErr
			}
			{
				if expiresAt := valItem.ExpiresAt(); expiresAt > 0 {
					nowUnix := uint64(time.Now().Unix())
					// 秒格式
					remaining := (int64(expiresAt) - int64(nowUnix)) * 1_000_000_000
					if remaining > 0 {
						ttl = remaining / 1_000_000 // 纳秒转毫秒
					}
				}
			}
		}

		// 使用 buf 直接构建 RDB 格式
		buf := &bytes.Buffer{}

		// 写入 RDB header
		buf.WriteString("REDIS0009")

		// 写入 TTL（毫秒精度）
		if ttl > 0 {
			buf.WriteByte(0xFC) // 毫秒精度过期时间
			expireMS := time.Now().UnixMilli() + ttl
			// #nosec G115 - expireMS is within int64 range for practical purposes
			_ = binary.Write(buf, binary.LittleEndian, uint64(expireMS))
		}

		if err := s.dumpKeyValue(
			txn,
			key,
			keyType,
			buf,
		); err != nil {
			return err
		}

		// 写入 footer + CRC64 校验和
		buf.WriteByte(0xFF)
		hash := crc64.New(crc64.MakeTable(crc64.ECMA))
		hash.Write(buf.Bytes())
		buf.Write(hash.Sum(nil))

		serializedData = buf.Bytes()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return serializedData, nil
}

// readRDBLength 读取 RDB 长度编码
func readRDBLength(buf *bytes.Buffer) (uint64, error) {
	if buf.Len() == 0 {
		return 0, errors.New("unexpected end of buffer")
	}
	b := buf.Next(1)[0]
	// RDB 长度编码（与 writeRDBLength 对称）：高两位 00=6bit / 01=14bit / 10=32bit。
	// 旧实现首分支只查 b&0x80==0，把 01 前缀（14bit，0x40-0x7F）误判进 6bit
	// 分支——RESTORE 解码 64..16383 字节长度全部读错（值截断为空）。
	switch b & 0xC0 {
	case 0x00:
		return uint64(b & 0x3F), nil
	case 0x40:
		if buf.Len() < 1 {
			return 0, errors.New("unexpected end of buffer")
		}
		b2 := buf.Next(1)[0]
		return uint64((uint64(b&0x3F) << 8) | uint64(b2)), nil
	case 0x80:
		if buf.Len() < 4 {
			return 0, errors.New("unexpected end of buffer")
		}
		var length uint32
		if err := binary.Read(buf, binary.LittleEndian, &length); err != nil {
			return 0, err
		}
		return uint64(length), nil
	default:
		return 0, fmt.Errorf("ERR unsupported RDB length encoding: 0x%02x", b)
	}
}

// readRDBString 读取 RDB 字符串
func readRDBString(buf *bytes.Buffer) (string, error) {
	length, err := readRDBLength(buf)
	if err != nil {
		return "", err
	}
	if buf.Len() < int(length) {
		return "", errors.New("unexpected end of buffer")
	}
	return string(buf.Next(int(length))), nil
}

// readRDBBytes 读取 RDB 字节数组
func readRDBBytes(buf *bytes.Buffer) ([]byte, error) {
	length, err := readRDBLength(buf)
	if err != nil {
		return nil, err
	}
	if buf.Len() < int(length) {
		return nil, errors.New("unexpected end of buffer")
	}
	return buf.Next(int(length)), nil
}

// errDumpPayload 与 Redis RESTORE 对损坏/不兼容 payload 的报错一致。
var errDumpPayload = errors.New("ERR DUMP payload version or checksum are wrong")

// RestoreOptions 控制 RESTORE 的 payload 校验行为。
type RestoreOptions struct {
	// DeepValidation 开启深度完整性校验：在分配/迭代前校验集合声明长度
	// 不超过剩余可读字节数，防恶意 payload 触发巨额内存分配。
	DeepValidation bool
}

// 默认 sanitize-dump-payload 模式（BoltDB 默认开启深度校验作为健壮性基线）。
const sanitizeDumpPayloadDefault = "yes"

// SetSanitizeDumpPayloadMode 设置 sanitize-dump-payload 模式（no/yes/clients）。
// 用于无 server 上下文的内部重放路径（复制 apply）。
func (s *BotreonStore) SetSanitizeDumpPayloadMode(mode string) {
	s.sanitizeDumpPayloadMode.Store(mode)
}

// GetDumpPayloadSanitizations 返回深度 payload 校验成功次数（INFO 统计）。
func (s *BotreonStore) GetDumpPayloadSanitizations() int64 {
	return s.dumpPayloadSanitizations.Load()
}

func (s *BotreonStore) sanitizeDumpPayloadModeValue() string {
	if v := s.sanitizeDumpPayloadMode.Load(); v != nil {
		if mode, ok := v.(string); ok {
			return mode
		}
	}
	return sanitizeDumpPayloadDefault
}

// replicationRestoreDeepValidation 对齐 Redis sanitize-dump-payload 语义：
// yes 总是校验；clients 模式下来自 master 的命令（复制重放）跳过；no 不校验。
func (s *BotreonStore) replicationRestoreDeepValidation() bool {
	return s.sanitizeDumpPayloadModeValue() == "yes"
}

// rdbExceedsRemaining 深度校验：声明元素数不得超过剩余可读字节数（每元素至少 1 字节）。
func rdbExceedsRemaining(deep bool, count uint64, buf *bytes.Buffer) bool {
	return deep && count > uint64(buf.Len())
}

// rdbPreallocHint 把不可信的长度钳制为安全预分配容量：即使非深度模式也不做
// 巨额预分配（防恶意 payload 以巨大 length 触发 OOM）。
func rdbPreallocHint(count uint64, buf *bytes.Buffer) int {
	const maxPrealloc = 4096
	if count > uint64(buf.Len()) {
		count = uint64(buf.Len())
	}
	if count > maxPrealloc {
		count = maxPrealloc
	}
	return int(count)
}

// readRDBExpireTime 读取 RDB 过期时间
func readRDBExpireTime(buf *bytes.Buffer) (int64, bool) {
	if buf.Len() == 0 {
		return 0, false
	}
	expireType := buf.Next(1)[0]
	switch expireType {
	case 0xFC: // 毫秒
		if buf.Len() < 8 {
			return 0, false
		}
		var expireMS uint64
		if err := binary.Read(buf, binary.LittleEndian, &expireMS); err != nil {
			return 0, false
		}
		return int64(expireMS), true
	case 0xFD: // 秒
		if buf.Len() < 4 {
			return 0, false
		}
		var expireSec uint32
		if err := binary.Read(buf, binary.LittleEndian, &expireSec); err != nil {
			return 0, false
		}
		return int64(expireSec) * 1000, true
	default:
		// 不是过期时间标记，回退
		return 0, false
	}
}

// Restore 实现 Redis RESTORE 命令，使用 RDB 格式反序列化键值。
// 默认开启深度完整性校验（见 RestoreWithOptions）。
func (s *BotreonStore) Restore(key string, serializedData []byte, ttl time.Duration, replace bool) error {
	return s.RestoreWithOptions(
		key,
		serializedData,
		ttl,
		replace,
		RestoreOptions{DeepValidation: true},
	)
}

// RestoreWithOptions 是带校验选项的 RESTORE 实现。
func (s *BotreonStore) RestoreWithOptions(
	key string,
	serializedData []byte,
	ttl time.Duration,
	replace bool,
	opts RestoreOptions,
) error {
	// 检查键是否已存在
	exists, err := s.Exists(key)
	if err != nil {
		return err
	}
	if exists && !replace {
		return errors.New("BUSYKEY Target key name already exists.")
	}

	// 删除已存在的键
	if exists {
		if _, err := s.Del(key); err != nil {
			return err
		}
	}

	// 使用 RDB 解码器解析数据
	buf := bytes.NewBuffer(serializedData)

	// 检查 RDB magic
	magic := make([]byte, 5)
	if _, err := buf.Read(magic); err != nil {
		return errDumpPayload
	}
	if string(magic) != "REDIS" {
		// 可能是旧格式，尝试向后兼容
		return s.restoreLegacy(
			key,
			serializedData,
			ttl,
			replace,
		)
	}

	// CRC64 校验：footer = 0xFF + crc64(body)，损坏 → Redis payload 错误文案。
	if len(serializedData) < 14 {
		return errDumpPayload
	}
	body := serializedData[:len(serializedData)-9]
	if serializedData[len(serializedData)-9] != 0xFF {
		return errDumpPayload
	}
	// CRC 覆盖范围含 0xFF footer（与 Dump 写入侧及 Redis 一致）。
	hash := crc64.New(crc64.MakeTable(crc64.ECMA))
	hash.Write(serializedData[:len(serializedData)-8])
	if !bytes.Equal(hash.Sum(nil), serializedData[len(serializedData)-8:]) {
		return errDumpPayload
	}
	buf = bytes.NewBuffer(body)
	// 新 buffer 从头开始：跳过已校验的 magic（5 字节）再读版本。
	buf.Next(5)

	// 读取版本
	version := make([]byte, 4)
	if _, err := buf.Read(version); err != nil {
		return errDumpPayload
	}

	// 读取可选的过期时间
	var expireAt int64 = 0
	if buf.Len() > 0 {
		nextByte := buf.Bytes()[0]
		if nextByte == 0xFC || nextByte == 0xFD {
			if expireMS, ok := readRDBExpireTime(buf); ok {
				expireAt = expireMS
			}
		}
	}

	// 确定最终 TTL：RESTORE 的 ttl 参数是唯一过期来源（ST-13：ttl=0 → 无过期，
	// 忽略 payload 内嵌过期时间——Redis 语义）。
	var finalTTL time.Duration
	if ttl > 0 {
		finalTTL = ttl
	}
	_ = expireAt

	// 读取类型
	if buf.Len() == 0 {
		return errDumpPayload
	}
	typeByte, _ := buf.ReadByte()

	if err := s.restoreValueByType(
		typeByte,
		key,
		finalTTL,
		buf,
		opts.DeepValidation,
	); err != nil {
		return err
	}
	// Redis 对尾随垃圾字节（合法 CRC 但 payload 多余数据）在基本校验即拒绝。
	if buf.Len() != 0 {
		return errDumpPayload
	}
	if opts.DeepValidation {
		s.dumpPayloadSanitizations.Add(1)
	}
	return nil
}

// restoreLegacy 处理旧版序列化格式（向后兼容）
func (s *BotreonStore) restoreLegacy(key string, serializedData []byte, ttl time.Duration, replace bool) error {
	dataStr := string(serializedData)
	before, after, ok := strings.Cut(dataStr, ":")
	if !ok {
		return errDumpPayload
	}

	keyType := before
	data := after

	switch keyType {
	case "string":
		if ttl > 0 {
			return s.SetWithTTL(key, data, ttl)
		}
		return s.Set(key, data)
	case "list":
		if data != "" {
			elems := strings.Split(data, ",")
			_, err := s.LPush(key, elems...)
			return err
		}
		return nil
	case "hash":
		if data != "" {
			fields := strings.SplitSeq(data, ",")
			for field := range fields {
				before, after, ok := strings.Cut(field, "=")
				if !ok {
					continue
				}
				fieldName := before
				fieldValue := after
				if err := s.HSet(key, fieldName, fieldValue); err != nil {
					return err
				}
			}
		}
		return nil
	case "set":
		if data != "" {
			members := strings.SplitSeq(data, ",")
			for member := range members {
				if _, err := s.SAdd(key, member); err != nil {
					return err
				}
			}
		}
		return nil
	default:
		return fmt.Errorf("ERR unsupported key type: %s", keyType)
	}
}

// restoreSetKey 在单事务内写入 RESTORE 恢复的 set 键（SET-22：RESTORE 原子，
// 避免逐成员 SAdd 造成部分可见）。空成员集合不创建键（Redis 不存在空集合）。
func (s *BotreonStore) restoreSetKey(key string, members []string) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdateLazy(func(txn *badger.Txn) error {
		if err := deleteSetKeyInTxn(txn, key); err != nil {
			return err
		}
		if len(members) == 0 {
			return nil
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeSet)); err != nil {
			return err
		}
		for _, member := range members {
			if err := txn.Set(s.setMemberKey(key, member), []byte{}); err != nil {
				return err
			}
		}
		return txn.Set(setCountKeyBytes(key), helper.Uint64ToBytes(uint64(len(members))))
	}, 30, func() []byte {
		if len(members) == 0 {
			return noopLogValue()
		}
		return encodePropagateStringArgs([]byte("SADD"), append([]string{key}, members...))
	})
}

// getListData 获取列表的所有元素（单趟正向遍历，LS-13：原 LLen+逐下标
// LIndex 是 O(n²)——5k 元素 DUMP 需 ~1250 万次 txn.Get）。
func (s *BotreonStore) getListData(key string) ([]string, error) {
	elements := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeList)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		length, start, _, metaErr := s.listGetMetaTxn(txn, key)
		if metaErr != nil || length == 0 {
			return metaErr
		}
		currentNodeID := start
		visited := make(map[string]bool)
		for uint64(len(elements)) < length {
			if visited[currentNodeID] {
				break
			}
			visited[currentNodeID] = true
			item, err := txn.Get([]byte(s.listKey(key, currentNodeID)))
			if err != nil {
				break
			}
			valueBytes, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			elements = append(elements, string(valueBytes))
			nextItem, err := txn.Get([]byte(s.listKey(key, currentNodeID, "next")))
			if err != nil {
				break
			}
			nextVal, err := nextItem.ValueCopy(nil)
			if err != nil {
				return err
			}
			currentNodeID = string(nextVal)
		}
		return nil
	})
	return elements, err
}

func (s *BotreonStore) dumpKeyValue(txn *badger.Txn, key, keyType string, buf *bytes.Buffer) error {
	switch keyType {
	case KeyTypeString, KeyTypeList, KeyTypeHash, KeyTypeSet, KeyTypeSortedSet:
		return s.dumpSimpleKeyValue(
			txn,
			key,
			keyType,
			buf,
		)
	case KeyTypeStream, KeyTypeJSON, KeyTypeTimeSeries:
		return s.dumpComplexKeyValue(
			txn,
			key,
			keyType,
			buf,
		)
	case KeyTypeVectorSet:
		return s.dumpVectorSetValue(
			key,
			buf,
		)
	default:
		return fmt.Errorf("ERR unsupported key type: %s", keyType)
	}
}
func (s *BotreonStore) dumpSimpleKeyValue(txn *badger.Txn, key, keyType string, buf *bytes.Buffer) error {
	switch keyType {
	case KeyTypeString:
		// 获取字符串值（ST-18：DUMP 载荷写逻辑明文——先解压/去逃逸，
		// RESTORE 再按普通 Set 重新编码/压缩）。
		strKey := s.stringKey(key)
		valItem, err := txn.Get([]byte(strKey))
		if err != nil {
			return err
		}
		val, err := s.getValueWithDecompression(valItem)
		if err != nil {
			return err
		}
		buf.WriteByte(0) // STRING type
		writeRDBString(buf, key)
		writeRDBBytes(buf, val)

	case KeyTypeList:
		// 获取列表所有元素
		listData, err := s.getListData(key)
		if err != nil {
			return err
		}
		buf.WriteByte(1) // LIST type
		writeRDBString(buf, key)
		writeRDBLength(buf, uint64(len(listData)))
		for _, elem := range listData {
			writeRDBString(buf, elem)
		}

	case KeyTypeHash:
		// 获取哈希所有字段（长度定界前缀——字段可含任意字节）
		fields, err := s.getAllHashFields(txn, key)
		if err != nil {
			return err
		}
		buf.WriteByte(3) // HASH type
		writeRDBString(buf, key)
		writeRDBLength(buf, uint64(len(fields)))
		for _, field := range fields {
			writeRDBString(buf, field)
			// 值解压（HA-18）：DUMP 载荷必须是明文（与 Redis 互操作）
			val, err := s.ReadValueInTxn(txn, s.hashKey(key, field))
			if err != nil {
				return err
			}
			writeRDBBytes(buf, val)
		}

	case KeyTypeSet:
		// 获取集合所有成员（同一事务内读取，避免嵌套 View 与判活/类型分叉）
		members, err := s.getAllMembers(txn, key)
		if err != nil {
			return err
		}
		buf.WriteByte(2) // SET type
		writeRDBString(buf, key)
		writeRDBLength(buf, uint64(len(members)))
		for _, member := range members {
			writeRDBString(buf, member)
		}

	case KeyTypeSortedSet:
		// 获取有序集合所有成员
		members, err := s.ZRange(key, 0, -1)
		if err != nil {
			return err
		}
		buf.WriteByte(4) // ZSET type
		writeRDBString(buf, key)
		writeRDBLength(buf, uint64(len(members)))
		for _, m := range members {
			writeRDBString(buf, m.Member)
			scoreBytes := []byte(FormatScoreStorage(m.Score))
			writeRDBBytes(buf, scoreBytes)
		}

	}
	return nil
}

// dumpVectorSetValue 序列化 Vector Set（RDB 类型 17）：
// key → dim → quantType → 元素数 → 每元素(name, elementJSON, attr)。
func (s *BotreonStore) dumpVectorSetValue(key string, buf *bytes.Buffer) error {
	meta, entries, err := s.vectorSetDump(key)
	if err != nil {
		return err
	}
	buf.WriteByte(17) // VECTORSET
	writeRDBString(buf, key)
	writeRDBLength(buf, uint64(meta.Dim))
	writeRDBString(buf, meta.QuantType)
	writeRDBLength(buf, uint64(len(entries)))
	for _, e := range entries {
		eb, err := json.Marshal(e.Elem)
		if err != nil {
			return err
		}
		writeRDBString(buf, e.Element)
		writeRDBString(buf, string(eb))
		writeRDBString(buf, e.Attr)
	}
	return nil
}

// restoreVectorSetValue 反序列化 Vector Set（RDB 类型 17）。
func (s *BotreonStore) restoreVectorSetValue(key string, finalTTL time.Duration, buf *bytes.Buffer, deep bool) error {
	if _, err := readRDBString(buf); err != nil { // key
		return errDumpPayload
	}
	dim, err := readRDBLength(buf)
	if err != nil {
		return errDumpPayload
	}
	quantType, err := readRDBString(buf)
	if err != nil {
		return errDumpPayload
	}
	count, err := readRDBLength(buf)
	if err != nil {
		return errDumpPayload
	}
	if rdbExceedsRemaining(deep, count, buf) {
		return errDumpPayload
	}
	for range count {
		name, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		ebJSON, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		attr, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		var el vectorSetElement
		if err := json.Unmarshal([]byte(ebJSON), &el); err != nil {
			return errDumpPayload
		}
		if len(el.dequantize()) != int(dim) {
			return errDumpPayload
		}
		if err := s.vAddElementDirect(key, name, &el, attr); err != nil {
			return err
		}
	}
	_ = quantType
	if finalTTL > 0 {
		if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
			return err
		}
	}
	return nil
}

func (s *BotreonStore) dumpComplexKeyValue(txn *badger.Txn, key, keyType string, buf *bytes.Buffer) error {
	switch keyType {
	case KeyTypeStream:
		entries, err := s.XRange(
			key,
			"-",
			"+",
			-1,
		)
		if err != nil {
			return err
		}
		// 复用 RDB stream 带 groups 的编码（type 15），groups 为空时也能被 loader 兼容
		buf.WriteByte(15) // STREAM with groups
		writeRDBString(buf, key)
		writeRDBLength(buf, uint64(len(entries)))
		if len(entries) > 0 {
			writeRDBString(buf, entries[0].ID)
			writeRDBString(buf, entries[len(entries)-1].ID)
		} else {
			writeRDBString(buf, "0-0")
			writeRDBString(buf, "0-0")
		}
		writeRDBLength(buf, uint64(len(entries)))
		for _, e := range entries {
			pairs := e.OrderedFields()
			writeRDBString(buf, e.ID)
			writeRDBLength(buf, uint64(len(pairs)))
			for _, fv := range pairs {
				writeRDBString(buf, fv[0])
				writeRDBString(buf, fv[1])
			}
		}
		writeRDBLength(buf, 0) // groups = 0（DUMP 单键不携带 consumer groups，避免跨节点重建歧义）

	case KeyTypeJSON:
		item, err := txn.Get([]byte(s.jsonKey(key)))
		if err != nil {
			return err
		}
		raw, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		dec, err := DecompressData(raw)
		if err != nil {
			return err
		}
		buf.WriteByte(7) // JSON
		writeRDBString(buf, key)
		writeRDBString(buf, string(dec))

	case KeyTypeTimeSeries:
		points, err := s.TSRange(key, "-", "+", -1)
		if err != nil {
			return err
		}
		info, err := tsInfoInTxn(txn, key)
		if err != nil {
			return err
		}
		metadata, err := json.Marshal(info)
		if err != nil {
			return err
		}
		buf.WriteByte(16) // TIMESERIES with metadata
		writeRDBString(buf, key)
		writeRDBString(buf, string(metadata))
		writeRDBLength(buf, uint64(len(points)))
		for _, p := range points {
			_ = binary.Write(buf, binary.LittleEndian, p.Timestamp)
			_ = binary.Write(buf, binary.LittleEndian, p.Value)
		}

	default:
		return fmt.Errorf("ERR unsupported key type: %s", keyType)
	}
	return nil
}

func (s *BotreonStore) restoreValueByType(
	typeByte byte,
	key string,
	finalTTL time.Duration,
	buf *bytes.Buffer,
	deep bool,
) error {
	switch typeByte {
	case 0, 1, 2, 3, 4:
		return s.restorePrimitiveValue(
			typeByte,
			key,
			finalTTL,
			buf,
			deep,
		)
	case 15, 5:
		return s.restoreStreamValue(
			typeByte,
			key,
			finalTTL,
			buf,
			deep,
		)
	case 17:
		return s.restoreVectorSetValue(
			key,
			finalTTL,
			buf,
			deep,
		)
	case 6, 7, 9, 8, 16:
		return s.restoreOtherValue(
			typeByte,
			key,
			finalTTL,
			buf,
			deep,
		)
	default:
		return fmt.Errorf("ERR unsupported RDB type: %d", typeByte)
	}
}
func (s *BotreonStore) restorePrimitiveValue(
	typeByte byte,
	key string,
	finalTTL time.Duration,
	buf *bytes.Buffer,
	deep bool,
) error {
	switch typeByte {
	case 0: // STRING
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		value, err := readRDBBytes(buf)
		if err != nil {
			return errDumpPayload
		}
		if finalTTL > 0 {
			return s.SetWithTTL(key, string(value), finalTTL)
		}
		return s.Set(key, string(value))

	case 1: // LIST
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		length, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, length, buf) {
			return errDumpPayload
		}
		for range length {
			val, err := readRDBString(buf)
			if err != nil {
				return errDumpPayload
			}
			if _, err := s.RPush(key, val); err != nil {
				return err
			}
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	case 2: // SET
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		length, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, length, buf) {
			return errDumpPayload
		}
		members := make([]string, 0, rdbPreallocHint(length, buf))
		for range length {
			member, err := readRDBString(buf)
			if err != nil {
				return errDumpPayload
			}
			members = append(members, member)
		}
		if err := s.restoreSetKey(key, members); err != nil {
			return err
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	case 3: // HASH
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		length, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, length, buf) {
			return errDumpPayload
		}
		for range length {
			field, err := readRDBString(buf)
			if err != nil {
				return errDumpPayload
			}
			value, err := readRDBBytes(buf)
			if err != nil {
				return errDumpPayload
			}
			if err := s.HSet(key, field, string(value)); err != nil {
				return err
			}
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	case 4: // ZSET
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		length, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, length, buf) {
			return errDumpPayload
		}
		members := make([]ZSetMember, 0, rdbPreallocHint(length, buf))
		for range length {
			member, err := readRDBString(buf)
			if err != nil {
				return errDumpPayload
			}
			scoreBytes, err := readRDBBytes(buf)
			if err != nil {
				return errDumpPayload
			}
			score, err := strconv.ParseFloat(string(scoreBytes), 64)
			if err != nil {
				return fmt.Errorf("ERR invalid RDB score %q: %v", scoreBytes, err)
			}
			members = append(members, ZSetMember{Member: member, Score: score})
		}
		if len(members) > 0 {
			if err := s.ZAdd(key, members); err != nil {
				return err
			}
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	}
	return nil
}
func (s *BotreonStore) restoreStreamValue(
	typeByte byte,
	key string,
	finalTTL time.Duration,
	buf *bytes.Buffer,
	deep bool,
) error {
	switch typeByte {
	case 15, 5: // STREAM
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		length, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, length, buf) {
			return errDumpPayload
		}
		var firstID, lastID string
		if length > 0 {
			firstID, err = readRDBString(buf)
			if err != nil {
				return errDumpPayload
			}
			lastID, err = readRDBString(buf)
			if err != nil {
				return errDumpPayload
			}
			_ = firstID
			_ = lastID
		} else {
			// 兼容空 stream：仍有占位 first/last
			if _, err := readRDBString(buf); err != nil {
				return errDumpPayload
			}
			if _, err := readRDBString(buf); err != nil {
				return errDumpPayload
			}
		}
		numEntries, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, numEntries, buf) {
			return errDumpPayload
		}
		for range numEntries {
			entryID, err := readRDBString(buf)
			if err != nil {
				return errDumpPayload
			}
			numFields, err := readRDBLength(buf)
			if err != nil {
				return errDumpPayload
			}
			if rdbExceedsRemaining(deep, numFields, buf) {
				return errDumpPayload
			}
			fields := make(map[string]string, rdbPreallocHint(numFields, buf))
			for range numFields {
				fk, err := readRDBString(buf)
				if err != nil {
					return errDumpPayload
				}
				fv, err := readRDBString(buf)
				if err != nil {
					return errDumpPayload
				}
				fields[fk] = fv
			}
			if _, _, err := s.XAdd(
				key,
				StreamXAddOptions{},
				entryID,
				fields,
			); err != nil {
				return err
			}
		}
		// type 15 带 groups——DUMP 单键当前不携带 groups（写时为 0），这里若有则同步恢复
		if typeByte == 15 {
			numGroups, err := readRDBLength(buf)
			if err != nil {
				return errDumpPayload
			}
			if rdbExceedsRemaining(deep, numGroups, buf) {
				return errDumpPayload
			}
			for range numGroups {
				gName, err := readRDBString(buf)
				if err != nil {
					return errDumpPayload
				}
				lastDelID, err := readRDBString(buf)
				if err != nil {
					return errDumpPayload
				}
				group := &StreamGroup{
					Name:            gName,
					LastDeliveredID: lastDelID,
					Consumers:       make(map[string]*StreamConsumer),
					Pending:         make(map[string]*StreamPendingEntry),
				}
				nCons, err := readRDBLength(buf)
				if err != nil {
					return errDumpPayload
				}
				if rdbExceedsRemaining(deep, nCons, buf) {
					return errDumpPayload
				}
				for range nCons {
					cName, err := readRDBString(buf)
					if err != nil {
						return errDumpPayload
					}
					var lastSeen int64
					if err := binary.Read(buf, binary.LittleEndian, &lastSeen); err != nil {
						return errDumpPayload
					}
					group.Consumers[cName] = &StreamConsumer{Name: cName, LastSeen: lastSeen}
				}
				nPend, err := readRDBLength(buf)
				if err != nil {
					return errDumpPayload
				}
				if rdbExceedsRemaining(deep, nPend, buf) {
					return errDumpPayload
				}
				for range nPend {
					pID, err := readRDBString(buf)
					if err != nil {
						return errDumpPayload
					}
					pCons, err := readRDBString(buf)
					if err != nil {
						return errDumpPayload
					}
					var dCount, lastDel int64
					if err := binary.Read(buf, binary.LittleEndian, &dCount); err != nil {
						return errDumpPayload
					}
					if err := binary.Read(buf, binary.LittleEndian, &lastDel); err != nil {
						return errDumpPayload
					}
					group.Pending[pID] = &StreamPendingEntry{ID: pID, Consumer: pCons, DeliveryCount: dCount, LastDelivery: lastDel}
				}
				if err := s.XGroupRestore(key, group); err != nil {
					return err
				}
			}
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	}
	return nil
}
func (s *BotreonStore) restoreOtherValue(
	typeByte byte,
	key string,
	finalTTL time.Duration,
	buf *bytes.Buffer,
	deep bool,
) error {
	switch typeByte {
	case 6: // GEO
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		length, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, length, buf) {
			return errDumpPayload
		}
		geoMembers := []GeoMember{}
		for range length {
			member, err := readRDBString(buf)
			if err != nil {
				return errDumpPayload
			}
			var lat, lon float64
			if err := binary.Read(buf, binary.LittleEndian, &lat); err != nil {
				return errDumpPayload
			}
			if err := binary.Read(buf, binary.LittleEndian, &lon); err != nil {
				return errDumpPayload
			}
			geoMembers = append(geoMembers, GeoMember{Member: member, Lat: lat, Lon: lon})
		}
		if len(geoMembers) > 0 {
			if _, err := s.GeoAdd(key, geoMembers); err != nil {
				return err
			}
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	case 7: // JSON
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		val, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		if _, _, err := s.JSONSet(JSONSetOptions{
			Key:   key,
			Path:  "$",
			Value: val,
			NX:    false,
			XX:    false,
		}); err != nil {
			return err
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	case 9: // HLL
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		data, err := readRDBBytes(buf)
		if err != nil {
			return errDumpPayload
		}
		if err := s.RestoreHLL(key, data); err != nil {
			return err
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	case 16: // TIMESERIES with metadata
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		raw, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		var info TimeSeriesInfo
		if err := json.Unmarshal([]byte(raw), &info); err != nil {
			return errDumpPayload
		}
		length, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, length, buf) {
			return errDumpPayload
		}
		points := make([]TimeSeriesDataPoint, 0, rdbPreallocHint(length, buf))
		for range length {
			var ts int64
			var value float64
			if err := binary.Read(buf, binary.LittleEndian, &ts); err != nil {
				return errDumpPayload
			}
			if err := binary.Read(buf, binary.LittleEndian, &value); err != nil {
				return errDumpPayload
			}
			points = append(points, TimeSeriesDataPoint{Timestamp: ts, Value: value})
		}
		if err := s.RestoreTimeSeries(key, points, &info); err != nil {
			return err
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	case 8: // TIMESERIES
		_, err := readRDBString(buf)
		if err != nil {
			return errDumpPayload
		}
		length, err := readRDBLength(buf)
		if err != nil {
			return errDumpPayload
		}
		if rdbExceedsRemaining(deep, length, buf) {
			return errDumpPayload
		}
		for range length {
			var ts int64
			var v float64
			if err := binary.Read(buf, binary.LittleEndian, &ts); err != nil {
				return errDumpPayload
			}
			if err := binary.Read(buf, binary.LittleEndian, &v); err != nil {
				return errDumpPayload
			}
			if _, err := s.TSAdd(
				key,
				ts,
				v,
				TSAddOptions{},
			); err != nil {
				return err
			}
		}
		if finalTTL > 0 {
			if _, err := s.PExpire(key, int64(finalTTL.Milliseconds())); err != nil {
				return err
			}
		}
		return nil

	default:
		return fmt.Errorf("ERR unsupported RDB type: %d", typeByte)
	}
}
