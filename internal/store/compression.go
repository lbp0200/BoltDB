package store

import (
	"bytes"
	"fmt"

	"github.com/dgraph-io/badger/v4"
	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/lbp0200/BoltDB/internal/logger"
	lz4 "github.com/pierrec/lz4/v4"
)

// CompressionType 压缩算法类型
type CompressionType string

const (
	CompressionNone   CompressionType = "none"   // 不压缩
	CompressionLZ4    CompressionType = "lz4"    // LZ4压缩
	CompressionZSTD   CompressionType = "zstd"   // ZSTD压缩
	CompressionSnappy CompressionType = "snappy" // Snappy压缩（默认）
)

// compressionMagic 压缩数据的前缀魔数，用于识别压缩算法
var (
	compressionMagicLZ4    = []byte{0x4C, 0x5A, 0x34, 0x01} // "LZ4\01"
	compressionMagicZSTD   = []byte{0x5A, 0x53, 0x54, 0x44} // "ZSTD"
	compressionMagicSnappy = []byte{0x53, 0x4E, 0x41, 0x50} // "SNAP"
)

// compressData 压缩数据
func compressData(data []byte, compressionType CompressionType) ([]byte, error) {
	if compressionType == CompressionNone || len(data) == 0 {
		return data, nil
	}

	switch compressionType {
	case CompressionLZ4:
		return compressLZ4(data)
	case CompressionZSTD:
		return compressZSTD(data)
	case CompressionSnappy:
		return compressSnappy(data)
	default:
		return nil, fmt.Errorf("unsupported compression type: %s", compressionType)
	}
}

// hasCompressionMagicPrefix reports whether data starts with one of the three
// compression magic headers. All magics are 4 bytes long.
func hasCompressionMagicPrefix(data []byte) bool {
	if len(data) < 4 {
		return false
	}
	head := data[:4]
	return bytes.Equal(head, compressionMagicLZ4) ||
		bytes.Equal(head, compressionMagicZSTD) ||
		bytes.Equal(head, compressionMagicSnappy)
}

// compressionEscapeByte 是 raw 值逃逸前缀字节。未压缩的原始值若恰好以压缩
// 魔数开头，落盘前加一个 0x00 前缀（解码时先剥离），从而与真正的压缩载荷
// 明确区分——避免 ST-01 的魔数碰撞（SET 成功但 GET/SAVE 解压报错）。
const compressionEscapeByte byte = 0x00

// escapeStoredRaw 给可能被误认为压缩载荷的原始值加逃逸前缀。
func escapeStoredRaw(data []byte) []byte {
	if !hasCompressionMagicPrefix(data) {
		return data
	}
	out := make([]byte, len(data)+1)
	out[0] = compressionEscapeByte
	copy(out[1:], data)
	return out
}

// isEscapedRaw reports whether data is an escaped raw value (0x00 + magic...).
func isEscapedRaw(data []byte) bool {
	return len(data) >= 1+4 && data[0] == compressionEscapeByte && hasCompressionMagicPrefix(data[1:])
}

// decompressData 解压缩数据
func decompressData(data []byte) ([]byte, error) {
	if len(data) == 0 {
		// 返回非空的空切片，避免 nil 问题
		return []byte{}, nil
	}
	// 逃逸原始值：0x00 + 魔数开头的原文 → 剥掉逃逸字节（ST-01）。
	if isEscapedRaw(data) {
		return data[1:], nil
	}

	// 检查是否有压缩标记
	if len(data) >= len(compressionMagicLZ4) {
		if bytes.HasPrefix(data, compressionMagicLZ4) {
			return decompressLZ4(data[len(compressionMagicLZ4):])
		}
		if bytes.HasPrefix(data, compressionMagicZSTD) {
			return decompressZSTD(data[len(compressionMagicZSTD):])
		}
		if bytes.HasPrefix(data, compressionMagicSnappy) {
			return decompressSnappy(data[len(compressionMagicSnappy):])
		}
	}

	// 没有压缩标记，返回原始数据
	return data, nil
}

// compressLZ4 使用LZ4压缩
func compressLZ4(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	writer := lz4.NewWriter(&buf)

	// 设置压缩级别（可选，lz4默认是快速压缩）
	// writer.Header.CompressionLevel = lz4.Level1

	if _, err := writer.Write(data); err != nil {
		return nil, fmt.Errorf("lz4 compress write error: %w", err)
	}
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("lz4 compress close error: %w", err)
	}

	// 添加压缩标记
	result := make([]byte, len(compressionMagicLZ4)+buf.Len())
	copy(result, compressionMagicLZ4)
	copy(result[len(compressionMagicLZ4):], buf.Bytes())

	return result, nil
}

// decompressLZ4 使用LZ4解压缩
func decompressLZ4(data []byte) ([]byte, error) {
	reader := lz4.NewReader(bytes.NewReader(data))
	var buf bytes.Buffer

	if _, err := buf.ReadFrom(reader); err != nil {
		return nil, fmt.Errorf("lz4 decompress error: %w", err)
	}

	return buf.Bytes(), nil
}

// compressZSTD 使用ZSTD压缩
func compressZSTD(data []byte) ([]byte, error) {
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return nil, fmt.Errorf("zstd encoder creation error: %w", err)
	}
	defer func() {
		if err := encoder.Close(); err != nil {
			logger.Logger.Debug().Err(err).Msg("failed to close zstd encoder")
		}
	}()

	compressed := encoder.EncodeAll(data, nil)

	// 添加压缩标记
	result := make([]byte, len(compressionMagicZSTD)+len(compressed))
	copy(result, compressionMagicZSTD)
	copy(result[len(compressionMagicZSTD):], compressed)

	return result, nil
}

// decompressZSTD 使用ZSTD解压缩
func decompressZSTD(data []byte) ([]byte, error) {
	decoder, err := zstd.NewReader(nil)
	if err != nil {
		return nil, fmt.Errorf("zstd decoder creation error: %w", err)
	}
	defer decoder.Close()

	decompressed, err := decoder.DecodeAll(data, nil)
	if err != nil {
		return nil, fmt.Errorf("zstd decompress error: %w", err)
	}

	return decompressed, nil
}

// compressSnappy 使用Snappy压缩
func compressSnappy(data []byte) ([]byte, error) {
	compressed := snappy.Encode(nil, data)

	// 添加压缩标记
	result := make([]byte, len(compressionMagicSnappy)+len(compressed))
	copy(result, compressionMagicSnappy)
	copy(result[len(compressionMagicSnappy):], compressed)

	return result, nil
}

// decompressSnappy 使用Snappy解压缩
func decompressSnappy(data []byte) ([]byte, error) {
	decompressed, err := snappy.Decode(nil, data)
	if err != nil {
		return nil, fmt.Errorf("snappy decompress error: %w", err)
	}

	return decompressed, nil
}

// shouldCompress 判断是否应该压缩数据
// 对于小数据，压缩可能反而增加大小，所以设置一个阈值
func shouldCompress(data []byte, compressionType CompressionType) bool {
	if compressionType == CompressionNone {
		return false
	}
	// 小于64字节的数据不压缩，压缩开销可能大于收益
	return len(data) >= 64
}

// encodeStoredValue 把逻辑值编码为落盘形态：可压缩且压缩划算时存压缩载荷
// （自带魔数头）；否则存逃逸后的原文（以魔数开头的原文加 0x00 前缀，ST-01）。
func (s *BotreonStore) encodeStoredValue(value []byte) ([]byte, error) {
	if shouldCompress(value, s.compressionType) {
		compressed, err := compressData(value, s.compressionType)
		if err != nil {
			return nil, fmt.Errorf("compression error: %w", err)
		}
		if len(compressed) < len(value) {
			return compressed, nil
		}
	}
	return escapeStoredRaw(value), nil
}

// setValueWithCompression 带压缩的数据写入辅助函数
func (s *BotreonStore) setValueWithCompression(txn *badger.Txn, key []byte, value []byte) error {
	stored, err := s.encodeStoredValue(value)
	if err != nil {
		return err
	}
	return txn.Set(key, stored)
}

// setValueWithCompressionPreserveTTL 带压缩写入并保留既有键级 TTL
// （Redis 对字符串原地修改 APPEND/SETRANGE/SETBIT/INCR* 保留 TTL——ST-04）。
func (s *BotreonStore) setValueWithCompressionPreserveTTL(txn *badger.Txn, key []byte, value []byte) error {
	stored, err := s.encodeStoredValue(value)
	if err != nil {
		return err
	}
	return setEntryPreserveTTL(txn, key, stored)
}

// setEntryWithCompressionExpiresAt 带压缩写入并指定绝对过期时间（Unix 秒）。
func (s *BotreonStore) setEntryWithCompressionExpiresAt(
	txn *badger.Txn,
	key, value []byte,
	expiresAt uint64,
) error {
	stored, err := s.encodeStoredValue(value)
	if err != nil {
		return err
	}
	e := badger.NewEntry(key, stored)
	if expiresAt > 0 {
		e.ExpiresAt = expiresAt
	}
	return txn.SetEntry(e)
}

// getValueWithDecompression 带解压缩的数据读取辅助函数
func (s *BotreonStore) getValueWithDecompression(item *badger.Item) ([]byte, error) {
	value, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	return decompressData(value)
}

// ReadValueInTxn 在给定事务中读取键的值并解压缩，用于 RDB 快照等需要在一致性视图内读取的场景
func (s *BotreonStore) ReadValueInTxn(txn *badger.Txn, key []byte) ([]byte, error) {
	item, err := txn.Get(key)
	if err != nil {
		return nil, err
	}
	return s.getValueWithDecompression(item)
}

// DecompressData 导出解压缩函数，供 replication 包在 RDB 生成中使用
func DecompressData(data []byte) ([]byte, error) {
	return decompressData(data)
}
