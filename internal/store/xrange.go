package store

import (
	"math"

	"github.com/dgraph-io/badger/v4"
)

// XRange returns entries in a range (ST-11/12/14: exclusive 区间、部分 ID 补全)。
// count 语义：>0 限制条数；0 返回空（Redis COUNT 0）；<0 不限制。
func (s *BotreonStore) XRange(key, start, stop string, count int64) ([]StreamEntry, error) {
	if count == 0 {
		return []StreamEntry{}, nil
	}
	entries := []StreamEntry{}

	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		startTS, startSeq, startExcl, err := parseStreamRangeID(start, true)
		if err != nil {
			return err
		}
		stopTS, stopSeq, stopExcl, err := parseStreamRangeID(stop, false)
		if err != nil {
			return err
		}

		prefix := streamDataPrefix(key)
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			ts, seq, ok := streamIDFromDataKey(item.Key(), prefix)
			if !ok {
				continue // 旧格式残留（无二进制尾缀）：跳过
			}
			id := formatStreamID(ts, seq)

			if ts < startTS || (ts == startTS && seq < startSeq) {
				continue
			}
			if startExcl && ts == startTS && seq == startSeq {
				continue
			}
			if ts > stopTS || (ts == stopTS && seq > stopSeq) {
				break
			}
			if stopExcl && ts == stopTS && seq == stopSeq {
				break
			}

			fields, order, values, err := readStreamEntryFields(item)
			if err != nil {
				return err
			}

			entries = append(entries, StreamEntry{
				ID:          id,
				Fields:      fields,
				FieldOrder:  order,
				FieldValues: values,
				Timestamp:   ts,
				Sequence:    seq,
			})

			if count > 0 && int64(len(entries)) >= count {
				break
			}
		}
		return nil
	})

	return entries, err
}

// XRevRange returns entries in reverse range.
// count 限制的是反序后的前 n 条（即区间最高端 n 条），与 Redis 一致（ST-14）；
// <0 不限制。
func (s *BotreonStore) XRevRange(key, start, stop string, count int64) ([]StreamEntry, error) {
	if count == 0 {
		return []StreamEntry{}, nil
	}
	entries := []StreamEntry{}

	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		// XREVRANGE key start stop：start 为高端（含 exclusive），stop 为低端。
		// 反向迭代：从高端（含）向低端扫。
		startTS, startSeq, startExcl, err := parseStreamRangeID(start, false)
		if err != nil {
			return err
		}
		stopTS, stopSeq, stopExcl, err := parseStreamRangeID(stop, true)
		if err != nil {
			return err
		}

		prefix := streamDataPrefix(key)
		opts := badger.DefaultIteratorOptions
		opts.Reverse = true
		it := txn.NewIterator(opts)
		defer it.Close()

		// 反向 Seek（badger Reverse 模式下 Seek 定位到 <= 目标的最大键）
		seekKey := streamDataKey(key, startTS, startSeq)
		it.Seek(seekKey)
		if startExcl && it.ValidForPrefix(prefix) {
			ts, seq, ok := streamIDFromDataKey(it.Item().Key(), prefix)
			if ok && ts == startTS && seq == startSeq {
				it.Next() // Reverse 迭代器的 Next 向低端移动
			}
		}

		for ; it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			ts, seq, ok := streamIDFromDataKey(item.Key(), prefix)
			if !ok {
				continue
			}
			id := formatStreamID(ts, seq)

			if ts > startTS || (ts == startTS && seq > startSeq) {
				continue
			}
			if ts < stopTS || (ts == stopTS && seq < stopSeq) {
				break
			}
			if stopExcl && ts == stopTS && seq == stopSeq {
				break
			}

			fields, order, values, err := readStreamEntryFields(item)
			if err != nil {
				return err
			}

			entries = append(entries, StreamEntry{
				ID:          id,
				Fields:      fields,
				FieldOrder:  order,
				FieldValues: values,
				Timestamp:   ts,
				Sequence:    seq,
			})

			if count > 0 && int64(len(entries)) >= count {
				break
			}
		}
		return nil
	})

	return entries, err
}

// readStreamEntryFields 读取条目载荷（兼容新旧字段编码格式）。
func readStreamEntryFields(item *badger.Item) (map[string]string, []string, []string, error) {
	var fields map[string]string
	var order, values []string
	err := item.Value(func(val []byte) error {
		var derr error
		fields, order, values, derr = decodeStreamFields(val)
		return derr
	})
	return fields, order, values, err
}

var _ = math.MaxInt64 // 保留 math 引用（min/max 常量在 stream_types.go）
