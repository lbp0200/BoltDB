package store

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"

	"github.com/dgraph-io/badger/v4"
)

// sampleKeysRounds 是 SampleKeys 最多尝试的随机起点数（控制采样成本上界）。
const sampleKeysRounds = 4

// SampleKeys 返回至多 n 个存活 key 的近似随机样本（用于 maxmemory 淘汰候选）。
//
// 实现：随机 8 字节前缀在 TYPE_ 键空间内 Seek 后顺序读取（到尾部回绕到前缀开头），
// 每轮最多检查 max(8*n, 256) 个候选，最多 sampleKeysRounds 个随机起点 —— 成本有界，
// 不会全库扫描（除非全库规模小于检查预算）。volatileOnly=true 时仅返回带 TTL 的 key
// （读取值键 ExpiresAt，与 TTL 命令同源）。跳过已过期/不存活 key。
func (s *BotreonStore) SampleKeys(n int, volatileOnly bool) ([]string, error) {
	if n <= 0 {
		return nil, nil
	}
	out := make([]string, 0, n)
	seen := make(map[string]struct{}, n)
	scanBudget := max(n*8, 256)
	var startSuffix [8]byte

	err := s.db.View(func(txn *badger.Txn) error {
		for range sampleKeysRounds {
			if len(out) >= n {
				break
			}
			binary.BigEndian.PutUint64(startSuffix[:], rand.Uint64())
			start := make([]byte, 0, len(prefixKeyTypeBytes)+len(startSuffix))
			start = append(start, prefixKeyTypeBytes...)
			start = append(start, startSuffix[:]...)

			checked := 0
			examine := func(item *badger.Item) error {
				keyBytes := item.Key()
				key := string(keyBytes[len(prefixKeyTypeBytes):])
				if _, dup := seen[key]; dup {
					return nil
				}
				alive, aliveErr := s.keyScanAliveInTxn(txn, key)
				if aliveErr != nil {
					return aliveErr
				}
				if !alive {
					return nil
				}
				if volatileOnly && !s.keyHasTTLInTxn(txn, key, item) {
					return nil
				}
				seen[key] = struct{}{}
				out = append(out, key)
				return nil
			}

			opts := badger.DefaultIteratorOptions
			iter := txn.NewIterator(opts)
			for iter.Seek(start); iter.ValidForPrefix(prefixKeyTypeBytes) &&
				len(out) < n && checked < scanBudget; iter.Next() {
				checked++
				if err := examine(iter.Item()); err != nil {
					iter.Close()
					return err
				}
			}
			// 到达键空间尾部时回绕到前缀开头（扫描到 start 之前为止），
			// 使小库/低 n 时也能返回足量候选且不重复扫描。
			if len(out) < n && checked < scanBudget {
				for iter.Seek(prefixKeyTypeBytes); iter.ValidForPrefix(prefixKeyTypeBytes) &&
					len(out) < n && checked < scanBudget; iter.Next() {
					item := iter.Item()
					if bytes.Compare(item.Key(), start) >= 0 {
						break
					}
					checked++
					if err := examine(item); err != nil {
						iter.Close()
						return err
					}
				}
			}
			iter.Close()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// keyHasTTLInTxn 判断 key 的值键是否带 TTL（Badger ExpiresAt > 0）。
func (s *BotreonStore) keyHasTTLInTxn(txn *badger.Txn, key string, typeItem *badger.Item) bool {
	typRaw, err := typeItem.ValueCopy(nil)
	if err != nil {
		return false
	}
	valueKey, err := s.getKeyValueKey(key, string(typRaw))
	if err != nil {
		return false
	}
	vitem, err := txn.Get(valueKey)
	if err != nil {
		return false
	}
	return vitem.ExpiresAt() > 0
}
