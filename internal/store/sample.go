package store

import (
	"bytes"

	"github.com/dgraph-io/badger/v4"
)

const (
	sampleKeysMinScanBudget = 1024
	sampleKeysMaxScanBudget = 8192
)

// SampleKeys 返回至多 n 个存活 key 的近似样本（用于 maxmemory 淘汰候选）。
//
// 游标在 TYPE_ 键空间内跨调用轮转：每次从 sampleCursor 之后开始（到尾部回绕到
// 前缀），在单次预算 max(n*8, 1024)（上限 8192）个原始键内收集存活候选并跳过
// 过期/不存活 key；volatileOnly=true 仅返回带 TTL 的 key。若首段预算内未找到任何
// 候选（例如连续过期死键超过初始 1024 预算），本轮会把预算提升到上限 8192 继续
// 扫描，避免单次采样误报 no_candidates；仍保持单次扫描有界、不做全库扫描。
// 轮转保证任意 key 分布与长前缀死键区都不会把采样饿死（旧实现用随机 8 字节起点
// Seek，起点几乎总在真实 key 区间外，退化为总扫字典序最前一段；该段被过期
// TYPE_ 死键占满后永久返回 0 候选，超限写命令持续 OOM）。
func (s *BotreonStore) SampleKeys(n int, volatileOnly bool) ([]string, error) {
	if n <= 0 {
		return nil, nil
	}
	budget := min(max(n*8, sampleKeysMinScanBudget), sampleKeysMaxScanBudget)

	s.sampleCursorMu.Lock()
	defer s.sampleCursorMu.Unlock()

	out := make([]string, 0, n)
	seen := make(map[string]struct{}, n)
	var resume []byte
	if len(s.sampleCursor) > 0 {
		resume = append([]byte(nil), s.sampleCursor...)
	}
	var lastRaw []byte
	checked := 0
	completeCycle := false
	var scanErr error

	err := s.db.View(func(txn *badger.Txn) error {
		inspect := func(raw []byte, item *badger.Item) {
			if scanErr != nil || len(out) >= n || checked >= budget {
				return
			}
			checked++
			key := string(raw[len(prefixKeyTypeBytes):])
			if _, dup := seen[key]; dup {
				return
			}
			alive, aliveErr := s.keyScanAliveInTxn(txn, key)
			if aliveErr != nil {
				scanErr = aliveErr
				return
			}
			if !alive {
				return
			}
			if volatileOnly && !s.keyHasTTLInTxn(txn, key, item) {
				return
			}
			seen[key] = struct{}{}
			out = append(out, key)
		}

		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		iter := txn.NewIterator(opts)
		defer iter.Close()

		start := prefixKeyTypeBytes
		if len(resume) > 0 {
			start = resume
		}
		iter.Seek(start)
		if len(resume) > 0 && iter.ValidForPrefix(prefixKeyTypeBytes) &&
			bytes.Equal(iter.Item().Key(), resume) {
			iter.Next()
		}
		for iter.ValidForPrefix(prefixKeyTypeBytes) {
			if scanErr != nil || len(out) >= n {
				break
			}
			if checked >= budget {
				if len(out) == 0 && budget < sampleKeysMaxScanBudget {
					budget = sampleKeysMaxScanBudget
				} else {
					break
				}
			}
			raw := iter.Item().Key()
			lastRaw = append(lastRaw[:0], raw...)
			inspect(raw, iter.Item())
			iter.Next()
		}

		reachedEnd := !iter.ValidForPrefix(prefixKeyTypeBytes)
		if scanErr != nil || len(out) >= n || checked >= budget || !reachedEnd {
			return scanErr
		}
		if len(resume) == 0 {
			completeCycle = true
			return nil
		}

		// 已到尾部：回绕扫前缀段直到原游标（含原游标本身，保证整圈覆盖
		// 全部存活 key；尾段本轮从游标之后开始扫，不重复）。
		iter.Seek(prefixKeyTypeBytes)
		hitResume := false
		for iter.ValidForPrefix(prefixKeyTypeBytes) {
			if scanErr != nil || len(out) >= n {
				break
			}
			if checked >= budget {
				if len(out) == 0 && budget < sampleKeysMaxScanBudget {
					budget = sampleKeysMaxScanBudget
				} else {
					break
				}
			}
			raw := iter.Item().Key()
			cmp := bytes.Compare(raw, resume)
			if cmp > 0 {
				hitResume = true
				break
			}
			lastRaw = append(lastRaw[:0], raw...)
			inspect(raw, iter.Item())
			if cmp == 0 {
				hitResume = true
				break
			}
			iter.Next()
		}
		if scanErr != nil {
			return scanErr
		}
		if hitResume || !iter.ValidForPrefix(prefixKeyTypeBytes) {
			completeCycle = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if scanErr != nil {
		return nil, scanErr
	}
	if completeCycle {
		s.sampleCursor = nil
	} else if len(lastRaw) > 0 {
		s.sampleCursor = append(s.sampleCursor[:0], lastRaw...)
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
