package store

import (
	"bytes"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

// ScanResult 是 SCAN 命令的返回结果
type ScanResult struct {
	Cursor uint64
	Keys   []string
}

// scanBookmarkStore 管理 SCAN 书签查找和释放
const maxScanBookmarks = 10000

func (s *BotreonStore) scanBookmarkLookup(cursor uint64) []byte {
	s.scanBookmarkMu.Lock()
	defer s.scanBookmarkMu.Unlock()
	key, ok := s.scanBookmarks[cursor]
	if !ok {
		return nil
	}
	return key
}

func (s *BotreonStore) scanBookmarkStore(lastKey []byte) uint64 {
	s.scanBookmarkMu.Lock()
	defer s.scanBookmarkMu.Unlock()
	s.scanBookmarkSeq.Add(1)
	id := s.scanBookmarkSeq.Load()
	s.scanBookmarks[id] = lastKey
	// 超过上限时批量淘汰到 75% 容量，防止并发 SCAN 下 map 无限增长
	if len(s.scanBookmarks) > maxScanBookmarks {
		target := maxScanBookmarks * 3 / 4
		for k := range s.scanBookmarks {
			if k == id {
				continue
			}
			delete(s.scanBookmarks, k)
			if len(s.scanBookmarks) <= target {
				break
			}
		}
	}
	return id
}

func (s *BotreonStore) scanBookmarkRelease(cursor uint64) {
	if cursor == 0 {
		return
	}
	s.scanBookmarkMu.Lock()
	defer s.scanBookmarkMu.Unlock()
	delete(s.scanBookmarks, cursor)
}

// Scan 实现 SCAN 命令，增量迭代数据库中的键（无 TYPE 过滤）。
// 游标从位置计数器改为书签（最后返回的 key），
// 复杂度从 O(n²) 降为 O(n)。
func (s *BotreonStore) Scan(cursor uint64, pattern string, count int) (ScanResult, error) {
	return s.ScanWithType(cursor, pattern, "", count)
}

// ScanWithType 实现 SCAN 命令（可选 TYPE 过滤，对齐 Redis SCAN ... TYPE t，
// 类型名大小写不敏感；未知类型匹配不到任何键）。
func (s *BotreonStore) ScanWithType(
	cursor uint64,
	pattern string,
	typeFilter string,
	count int,
) (ScanResult, error) {
	var result ScanResult
	result.Keys = []string{}

	if count <= 0 {
		count = 10 // 默认值
	}
	wantType := strings.ToLower(typeFilter)

	// 从书签恢复 seek key
	seekKey := s.scanBookmarkLookup(cursor)
	s.scanBookmarkRelease(cursor) // 释放旧书签

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		iter := txn.NewIterator(opts)
		defer iter.Close()

		prefix := prefixKeyTypeBytes
		if seekKey != nil {
			iter.Seek(seekKey)
			// 只跳过 bookmark 键本身：若它已被删除，Seek 落到下一个存活键，
			// 该键必须返回（Redis 迭代保证：迭代期间存在的键至少返回一次）。
			if iter.ValidForPrefix(prefix) && bytes.Equal(iter.Item().Key(), seekKey) {
				iter.Next()
			}
		} else {
			iter.Seek(prefix)
		}

		collected := 0
		lastKey := []byte{}
		for iter.ValidForPrefix(prefix) && collected < count {
			item := iter.Item()
			keyBytes := item.KeyCopy(nil)
			key := string(keyBytes[len(prefixKeyTypeBytes):])

			if pattern == "" || pattern == "*" || matchPattern(key, pattern) {
				// 判活（LS-07b，跨类型）：TYPE_ 可长于 TTL 锚键——过期键
				// 不进 SCAN 结果（对齐 Redis；string/list/hash/zset 实测均泄漏）。
				alive, aliveErr := s.keyScanAliveInTxn(txn, key)
				if aliveErr == nil && alive {
					matchType := true
					if wantType != "" {
						matchType, aliveErr = s.keyScanTypeMatchesInTxn(txn, key, wantType)
					}
					if aliveErr != nil {
						return aliveErr
					}
					if matchType {
						result.Keys = append(result.Keys, key)
						collected++
					}
				} else if aliveErr != nil {
					return aliveErr
				}
			}

			lastKey = keyBytes
			iter.Next()
		}

		// 还有更多键？存书签供下次使用
		if iter.ValidForPrefix(prefix) {
			result.Cursor = s.scanBookmarkStore(lastKey)
		} else {
			result.Cursor = 0 // 0 表示迭代完成
		}

		return nil
	})
	return result, err
}

// DBSize 返回数据库中键的数量（不展开键列表，避免大库 O(n) 分配）。
func (s *BotreonStore) DBSize() (int64, error) {
	var count int64
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		iter := txn.NewIterator(opts)
		defer iter.Close()
		prefix := prefixKeyTypeBytes
		for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
			item := iter.Item()
			keyBytes := item.KeyCopy(nil)
			key := string(keyBytes[len(prefixKeyTypeBytes):])
			alive, aliveErr := s.keyScanAliveInTxn(txn, key)
			if aliveErr != nil {
				return aliveErr
			}
			if alive {
				count++
			}
		}
		return nil
	})
	return count, err
}

// HasAnyUserKey 报告数据库是否还存在任何物理 TYPE_ 记录。
// 与 DBSize 不同，不过滤过期键：启动恢复只允许进入物理上没有用户键的空库，
// 避免把过期残留误判为空并覆盖原有数据。
func (s *BotreonStore) HasAnyUserKey() (bool, error) {
	hasKey := false
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		iter := txn.NewIterator(opts)
		defer iter.Close()
		iter.Seek(prefixKeyTypeBytes)
		hasKey = iter.ValidForPrefix(prefixKeyTypeBytes)
		return nil
	})
	return hasKey, err
}

// Keys 实现 Keys 命令，返回匹配模式的键列表
func (s *BotreonStore) Keys(pattern string) ([]string, error) {
	keys := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		iter := txn.NewIterator(opts)
		defer iter.Close()

		prefix := prefixKeyTypeBytes
		for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
			item := iter.Item()
			keyBytes := item.KeyCopy(nil)
			key := string(keyBytes[len(prefixKeyTypeBytes):])
			if matchPattern(key, pattern) {
				// 判活：过期键不进 KEYS（LS-07b）
				alive, aliveErr := s.keyScanAliveInTxn(txn, key)
				if aliveErr != nil {
					return aliveErr
				}
				if alive {
					keys = append(keys, key)
				}
			}
		}
		return nil
	})
	return keys, err
}

// matchPattern 按 Redis stringmatchlen() 语义做通配符匹配：字节级、大小写敏感，
// 支持 '*'、'?'、字符类（[abc]、[^a]、[a-z]）与反斜杠转义。递归实现与
// skipLongerMatches 剪枝照搬 Redis util.c，避免 *a*b*c*d 这类模式的指数回溯。
func matchPattern(key, pattern string) bool {
	// Redis' KEYS/SCAN treat the single-"*" pattern as "all keys" without
	// calling stringmatchlen, so it also matches the empty key ("**" does not).
	if pattern == "*" {
		return true
	}
	skipLongerMatches := false
	return stringMatchLen(pattern, key, &skipLongerMatches, 0)
}

// stringMatchLen 是 Redis util.c stringmatchlen 的逐字节移植。
func stringMatchLen(pattern, str string, skipLongerMatches *bool, depth int) bool {
	if depth > 1000 {
		return false
	}
	pi, si := 0, 0
	for pi < len(pattern) && si < len(str) {
		switch pattern[pi] {
		case '*':
			for pi+1 < len(pattern) && pattern[pi+1] == '*' {
				pi++
			}
			if pi+1 == len(pattern) {
				return true
			}
			for si < len(str) {
				if stringMatchLen(pattern[pi+1:], str[si:], skipLongerMatches, depth+1) {
					return true
				}
				if *skipLongerMatches {
					return false
				}
				si++
			}
			*skipLongerMatches = true
			return false
		case '?':
			si++
		case '[':
			pi++
			negate := false
			if pi < len(pattern) && pattern[pi] == '^' {
				negate = true
				pi++
			}
			match := false
			for {
				if pi >= len(pattern) {
					// Redis: pattern--; patternLen++ (outer increment restores end).
					pi = len(pattern) - 1
					break
				}
				if pattern[pi] == '\\' && pi+1 < len(pattern) {
					pi++
					if pattern[pi] == str[si] {
						match = true
					}
				} else if pattern[pi] == ']' {
					break
				} else if pi+2 < len(pattern) && pattern[pi+1] == '-' {
					start, end := int(pattern[pi]), int(pattern[pi+2])
					c := int(str[si])
					if start > end {
						start, end = end, start
					}
					if c >= start && c <= end {
						match = true
					}
					pi += 2
				} else if pattern[pi] == str[si] {
					match = true
				}
				pi++
			}
			if negate {
				match = !match
			}
			if !match {
				return false
			}
			si++
		case '\\':
			if pi+1 < len(pattern) {
				pi++
			}
			if pattern[pi] != str[si] {
				return false
			}
			si++
		default:
			if pattern[pi] != str[si] {
				return false
			}
			si++
		}
		pi++
		if si == len(str) {
			for pi < len(pattern) && pattern[pi] == '*' {
				pi++
			}
			break
		}
	}
	return pi == len(pattern) && si == len(str)
}

// RandomKey 实现 RANDOMKEY 命令。
// 使用蓄水池采样（reservoir sampling），单次遍历 O(n)，
// 替代之前的双遍历 O(2n)。
func (s *BotreonStore) RandomKey() (string, error) {
	var key string
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		iter := txn.NewIterator(opts)
		defer iter.Close()

		prefix := prefixKeyTypeBytes

		// 蓄水池采样：单次遍历，每个键以 1/i 概率替换选中键。
		// 判活（SET-26 跨族）：过期键（TYPE_ 残留但 TTL 锚键已过期）不入选。
		count := 0
		for iter.Seek(prefix); iter.ValidForPrefix(prefix); iter.Next() {
			item := iter.Item()
			keyBytes := item.KeyCopy(nil)
			candidate := string(keyBytes[len(prefixKeyTypeBytes):])
			alive, aliveErr := s.keyScanAliveInTxn(txn, candidate)
			if aliveErr != nil {
				return aliveErr
			}
			if !alive {
				continue
			}
			count++
			if count == 1 {
				key = candidate
			} else {
				j := randomIntn(count)
				if j == 0 {
					key = candidate
				}
			}
		}

		return nil
	})
	return key, err
}

// redisTypeNameOf 将内部 keyType 映射为 Redis TYPE 名（SCAN TYPE 过滤用；
// 与 Type() 的对外命名一致）。
func redisTypeNameOf(keyType string) string {
	switch keyType {
	case KeyTypeString, KeyTypeHyperLogLog:
		return "string"
	case KeyTypeList:
		return "list"
	case KeyTypeHash:
		return "hash"
	case KeyTypeSet:
		return "set"
	case KeyTypeSortedSet:
		return "zset"
	case KeyTypeStream:
		return "stream"
	case KeyTypeJSON:
		return "json"
	case KeyTypeTimeSeries:
		return "ts"
	default:
		return "none"
	}
}

// keyScanTypeMatchesInTxn 报告活键的 Redis 类型名是否等于 wantType（小写）。
func (s *BotreonStore) keyScanTypeMatchesInTxn(
	txn *badger.Txn,
	key,
	wantType string,
) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return false, err
	}
	if !alive {
		return false, nil
	}
	return redisTypeNameOf(keyType) == wantType, nil
}

// keyScanAliveInTxn 是 SCAN/KEYS/DBSIZE 共用的判活检查：TYPE_ 记录在且
// TTL 锚键未过期；hash 额外要求至少一个存活字段（字段级 TTL 全过期即不存在）。
func (s *BotreonStore) keyScanAliveInTxn(txn *badger.Txn, key string) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return false, err
	}
	if !alive {
		return false, nil
	}
	if keyType == KeyTypeHash {
		n, _, err := s.hashLiveFieldCountInTxn(txn, key)
		if err != nil {
			return false, err
		}
		return n > 0, nil
	}
	return true, nil
}

// GlobMatch 暴露 Redis stringmatchlen 语义的通配符匹配（大小写敏感），
// 供 server 侧（如 CONFIG GET 的 pattern 匹配）复用。
func GlobMatch(pattern, s string) bool {
	return matchPattern(s, pattern)
}
