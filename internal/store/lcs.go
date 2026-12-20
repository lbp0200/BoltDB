package store

import (
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// MaxLCSInputSize 是 LCS 算法输入的最大字节数。
// 超过此限制的操作返回 ErrLCSInputTooLarge（ST-19：显式报错，不再静默返回空）。
const MaxLCSInputSize = 10000

// ErrLCSInputTooLarge 在 LCS 输入超过 MaxLCSInputSize 时返回。
var ErrLCSInputTooLarge = errors.New("LCS input too large: max 10000 bytes per key")

// ErrLCSWrongType 对齐 Redis 8.2.1 的 LCS 非字符串键错误文案（ST-10）。
var ErrLCSWrongType = errors.New("The specified keys must contain string values")

// LCIMatch represents a single common subsequence match with positions
type LCIMatch struct {
	Value    string
	StartA   int
	EndA     int
	StartB   int
	EndB     int
	MatchLen int
}

func lcsTooLarge(a, b string) bool {
	return len(a) > MaxLCSInputSize || len(b) > MaxLCSInputSize
}

// computeLCS computes the Longest Common Subsequence of two strings.
func computeLCS(a, b string) (string, int) {
	if lcsTooLarge(a, b) {
		return "", 0
	}
	m, n := len(a), len(b)
	dp := make([][]int, m+1)
	for i := range dp {
		dp[i] = make([]int, n+1)
	}
	for i := 1; i <= m; i++ {
		for j := 1; j <= n; j++ {
			if a[i-1] == b[j-1] {
				dp[i][j] = dp[i-1][j-1] + 1
			} else if dp[i-1][j] > dp[i][j-1] {
				dp[i][j] = dp[i-1][j]
			} else {
				dp[i][j] = dp[i][j-1]
			}
		}
	}
	lcsLen := dp[m][n]
	if lcsLen == 0 {
		return "", 0
	}
	lcs := make([]byte, lcsLen)
	i, j := m, n
	idx := lcsLen - 1
	for i > 0 && j > 0 {
		if a[i-1] == b[j-1] {
			lcs[idx] = a[i-1]
			i--
			j--
			idx--
		} else if dp[i-1][j] > dp[i][j-1] {
			i--
		} else {
			j--
		}
	}
	return string(lcs), lcsLen
}

// LCSLengthOf 计算两串的 LCS 长度（超限返回 0）。
func LCSLengthOf(a, b string) int { return computeLCSLength(a, b) }

// computeLCSLength computes only the LCS length (space-optimized).
func computeLCSLength(a, b string) int {
	if lcsTooLarge(a, b) {
		return 0
	}
	m, n := len(a), len(b)
	prev := make([]int, n+1)
	curr := make([]int, n+1)
	for i := 1; i <= m; i++ {
		for j := 1; j <= n; j++ {
			if a[i-1] == b[j-1] {
				curr[j] = prev[j-1] + 1
			} else if prev[j] > curr[j-1] {
				curr[j] = prev[j]
			} else {
				curr[j] = curr[j-1]
			}
		}
		prev, curr = curr, prev
	}
	return prev[n]
}

// ComputeLCSMatches 返回 LCS 的连续匹配段，顺序与 Redis 8.2.1 的
// `LCS ... IDX` 输出一致：从串尾向前回溯（最后一段在前），每段为
// [StartA..EndA] / [StartB..EndB]（升序下标），minMatchLen 过滤过短段
// （<=0 表示不过滤，与 Redis 接受负值一致）。
func ComputeLCSMatches(a, b string, minMatchLen int) []LCIMatch {
	if lcsTooLarge(a, b) {
		return nil
	}
	m, n := len(a), len(b)
	if m == 0 || n == 0 {
		return nil
	}

	dp := make([][]int, m+1)
	for i := range dp {
		dp[i] = make([]int, n+1)
	}
	for i := 1; i <= m; i++ {
		for j := 1; j <= n; j++ {
			if a[i-1] == b[j-1] {
				dp[i][j] = dp[i-1][j-1] + 1
			} else if dp[i-1][j] > dp[i][j-1] {
				dp[i][j] = dp[i-1][j]
			} else {
				dp[i][j] = dp[i][j-1]
			}
		}
	}
	if dp[m][n] == 0 {
		return nil
	}

	// 从尾向头回溯，收集匹配字符对（自然为“最后一段在前”的顺序）。
	type pair struct{ aIdx, bIdx int }
	pairs := make([]pair, 0, dp[m][n])
	i, j := m, n
	for i > 0 && j > 0 {
		switch {
		case a[i-1] == b[j-1]:
			pairs = append(pairs, pair{aIdx: i - 1, bIdx: j - 1})
			i--
			j--
		case dp[i-1][j] > dp[i][j-1]:
			i--
		default:
			j--
		}
	}

	// 把相邻回溯对（索引同时递减 1）合并成连续匹配段。
	matches := make([]LCIMatch, 0)
	for k := 0; k < len(pairs); {
		start := k
		for k+1 < len(pairs) &&
			pairs[k+1].aIdx == pairs[k].aIdx-1 &&
			pairs[k+1].bIdx == pairs[k].bIdx-1 {
			k++
		}
		runLen := k - start + 1
		if runLen >= minMatchLen {
			// 回溯对是降序：pairs[start] 是段尾（大下标），pairs[k] 是段首。
			startA, endA := pairs[k].aIdx, pairs[start].aIdx
			startB, endB := pairs[k].bIdx, pairs[start].bIdx
			matches = append(matches, LCIMatch{
				Value:    a[startA : endA+1],
				StartA:   startA,
				EndA:     endA,
				StartB:   startB,
				EndB:     endB,
				MatchLen: runLen,
			})
		}
		k++
	}
	return matches
}

// readLCSStrings 在同一只读事务中读取两个字符串键（ST-10/ST-19）：
// 缺失/过期键当作空串；非 string 键 → ErrLCSWrongType。
func (s *BotreonStore) readLCSStrings(key1, key2 string) (string, string, error) {
	var val1, val2 string
	err := s.db.View(func(txn *badger.Txn) error {
		for i, key := range []string{key1, key2} {
			live, rr := s.stringReadCheckInTxn(txn, key)
			if errors.Is(rr, ErrWrongType) {
				return ErrLCSWrongType
			}
			if rr != nil {
				return rr
			}
			val := ""
			if live {
				v, readErr := s.readStringValueInTxn(txn, key)
				if readErr != nil && !errors.Is(readErr, badger.ErrKeyNotFound) {
					return readErr
				}
				val = v
			}
			if i == 0 {
				val1 = val
			} else {
				val2 = val
			}
		}
		return nil
	})
	return val1, val2, err
}

// GetLCS reads two string keys and computes the LCS.
func (s *BotreonStore) GetLCS(key1, key2 string) (string, error) {
	val1, val2, err := s.readLCSStrings(key1, key2)
	if err != nil {
		return "", err
	}
	if lcsTooLarge(val1, val2) {
		return "", ErrLCSInputTooLarge
	}
	lcs, _ := computeLCS(val1, val2)
	return lcs, nil
}

// GetLCSLength reads two string keys and returns the LCS length.
func (s *BotreonStore) GetLCSLength(key1, key2 string) (int, error) {
	val1, val2, err := s.readLCSStrings(key1, key2)
	if err != nil {
		return 0, err
	}
	if lcsTooLarge(val1, val2) {
		return 0, ErrLCSInputTooLarge
	}
	return computeLCSLength(val1, val2), nil
}

// GetLCSWithValues reads two string keys and returns both values
// （同一事务快照；缺失键为空串；ST-19）。
func (s *BotreonStore) GetLCSWithValues(key1, key2 string) (string, string, error) {
	return s.readLCSStrings(key1, key2)
}
