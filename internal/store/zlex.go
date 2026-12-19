package store

import (
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// ValidateLexBound checks a Redis lexicographic range bound: "-", "+",
// "[value" or "(value". Returns an error message matching Redis.
func ValidateLexBound(bound string) error {
	if bound == "-" || bound == "+" {
		return nil
	}
	if len(bound) >= 2 && (bound[0] == '[' || bound[0] == '(') {
		return nil
	}
	return errors.New("ERR min or max not valid string range item")
}

// memberInLexRange checks if a member is within a lexicographic range.
func memberInLexRange(memberStr, min, max string) bool {
	minOK := compareLex(min, memberStr, true)
	var maxOK bool
	switch {
	case max == "+":
		maxOK = true
	case len(max) > 0 && max[0] == '(':
		maxOK = memberStr < max[1:]
	case len(max) > 0 && max[0] == '[':
		maxOK = memberStr <= max[1:]
	default:
		maxOK = memberStr <= max
	}
	return minOK && maxOK
}

// compareLex 比较两个字符串（字典序），支持开区间和闭区间
func compareLex(a, b string, inclusive bool) bool {
	if a == "-" {
		return true
	}
	if a == "+" {
		return false
	}
	if b == "-" {
		return false
	}
	if b == "+" {
		return true
	}

	var aVal string
	var aIncl bool
	if len(a) > 0 {
		switch a[0] {
		case '(':
			aVal = a[1:]
			aIncl = false
		case '[':
			aVal = a[1:]
			aIncl = true
		default:
			aVal = a
			aIncl = inclusive
		}
	} else {
		aVal = a
		aIncl = inclusive
	}

	var bVal string
	if len(b) > 0 {
		if b[0] == '(' || b[0] == '[' {
			bVal = b[1:]
		} else {
			bVal = b
		}
	} else {
		bVal = b
	}

	var useIncl bool
	if len(a) > 0 && (a[0] == '(' || a[0] == '[') {
		useIncl = aIncl
	} else {
		if len(b) > 0 && (b[0] == '(' || b[0] == '[') {
			useIncl = b[0] == '['
		} else {
			useIncl = inclusive
		}
	}

	if useIncl {
		return aVal <= bVal
	}
	return aVal < bVal
}

// zFilterMemberNamesByLex filters members by a lexicographic range.
func zFilterMemberNamesByLex(members []ZSetMember, min, max string) []string {
	filtered := []string{}
	for _, member := range members {
		if memberInLexRange(member.Member, min, max) {
			filtered = append(filtered, member.Member)
		}
	}
	return filtered
}

// ZLexCount 实现 Redis ZLEXCOUNT 命令
func (s *BotreonStore) ZLexCount(zSetName, min, max string) (int64, error) {
	if err := ValidateLexBound(min); err != nil {
		return 0, err
	}
	if err := ValidateLexBound(max); err != nil {
		return 0, err
	}
	var count int64
	err := s.db.View(func(txn *badger.Txn) error {
		members, err := s.zReadZSetMembersInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		for _, member := range members {
			if compareLex(min, member.Member, true) && compareLex(member.Member, max, false) {
				count++
			}
		}
		return nil
	})
	return count, err
}

// ZRangeByLexOptions holds parameters for ZRangeByLex.
type ZRangeByLexOptions struct {
	ZSetName string
	Min      string
	Max      string
	Offset   int
	Count    int
}

// ZRangeByLex 实现 Redis ZRANGEBYLEX 命令
func (s *BotreonStore) ZRangeByLex(opts ZRangeByLexOptions) ([]string, error) {
	zSetName := opts.ZSetName
	min := opts.Min
	max := opts.Max
	offset := opts.Offset
	count := opts.Count
	if err := ValidateLexBound(min); err != nil {
		return nil, err
	}
	if err := ValidateLexBound(max); err != nil {
		return nil, err
	}
	filtered := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		members, err := s.zReadZSetMembersInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		filtered = zFilterMemberNamesByLex(members, min, max)
		return nil
	})
	if err != nil {
		return nil, err
	}

	return applyLexOffsetCount(filtered, offset, count), nil
}

// applyLexOffsetCount applies Redis LIMIT offset count semantics to a slice.
func applyLexOffsetCount(items []string, offset, count int) []string {
	if offset < 0 || count == 0 || offset >= len(items) {
		return []string{}
	}
	items = items[offset:]
	if count > 0 && count < len(items) {
		items = items[:count]
	}
	return items
}

// ZRevRangeByLexOptions holds parameters for ZRevRangeByLex.
type ZRevRangeByLexOptions struct {
	ZSetName string
	Max      string
	Min      string
	Offset   int
	Count    int
}

// ZRevRangeByLex 实现 Redis ZREVRANGEBYLEX 命令
func (s *BotreonStore) ZRevRangeByLex(opts ZRevRangeByLexOptions) ([]string, error) {
	zSetName := opts.ZSetName
	max := opts.Max
	min := opts.Min
	offset := opts.Offset
	count := opts.Count
	if err := ValidateLexBound(min); err != nil {
		return nil, err
	}
	if err := ValidateLexBound(max); err != nil {
		return nil, err
	}
	filtered := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		members, err := s.zReadZSetMembersInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		filtered = zFilterMemberNamesByLex(members, min, max)
		return nil
	})
	if err != nil {
		return nil, err
	}

	for i, j := 0, len(filtered)-1; i < j; i, j = i+1, j-1 {
		filtered[i], filtered[j] = filtered[j], filtered[i]
	}

	return applyLexOffsetCount(filtered, offset, count), nil
}

// ZRemRangeByLex 实现 Redis ZREMRANGEBYLEX 命令
func (s *BotreonStore) ZRemRangeByLex(zSetName, min, max string) (int64, error) {
	if err := ValidateLexBound(min); err != nil {
		return 0, err
	}
	if err := ValidateLexBound(max); err != nil {
		return 0, err
	}
	s.keyLockMgr.Lock(zSetName)
	defer s.keyLockMgr.Unlock(zSetName)
	var removed int64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		removed = 0
		if _, err := s.checkLiveKeyType(txn, zSetName, KeyTypeSortedSet); err != nil {
			return err
		}
		members, err := s.zRangeAllMembersInTxn(txn, zSetName)
		if err != nil {
			return err
		}

		for _, member := range members {
			if !memberInLexRange(member.Member, min, max) {
				continue
			}
			n, err := s.zRemMemberInTxn(txn, zSetName, member.Member)
			if err != nil {
				return err
			}
			removed += n
		}
		return nil
	}, 20, encodePropagateCommand(
		[]byte("ZREMRANGEBYLEX"),
		[]byte(zSetName),
		[]byte(min),
		[]byte(max),
	))
	s.markZSetDirty(zSetName)
	return removed, err
}
