package store

import (
	"cmp"
	"errors"
	"slices"
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

// encodePropagateZSetStoreArgsOptions holds parameters for encodePropagateZSetStoreArgs.
type encodePropagateZSetStoreArgsOptions struct {
	Cmd         []byte
	Destination string
	Keys        []string
	Weights     []float64
	Aggregate   string
}

// encodePropagateZSetStoreArgs 构造 Z*STORE 族的 D4 全重放日志值（命令 + destination +
// numkeys + keys... + [WEIGHTS ...] + [AGGREGATE ...]——ZUNIONSTORE/ZINTERSTORE/ZDIFFSTORE
// 共享——从侧重放经 WriteCommand 的 Z*STORE 分发解析）。
func encodePropagateZSetStoreArgs(opts encodePropagateZSetStoreArgsOptions) []byte {
	cmd := opts.Cmd
	destination := opts.Destination
	keys := opts.Keys
	weights := opts.Weights
	aggregate := opts.Aggregate
	args := make([][]byte, 0, 3+len(keys)+2*len(weights)+2)
	args = append(
		args,
		cmd,
		[]byte(destination),
		[]byte(strconv.Itoa(len(keys))),
	)
	for _, k := range keys {
		args = append(args, []byte(k))
	}
	if len(weights) > 0 {
		args = append(args, []byte("WEIGHTS"))
		for _, w := range weights {
			args = append(args, []byte(strconv.FormatFloat(
				w,
				'f',
				-1,
				64,
			)))
		}
	}
	if aggregate != "" {
		args = append(args, []byte("AGGREGATE"), []byte(aggregate))
	}
	return encodePropagateCommand(args...)
}

// ZUnionStore 实现 Redis ZUNIONSTORE 命令
func (s *BotreonStore) ZUnionStore(
	destination string,
	keys []string,
	weights []float64,
	aggregate string,
) (int64, error) {
	unlock := s.keyLockMgr.LockMulti(append([]string{destination}, keys...))
	defer unlock()
	var count int64
	var notify bool
	err := s.retryUpdate(func(txn *badger.Txn) error {
		count = 0
		notify = false
		memberScores, err := s.zUnionScoresInTxn(
			txn,
			keys,
			weights,
			aggregate,
		)
		if err != nil {
			return err
		}
		if err := s.zStoreReplaceFromScores(txn, destination, memberScores); err != nil {
			return err
		}
		count = int64(len(memberScores))
		notify = count > 0
		return nil
	}, 20, encodePropagateZSetStoreArgs(encodePropagateZSetStoreArgsOptions{
		Cmd:         []byte("ZUNIONSTORE"),
		Destination: destination,
		Keys:        keys,
		Weights:     weights,
		Aggregate:   aggregate,
	}))
	if err == nil && notify {
		s.notifyBlockingZPop(destination)
	}
	s.markZSetDirty(destination)
	return count, err
}

// ZInterStore 实现 Redis ZINTERSTORE 命令
func (s *BotreonStore) ZInterStore(
	destination string,
	keys []string,
	weights []float64,
	aggregate string,
) (int64, error) {
	unlock := s.keyLockMgr.LockMulti(append([]string{destination}, keys...))
	defer unlock()
	var count int64
	var notify bool
	err := s.retryUpdate(func(txn *badger.Txn) error {
		count = 0
		notify = false
		if len(keys) == 0 {
			return s.zSetDelInTxn(txn, destination)
		}
		memberScores, err := s.zInterScoresInTxn(
			txn,
			keys,
			weights,
			aggregate,
		)
		if err != nil {
			return err
		}
		if err := s.zStoreReplaceFromScores(txn, destination, memberScores); err != nil {
			return err
		}
		count = int64(len(memberScores))
		notify = count > 0
		return nil
	}, 20, encodePropagateZSetStoreArgs(encodePropagateZSetStoreArgsOptions{
		Cmd:         []byte("ZINTERSTORE"),
		Destination: destination,
		Keys:        keys,
		Weights:     weights,
		Aggregate:   aggregate,
	}))
	if err == nil && notify {
		s.notifyBlockingZPop(destination)
	}
	s.markZSetDirty(destination)
	return count, err
}

// ZDiffStore 实现 Redis ZDIFFSTORE 命令
func (s *BotreonStore) ZDiffStore(destination string, keys []string) (int64, error) {
	unlock := s.keyLockMgr.LockMulti(append([]string{destination}, keys...))
	defer unlock()
	var count int64
	var notify bool
	err := s.retryUpdate(func(txn *badger.Txn) error {
		count = 0
		notify = false
		if len(keys) == 0 {
			return s.zSetDelInTxn(txn, destination)
		}
		members, err := s.zDiffMembersInTxn(txn, keys)
		if err != nil {
			return err
		}
		if err := s.zStoreReplaceFromMembers(txn, destination, members); err != nil {
			return err
		}
		count = int64(len(members))
		notify = count > 0
		return nil
	}, 20, encodePropagateZSetStoreArgs(encodePropagateZSetStoreArgsOptions{
		Cmd:         []byte("ZDIFFSTORE"),
		Destination: destination,
		Keys:        keys,
		Weights:     nil,
		Aggregate:   "",
	}))
	if err == nil && notify {
		s.notifyBlockingZPop(destination)
	}
	s.markZSetDirty(destination)
	return count, err
}

// ZInter 实现 Redis ZINTER 命令（Redis 7.0+）
func (s *BotreonStore) ZInter(keys []string, weights []float64, aggregate string) ([]ZSetMember, error) {
	result := []ZSetMember{}
	err := s.db.View(func(txn *badger.Txn) error {
		memberScores, err := s.zInterScoresInTxn(
			txn,
			keys,
			weights,
			aggregate,
		)
		if err != nil {
			return err
		}
		result = make([]ZSetMember, 0, len(memberScores))
		for member, score := range memberScores {
			result = append(result, ZSetMember{Member: member, Score: score})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(result, func(a, b ZSetMember) int {
		if c := cmp.Compare(a.Score, b.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.Member, b.Member)
	})
	return result, nil
}

// ZInterCard 实现 Redis ZINTERCARD 命令（Redis 7.0+）
func (s *BotreonStore) ZInterCard(keys []string, limit int64) (int64, error) {
	var count int64
	err := s.db.View(func(txn *badger.Txn) error {
		if len(keys) == 0 {
			return nil
		}
		for _, key := range keys {
			if _, err := s.zsetReadableInTxn(txn, key); err != nil {
				return err
			}
		}
		readable0, _ := s.zsetReadableInTxn(txn, keys[0])
		if !readable0 {
			return nil
		}
		firstMembers, err := s.zReadZSetMembersInTxn(txn, keys[0])
		if err != nil {
			return err
		}
		for _, member := range firstMembers {
			inAll := true
			for i := 1; i < len(keys); i++ {
				memberScoreKey := sortedSetKeyMember(keys[i], member.Member)
				_, err := txn.Get([]byte(memberScoreKey))
				if errors.Is(err, badger.ErrKeyNotFound) {
					inAll = false
					break
				}
				if err != nil {
					return err
				}
			}
			if inAll {
				count++
				if limit > 0 && count >= limit {
					return nil
				}
			}
		}
		return nil
	})
	return count, err
}

// ZUnion 实现 Redis ZUNION 命令（Redis 7.0+）
func (s *BotreonStore) ZUnion(keys []string, weights []float64, aggregate string) ([]ZSetMember, error) {
	result := []ZSetMember{}
	err := s.db.View(func(txn *badger.Txn) error {
		memberScores, err := s.zUnionScoresInTxn(
			txn,
			keys,
			weights,
			aggregate,
		)
		if err != nil {
			return err
		}
		result = make([]ZSetMember, 0, len(memberScores))
		for member, score := range memberScores {
			result = append(result, ZSetMember{Member: member, Score: score})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(result, func(a, b ZSetMember) int {
		if c := cmp.Compare(a.Score, b.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.Member, b.Member)
	})
	return result, nil
}

// ZDiff returns the difference of the first sorted set with all subsequent ones.
func (s *BotreonStore) ZDiff(keys []string) ([]ZSetMember, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	result := []ZSetMember{}
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		result, err = s.zDiffMembersInTxn(txn, keys)
		return err
	})
	return result, err
}

// ZRangeStoreOptions holds parameters for ZRangeStore (ZRANGESTORE command).
type ZRangeStoreOptions struct {
	DstKey       string
	SrcKey       string
	Min          string
	Max          string
	ByScore      bool
	ByLex        bool
	Rev          bool
	LimitOffset  int64
	LimitCount   int64
	MinScore     float64
	MaxScore     float64
	MinExclusive bool
	MaxExclusive bool
}

// ZRangeStore implements ZRANGESTORE atomically: selects members from SrcKey
// and replaces DstKey in one update transaction. Semantics match Redis:
//   - default (rank): Min/Max are integer ranks; with Rev they address the
//     reversed (highest-first) ordering.
//   - BYSCORE: Min/Max are score bounds (supports "(x"); with Rev the caller
//     passes max then min, like ZREVRANGEBYSCORE.
//   - BYLEX: Min/Max are lex bounds; scores of the selected members are
//     preserved (equal-score sets as Redis requires for BYLEX); with Rev the
//     caller passes max then min.
//   - LIMIT offset count only with BYSCORE/BYLEX; offset<0 or count==0 yield
//     nothing; count<0 means all.
//   - Wrong type source returns ErrWrongType and leaves destination intact.
func (s *BotreonStore) ZRangeStore(opts ZRangeStoreOptions) (int64, error) {
	unlock := s.keyLockMgr.LockMulti([]string{opts.DstKey, opts.SrcKey})
	defer unlock()
	var count int64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		count = 0
		readable, err := s.zsetReadableInTxn(txn, opts.SrcKey)
		if err != nil {
			return err
		}
		var members []ZSetMember
		if readable {
			switch {
			case opts.ByLex:
				if err := ValidateLexBound(opts.Min); err != nil {
					return err
				}
				if err := ValidateLexBound(opts.Max); err != nil {
					return err
				}
				all, rErr := s.zReadZSetMembersInTxn(txn, opts.SrcKey)
				if rErr != nil {
					return rErr
				}
				min, max := opts.Min, opts.Max
				if opts.Rev {
					min, max = opts.Max, opts.Min
				}
				for _, m := range all {
					if memberInLexRange(m.Member, min, max) {
						members = append(members, m)
					}
				}
				if opts.Rev {
					// Apply LIMIT in the reversed (high-to-low) order, like Redis.
					slices.Reverse(members)
				}
				members = applyLexOffsetCountMembers(members, int(opts.LimitOffset), int(opts.LimitCount))
			case opts.ByScore:
				all, rErr := s.zRangeMembersByScoreInTxn(zRangeMembersByScoreInTxnOptions{
					Txn:          txn,
					ZSetName:     opts.SrcKey,
					MinScore:     opts.MinScore,
					MaxScore:     opts.MaxScore,
					MinExclusive: opts.MinExclusive,
					MaxExclusive: opts.MaxExclusive,
				})
				if rErr != nil {
					return rErr
				}
				if opts.Rev {
					slices.Reverse(all)
				}
				members = applyZSetScoreOffsetCount(all, int(opts.LimitOffset), int(opts.LimitCount))
			default:
				start, sErr := strconv.ParseInt(opts.Min, 10, 64)
				if sErr != nil {
					return sErr
				}
				stop, sErr := strconv.ParseInt(opts.Max, 10, 64)
				if sErr != nil {
					return sErr
				}
				var rankMembers []ZSetMember
				if opts.Rev {
					rankMembers, err = zRevRangeMembersByRankInTxn(txn, opts.SrcKey, start, stop)
				} else {
					rankMembers, err = zRangeMembersByRankInTxn(txn, opts.SrcKey, start, stop)
				}
				if err != nil {
					return err
				}
				members = applyRankOffsetCount(rankMembers, int(opts.LimitOffset), int(opts.LimitCount))
			}
		}
		if err := s.zSetDelInTxn(txn, opts.DstKey); err != nil {
			return err
		}
		count = int64(len(members))
		if len(members) == 0 {
			return nil
		}
		_, err = s.zAddMembersInTxn(txn, opts.DstKey, members)
		return err
	}, 20, func() []byte {
		// Replay as canonical ZRANGESTORE with explicit bounds preserved.
		args := [][]byte{[]byte("ZRANGESTORE"), []byte(opts.DstKey), []byte(opts.SrcKey), []byte(opts.Min), []byte(opts.Max)}
		if opts.ByScore {
			args = append(args, []byte("BYSCORE"))
		}
		if opts.ByLex {
			args = append(args, []byte("BYLEX"))
		}
		if opts.Rev {
			args = append(args, []byte("REV"))
		}
		if opts.LimitOffset != 0 || opts.LimitCount != -1 {
			args = append(args, []byte("LIMIT"),
				[]byte(strconv.FormatInt(opts.LimitOffset, 10)),
				[]byte(strconv.FormatInt(opts.LimitCount, 10)))
		}
		return encodePropagateCommand(args...)
	}())
	s.markZSetDirty(opts.DstKey)
	return count, err
}

func applyLexOffsetCountMembers(items []ZSetMember, offset, count int) []ZSetMember {
	if offset < 0 || count == 0 || offset >= len(items) {
		return nil
	}
	items = items[offset:]
	if count > 0 && count < len(items) {
		items = items[:count]
	}
	return items
}

func applyRankOffsetCount(items []ZSetMember, offset, count int) []ZSetMember {
	if offset < 0 || count == 0 || offset >= len(items) {
		return nil
	}
	items = items[offset:]
	if count > 0 && count < len(items) {
		items = items[:count]
	}
	return items
}
