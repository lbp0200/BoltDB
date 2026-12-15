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
		memberScores, err := zUnionScoresInTxn(
			txn,
			keys,
			weights,
			aggregate,
		)
		if err != nil {
			return err
		}
		if err := zStoreReplaceFromScores(txn, destination, memberScores); err != nil {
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
			return zSetDelInTxn(txn, destination)
		}
		memberScores, err := zInterScoresInTxn(
			txn,
			keys,
			weights,
			aggregate,
		)
		if err != nil {
			return err
		}
		if err := zStoreReplaceFromScores(txn, destination, memberScores); err != nil {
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
			return zSetDelInTxn(txn, destination)
		}
		members, err := zDiffMembersInTxn(txn, keys)
		if err != nil {
			return err
		}
		if err := zStoreReplaceFromMembers(txn, destination, members); err != nil {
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
		memberScores, err := zInterScoresInTxn(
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
		firstMembers, err := zReadZSetMembersInTxn(txn, keys[0])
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
		memberScores, err := zUnionScoresInTxn(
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
		result, err = zDiffMembersInTxn(txn, keys)
		return err
	})
	return result, err
}
