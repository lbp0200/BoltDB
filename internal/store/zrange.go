package store

import (
	"errors"
	"slices"

	"github.com/dgraph-io/badger/v4"
	"github.com/lbp0200/BoltDB/internal/logger"
)

// zRangeMembersByScoreInTxnOptions holds parameters for zRangeMembersByScoreInTxn.
type zRangeMembersByScoreInTxnOptions struct {
	Txn          *badger.Txn
	ZSetName     string
	MinScore     float64
	MaxScore     float64
	MinExclusive bool
	MaxExclusive bool
}

// zRangeMembersByScoreInTxn returns members with scores in the inclusive score range.
func (s *BotreonStore) zRangeMembersByScoreInTxn(options zRangeMembersByScoreInTxnOptions) ([]ZSetMember, error) {
	txn := options.Txn
	zSetName := options.ZSetName
	minScore := options.MinScore
	maxScore := options.MaxScore
	minExclusive := options.MinExclusive
	maxExclusive := options.MaxExclusive
	if err := s.checkKeyTypeOrAbsent(txn, zSetName); err != nil {
		return nil, err
	}
	prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(zSetName+sortedSetIndex))
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false

	it := txn.NewIterator(opts)
	defer it.Close()

	startKey := zsetIndexSeekKey(prefix, minScore)
	results := []ZSetMember{}
	for it.Seek(startKey); it.ValidForPrefix(prefix); it.Next() {
		score, member, _, ok := parseZSetIndexKey(it.Item().Key(), prefix)
		if !ok {
			continue
		}
		if maxExclusive {
			if score >= maxScore {
				break
			}
		} else if score > maxScore {
			break
		}
		if minExclusive && score <= minScore {
			continue
		}
		results = append(results, ZSetMember{Member: member, Score: score})
	}
	return results, nil
}

// applyZSetScoreOffsetCount implements Redis LIMIT offset count semantics:
// negative offset yields nothing, count == 0 yields nothing, count < 0 means
// "all remaining".
func applyZSetScoreOffsetCount(members []ZSetMember, offset, count int) []ZSetMember {
	if offset < 0 || count == 0 {
		return nil
	}
	if offset >= len(members) {
		return nil
	}
	members = members[offset:]
	if count > 0 && count < len(members) {
		members = members[:count]
	}
	return members
}

// ZRangeByScoreOptions holds parameters for ZRangeByScore.
type ZRangeByScoreOptions struct {
	ZSetName     string
	MinScore     float64
	MaxScore     float64
	Offset       int
	Count        int
	MinExclusive bool
	MaxExclusive bool
}

// ZRangeByScore 获取分数范围内的成员
func (s *BotreonStore) ZRangeByScore(opts ZRangeByScoreOptions) ([]ZSetMember, error) {
	zSetName := opts.ZSetName
	minScore := opts.MinScore
	maxScore := opts.MaxScore
	offset := opts.Offset
	count := opts.Count
	minExclusive := opts.MinExclusive
	maxExclusive := opts.MaxExclusive
	results := []ZSetMember{}
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		members, err := s.zRangeMembersByScoreInTxn(zRangeMembersByScoreInTxnOptions{
			Txn:          txn,
			ZSetName:     zSetName,
			MinScore:     minScore,
			MaxScore:     maxScore,
			MinExclusive: minExclusive,
			MaxExclusive: maxExclusive,
		})
		if err != nil {
			return err
		}
		results = applyZSetScoreOffsetCount(members, offset, count)
		logger.Logger.Debug().
			Int("members_count", len(results)).
			Str("zset_name", zSetName).
			Msg("ZRangeByScore: Retrieved members")
		return nil
	})
	return results, err
}

// normalizeRankRange normalizes negative start/stop and validates range.
func normalizeRankRange(totalCount, start, stop int64) (int64, int64, bool) {
	if start < 0 {
		start = totalCount + start
	}
	if stop < 0 {
		stop = totalCount + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= totalCount {
		stop = totalCount - 1
	}
	if start > stop || totalCount == 0 {
		return 0, 0, false
	}
	return start, stop, true
}

// zRangeMembersByRankInTxn returns members with scores in the inclusive rank range.
func zRangeMembersByRankInTxn(txn *badger.Txn, zSetName string, start, stop int64) ([]ZSetMember, error) {
	metaKey := sortedSetKeyMeta(zSetName)
	item, err := txn.Get(metaKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var meta ZSetsMetaValue
	err = item.Value(func(val []byte) error {
		meta, err = decodeMeta(val)
		return err
	})
	if err != nil {
		return nil, err
	}

	start, stop, ok := normalizeRankRange(meta.Card, start, stop)
	if !ok {
		return nil, nil
	}

	prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(zSetName+sortedSetIndex))
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false

	it := txn.NewIterator(opts)
	defer it.Close()

	results := []ZSetMember{}
	currentIndex := int64(0)
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		if currentIndex < start {
			currentIndex++
			continue
		}
		if currentIndex > stop {
			break
		}
		score, member, _, memberOK := parseZSetIndexKey(it.Item().Key(), prefix)
		if !memberOK {
			currentIndex++
			continue
		}
		results = append(results, ZSetMember{Member: member, Score: score})
		currentIndex++
	}
	return results, nil
}

// zRevRangeMembersByRankInTxn returns members highest-score-first for reverse rank range.
func zRevRangeMembersByRankInTxn(txn *badger.Txn, zSetName string, revStart, revStop int64) ([]ZSetMember, error) {
	metaKey := sortedSetKeyMeta(zSetName)
	item, err := txn.Get(metaKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var meta ZSetsMetaValue
	err = item.Value(func(val []byte) error {
		meta, err = decodeMeta(val)
		return err
	})
	if err != nil {
		return nil, err
	}

	revStart, revStop, ok := normalizeRankRange(meta.Card, revStart, revStop)
	if !ok {
		return nil, nil
	}

	forwardStart := meta.Card - 1 - revStop
	forwardStop := meta.Card - 1 - revStart
	members, err := zRangeMembersByRankInTxn(
		txn,
		zSetName,
		forwardStart,
		forwardStop,
	)
	if err != nil {
		return nil, err
	}
	for i, j := 0, len(members)-1; i < j; i, j = i+1, j-1 {
		members[i], members[j] = members[j], members[i]
	}
	return members, nil
}

// ZRange 获取指定排名范围的成员
func (s *BotreonStore) ZRange(zSetName string, start, stop int64) ([]*ZSetMember, error) {
	members := []ZSetMember{}
	err := s.db.View(func(txn *badger.Txn) error {
		if err := s.checkKeyTypeOrAbsent(txn, zSetName); err != nil {
			return err
		}
		var err error
		members, err = zRangeMembersByRankInTxn(
			txn,
			zSetName,
			start,
			stop,
		)
		if err != nil {
			logger.Logger.Error().Err(err).Str("zset_name", zSetName).Msg("ZRange: Failed to read members")
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	results := make([]*ZSetMember, len(members))
	for i := range members {
		m := members[i]
		results[i] = &ZSetMember{Member: m.Member, Score: m.Score}
	}
	return results, nil
}

// ZRevRange 实现 Redis ZREVRANGE 命令
func (s *BotreonStore) ZRevRange(zSetName string, start, stop int64) ([]*ZSetMember, error) {
	members := []ZSetMember{}
	err := s.db.View(func(txn *badger.Txn) error {
		if err := s.checkKeyTypeOrAbsent(txn, zSetName); err != nil {
			return err
		}
		var err error
		members, err = zRevRangeMembersByRankInTxn(
			txn,
			zSetName,
			start,
			stop,
		)
		return err
	})
	if err != nil {
		return nil, err
	}
	results := make([]*ZSetMember, len(members))
	for i := range members {
		m := members[i]
		results[i] = &ZSetMember{Member: m.Member, Score: m.Score}
	}
	return results, nil
}

// ZRevRangeByScoreOptions holds parameters for ZRevRangeByScore.
type ZRevRangeByScoreOptions struct {
	ZSetName     string
	MaxScore     float64
	MinScore     float64
	Offset       int
	Count        int
	MinExclusive bool
	MaxExclusive bool
}

// ZRevRangeByScore 实现 Redis ZREVRANGEBYSCORE 命令
func (s *BotreonStore) ZRevRangeByScore(opts ZRevRangeByScoreOptions) ([]ZSetMember, error) {
	zSetName := opts.ZSetName
	maxScore := opts.MaxScore
	minScore := opts.MinScore
	offset := opts.Offset
	count := opts.Count
	minExclusive := opts.MinExclusive
	maxExclusive := opts.MaxExclusive
	results := []ZSetMember{}
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		members, err := s.zRangeMembersByScoreInTxn(zRangeMembersByScoreInTxnOptions{
			Txn:          txn,
			ZSetName:     zSetName,
			MinScore:     minScore,
			MaxScore:     maxScore,
			MinExclusive: minExclusive,
			MaxExclusive: maxExclusive,
		})
		if err != nil {
			return err
		}
		for _, member := range slices.Backward(members) {
			results = append(results, member)
		}
		results = applyZSetScoreOffsetCount(results, offset, count)
		return nil
	})
	return results, err
}
