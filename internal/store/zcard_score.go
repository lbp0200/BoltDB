package store

import (
	"errors"
	"math"
	"strconv"

	"github.com/dgraph-io/badger/v4"
	"github.com/lbp0200/BoltDB/internal/logger"
)

// ZScore 获取成员分数
func (s *BotreonStore) ZScore(zSetName, member string) (float64, bool, error) {
	var score float64
	var exists bool
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		item, err := txn.Get(sortedSetKeyMember(zSetName, member))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		exists = true
		return item.Value(func(val []byte) error {
			score, _ = decodeDataValue(val)
			return nil
		})
	})
	if err != nil {
		logger.Logger.Error().Err(err).Str("member", member).Str("zset_name", zSetName).Msg("ZScore: Failed to get score")
	}
	return score, exists, err
}

// ZCard 实现 Redis ZCARD 命令
func (s *BotreonStore) ZCard(zSetName string) (int64, error) {
	if err := s.db.View(func(txn *badger.Txn) error {
		_, err := s.zsetReadableInTxn(txn, zSetName)
		return err
	}); err != nil {
		return 0, err
	}

	var card int64
	err := s.db.View(func(txn *badger.Txn) error {
		metaKey := sortedSetKeyMeta(zSetName)
		item, err := txn.Get(metaKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			card = 0
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			meta, err := decodeMeta(val)
			if err != nil {
				return err
			}
			card = meta.Card
			return nil
		})
	})
	return card, err
}

// ZCountOptions holds parameters for ZCount.
type ZCountOptions struct {
	ZSetName     string
	MinScore     float64
	MaxScore     float64
	MinExclusive bool
	MaxExclusive bool
}

// ZCount 实现 Redis ZCOUNT 命令
// minExclusive/maxExclusive 对应 Redis 的 "(value" 开区间语法。
func (s *BotreonStore) ZCount(options ZCountOptions) (int64, error) {
	zSetName := options.ZSetName
	minScore := options.MinScore
	maxScore := options.MaxScore
	minExclusive := options.MinExclusive
	maxExclusive := options.MaxExclusive
	var count int64
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		opts := badger.DefaultIteratorOptions
		prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(zSetName+sortedSetIndex))
		opts.Prefix = prefix
		opts.PrefetchValues = false

		it := txn.NewIterator(opts)
		defer it.Close()

		startKey := zsetIndexSeekKey(prefix, minScore)
		for it.Seek(startKey); it.ValidForPrefix(prefix); it.Next() {
			score, _, _, ok := parseZSetIndexKey(it.Item().Key(), prefix)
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
			count++
		}
		return nil
	})
	return count, err
}

// ZMScore 实现 Redis ZMSCORE 命令（返回分数，缺失成员为 0）。
func (s *BotreonStore) ZMScore(zSetName string, members ...string) ([]float64, error) {
	scores, _, err := s.ZMScoreEx(zSetName, members...)
	return scores, err
}

// ZMScoreEx returns scores plus per-member existence flags. Expired keys are
// treated as absent (all flags false); a live key of another type is
// ErrWrongType.
func (s *BotreonStore) ZMScoreEx(zSetName string, members ...string) ([]float64, []bool, error) {
	scores := make([]float64, len(members))
	found := make([]bool, len(members))
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		for i, member := range members {
			item, err := txn.Get(sortedSetKeyMember(zSetName, member))
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			found[i] = true
			err = item.Value(func(val []byte) error {
				scores[i], _ = decodeDataValue(val)
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	return scores, found, err
}

// ZIncrBy 实现 Redis ZINCRBY 命令
func (s *BotreonStore) ZIncrBy(zSetName, member string, increment float64) (float64, error) {
	s.keyLockMgr.Lock(zSetName)
	defer s.keyLockMgr.Unlock(zSetName)
	var newScore float64
	var addedMember bool
	err := s.retryUpdate(func(txn *badger.Txn) error {
		newScore = 0
		addedMember = false
		alive, err := s.zsetAliveInTxn(txn, zSetName)
		if err != nil {
			return err
		}
		if !alive {
			// Expired zset: purge lingering members/index so old members are
			// not resurrected by this write.
			if err := purgeExpiredZSet(txn, zSetName); err != nil {
				return err
			}
		}

		dataKey := sortedSetKeyMember(zSetName, member)
		var currentScore float64
		var dataVersion uint32
		memberExists := false

		item, err := txn.Get(dataKey)
		if err == nil {
			memberExists = true
			err = item.Value(func(val []byte) error {
				currentScore, dataVersion = decodeDataValue(val)
				return nil
			})
			if err != nil {
				return err
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		newScore = currentScore + increment
		if math.IsNaN(newScore) {
			return ErrNaNScore
		}

		metaKey := sortedSetKeyMeta(zSetName)
		var meta ZSetsMetaValue
		item, err = txn.Get(metaKey)
		if err == nil {
			err = item.Value(func(val []byte) error {
				meta, err = decodeMeta(val)
				return err
			})
			if err != nil {
				return err
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		if err := txn.Set(TypeOfKeyGet(zSetName), []byte(KeyTypeSortedSet)); err != nil {
			return err
		}

		meta.Version++
		if memberExists {
			oldIndexKey := sortedSetKeyIndex(
				zSetName,
				currentScore,
				member,
				dataVersion,
			)
			if err := txn.Delete(oldIndexKey); err != nil {
				return err
			}
		} else {
			meta.Card++
			addedMember = true
		}

		if err := txn.Set(dataKey, encodeDataValue(newScore, meta.Version)); err != nil {
			return err
		}
		newIndexKey := sortedSetKeyIndex(
			zSetName,
			newScore,
			member,
			meta.Version,
		)
		if err := txn.Set(newIndexKey, nil); err != nil {
			return err
		}

		return setEntryPreserveTTL(txn, metaKey, encodeMeta(meta))
	}, 20, encodePropagateCommand(
		[]byte("ZINCRBY"),
		[]byte(zSetName),
		[]byte(strconv.FormatFloat(
			increment,
			'f',
			-1,
			64,
		)),
		[]byte(member),
	))
	if err == nil && addedMember {
		s.notifyBlockingZPop(zSetName)
	}
	s.markZSetDirty(zSetName)
	return newScore, err
}
