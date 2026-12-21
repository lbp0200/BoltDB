package store

import (
	"encoding/json"
	"errors"
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

// XAutoClaimOptions contains options for XAUTOCLAIM
type XAutoClaimOptions struct {
	Count      int64
	JustID     bool
	IdleMS     int64 // 认领后 LastDelivery = now-IdleMS（XAUTOCLAIM IDLE）
	TimeMS     int64 // 认领后 LastDelivery = TimeMS（XAUTOCLAIM TIME）
	RetryCount int64 // 认领后 DeliveryCount = RetryCount（XAUTOCLAIM RETRYCOUNT）
}

// XAutoClaimResult contains the result of XAUTOCLAIM
type XAutoClaimResult struct {
	// NextID：下一次扫描起点（Redis 语义：耗尽时 "0-0"；COUNT 截断时
	// 为已返回的最后一条的下一个候选——即最后一个被处理的条目 ID）
	NextID     string
	ClaimedIDs []string
	Messages   []StreamEntry
	// DeletedIDs：PEL 中对应条目已被 XDEL 的 ID（第三元素，Redis 7.0+）
	DeletedIDs []string
}

// XAutoClaim automatically claims pending messages.
// ST-43/44/45/46/47：有序扫描（ID 升序）、start 包含（>=）、3 元素回复、
// deleted 条目清单、游标语义。FORCE 选项不属于 Redis XAUTOCLAIM（ST-48 移除）。
func (s *BotreonStore) XAutoClaim(
	key, group, consumer string,
	minIdleTime int64,
	start string,
	opts XAutoClaimOptions,
) (*XAutoClaimResult, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var result XAutoClaimResult

	err := s.retryUpdate(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		groupKey := streamGroupDataKey(key, group)
		item, err := txn.Get(groupKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return &ErrNOGroup{Key: key, Group: group}
		}
		if err != nil {
			return err
		}

		var groupData *StreamGroup
		if err := item.Value(func(val []byte) error {
			return json.Unmarshal(val, &groupData)
		}); err != nil {
			return err
		}

		now := nowMS()
		lastDelivery := now
		if opts.IdleMS > 0 {
			lastDelivery = now - opts.IdleMS
		}
		if opts.TimeMS > 0 {
			lastDelivery = opts.TimeMS
		}
		touchStreamConsumer(groupData, consumer, now, false)

		startTS, startSeq, err := parseStreamID(start)
		if err != nil {
			return err
		}

		// 有序扫描 PEL（ID 升序，ST-44）
		pelIDs := make([]string, 0, len(groupData.Pending))
		for id := range groupData.Pending {
			pelIDs = append(pelIDs, id)
		}
		sortStreamIDs(pelIDs)

		limit := opts.Count
		if limit <= 0 {
			limit = 100 // Redis 默认 COUNT 100
		}

		result.ClaimedIDs = []string{}
		result.Messages = []StreamEntry{}
		result.DeletedIDs = []string{}

		claimedCount := int64(0)
		for _, id := range pelIDs {
			ts, seq, _ := parseStreamID(id)
			if ts < startTS || (ts == startTS && seq < startSeq) {
				continue
			}
			p := groupData.Pending[id]

			// 条目已被 XDEL：从 PEL 移除并记入 deleted 清单（ST-46）
			entryItem, gerr := txn.Get(streamDataKey(key, ts, seq))
			if gerr != nil {
				if errors.Is(gerr, badger.ErrKeyNotFound) {
					delete(groupData.Pending, id)
					result.DeletedIDs = append(result.DeletedIDs, id)
					continue
				}
				return gerr
			}

			if minIdleTime > 0 {
				idle := now - p.LastDelivery
				if idle < minIdleTime {
					continue
				}
			}

			// 认领
			p.Consumer = consumer
			p.LastDelivery = lastDelivery
			if opts.RetryCount > 0 {
				p.DeliveryCount = opts.RetryCount
			} else {
				p.DeliveryCount++
			}
			result.ClaimedIDs = append(result.ClaimedIDs, id)

			fields, order, values, ferr := readStreamEntryFields(entryItem)
			if ferr != nil {
				return ferr
			}
			result.Messages = append(result.Messages, StreamEntry{
				ID:          id,
				Fields:      fields,
				FieldOrder:  order,
				FieldValues: values,
				Timestamp:   ts,
				Sequence:    seq,
			})

			claimedCount++
			if claimedCount >= limit {
				// 游标 = 下一个未处理的候选（Redis 语义）
				result.NextID = "0-0"
				for idx, nid := range pelIDs {
					if nid == id && idx+1 < len(pelIDs) {
						result.NextID = pelIDs[idx+1]
					}
				}
				break
			}
		}

		if len(result.ClaimedIDs) > 0 {
			touchStreamConsumer(groupData, consumer, now, true)
		}

		if result.NextID == "" {
			result.NextID = "0-0"
		}

		data, err := json.Marshal(groupData)
		if err != nil {
			return err
		}
		return txn.Set(groupKey, data)
	}, 30, xautoclaimPropagateArgs(
		key,
		group,
		consumer,
		minIdleTime,
		start,
		opts,
	))

	return &result, err
}

// xautoclaimPropagateArgs builds the D4 full-replay XAUTOCLAIM command.
func xautoclaimPropagateArgs(
	key,
	group,
	consumer string,
	minIdleTime int64,
	start string,
	opts XAutoClaimOptions,
) []byte {
	args := make([][]byte, 0, 7+4)
	args = append(
		args,
		[]byte("XAUTOCLAIM"),
		[]byte(key),
		[]byte(group),
		[]byte(consumer),
		[]byte(strconv.FormatInt(minIdleTime, 10)),
		[]byte(start),
	)
	if opts.Count > 0 {
		args = append(args, []byte("COUNT"), []byte(strconv.FormatInt(opts.Count, 10)))
	}
	if opts.JustID {
		args = append(args, []byte("JUSTID"))
	}
	if opts.IdleMS > 0 {
		args = append(args, []byte("IDLE"), []byte(strconv.FormatInt(opts.IdleMS, 10)))
	}
	if opts.TimeMS > 0 {
		args = append(args, []byte("TIME"), []byte(strconv.FormatInt(opts.TimeMS, 10)))
	}
	if opts.RetryCount > 0 {
		args = append(args, []byte("RETRYCOUNT"), []byte(strconv.FormatInt(opts.RetryCount, 10)))
	}
	return encodePropagateCommand(args...)
}
