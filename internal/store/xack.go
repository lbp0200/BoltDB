package store

import (
	"encoding/json"
	"errors"
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

// XAck acknowledges messages in a stream
func (s *BotreonStore) XAck(key, group string, ids ...string) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var acknowledged int64

	err := s.retryUpdate(func(txn *badger.Txn) error {
		groupKey := streamGroupDataKey(key, group)
		item, err := txn.Get(groupKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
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

		for _, id := range ids {
			// ID 规范化（部分 ID "1" → "1-0"，Redis 语义）
			ts, seq, perr := parseStreamID(id)
			if perr != nil {
				continue
			}
			norm := formatStreamID(ts, seq)
			if _, exists := groupData.Pending[norm]; exists {
				delete(groupData.Pending, norm)
				acknowledged++
			}
		}

		data, err := json.Marshal(groupData)
		if err != nil {
			return err
		}
		return txn.Set(groupKey, data)
	}, 30, encodePropagateStringArgs([]byte("XACK"), append([]string{key, group}, ids...)))

	return acknowledged, err
}

// XAckDelRemoveRefs removes PEL references for an entry from ALL consumer groups
func (s *BotreonStore) XAckDelRemoveRefs(key, id string) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
		prefix := []byte(prefixStream + key + streamGroups + ":")
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		groupKeys := [][]byte{}
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			keyCopy := make([]byte, len(item.Key()))
			copy(keyCopy, item.Key())
			groupKeys = append(groupKeys, keyCopy)
		}

		for _, gk := range groupKeys {
			item, err := txn.Get(gk)
			if err != nil {
				continue
			}
			var groupData *StreamGroup
			if err := item.Value(func(val []byte) error {
				return json.Unmarshal(val, &groupData)
			}); err != nil {
				continue
			}
			if _, exists := groupData.Pending[id]; exists {
				delete(groupData.Pending, id)
				data, err := json.Marshal(groupData)
				if err != nil {
					return err
				}
				if err := txn.Set(gk, data); err != nil {
					return err
				}
			}
		}
		return nil
	}, 30, encodePropagateCommand([]byte("XACKDEL"), []byte(key), []byte(id)))
}

// XIsAckedByAllGroups checks if an entry has been acknowledged by ALL consumer groups
func (s *BotreonStore) XIsAckedByAllGroups(key, id string) (bool, error) {
	var allAcked bool
	err := s.db.View(func(txn *badger.Txn) error {
		ts, seq, perr := parseStreamID(id)
		if perr != nil {
			allAcked = true
			return nil
		}
		_, err := txn.Get(streamDataKey(key, ts, seq))
		if errors.Is(err, badger.ErrKeyNotFound) {
			allAcked = true
			return nil
		}
		if err != nil {
			return err
		}

		prefix := []byte(prefixStream + key + streamGroups + ":")
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		hasGroups := false
		allAcked = true
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			hasGroups = true
			item := it.Item()
			var groupData *StreamGroup
			if err := item.Value(func(val []byte) error {
				return json.Unmarshal(val, &groupData)
			}); err != nil {
				continue
			}
			if _, exists := groupData.Pending[id]; exists {
				allAcked = false
				return nil
			}
		}
		if !hasGroups {
			allAcked = true
		}
		return nil
	})
	return allAcked, err
}

// XNack releases pending messages back to the group's PEL
func (s *BotreonStore) XNack(key, group, consumer string, ids ...string) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var released int64

	err := s.retryUpdate(func(txn *badger.Txn) error {
		released = 0
		groupKey := streamGroupDataKey(key, group)
		item, err := txn.Get(groupKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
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

		for _, id := range ids {
			if entry, exists := groupData.Pending[id]; exists {
				entry.DeliveryCount = 0
				entry.Consumer = ""
				entry.LastDelivery = 0
				groupData.Pending[id] = entry
				released++
			}
		}

		data, err := json.Marshal(groupData)
		if err != nil {
			return err
		}
		return txn.Set(groupKey, data)
	}, 30, encodePropagateStringArgs([]byte("XNACK"), append([]string{key, group, consumer}, ids...)))

	return released, err
}

// XPending returns pending information for a group.
// ST-33：按 ID 升序返回（Redis PEL 遍历序）；
// ST-32：组不存在 → ErrNOGroup。
func (s *BotreonStore) XPending(key, group string) ([]StreamPendingEntry, error) {
	pending := []StreamPendingEntry{}

	err := s.db.View(func(txn *badger.Txn) error {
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

		ids := make([]string, 0, len(groupData.Pending))
		for id := range groupData.Pending {
			ids = append(ids, id)
		}
		sortStreamIDs(ids)
		for _, id := range ids {
			pending = append(pending, *groupData.Pending[id])
		}
		return nil
	})

	return pending, err
}

// XClaimOptions 携带 XCLAIM 的可选认领参数（Redis 语义）。
// MinIdleTime: 仅认领空闲时间 >= 该值的消息（0 = 不检查）。
// Force: 即使 id 不在 PEL 中也加入并认领（XCLAIM FORCE）。
// IdleMS: 认领后把 LastDelivery 设为 now-IdleMS（XCLAIM IDLE），0 = 用 now。
// TimeMS: 认领后把 LastDelivery 设为绝对时间戳 TimeMS（XCLAIM TIME），0 = 用 now。
// RetryCount: 认领后把 DeliveryCount 设为该值（XCLAIM RETRYCOUNT），0 = 递增。
// LastID: 认领后把组的 LastDeliveredID 设为该值（XCLAIM LASTID），空 = 不修改。
type XClaimOptions struct {
	MinIdleTime int64
	Force       bool
	IdleMS      int64
	TimeMS      int64
	RetryCount  int64
	LastID      string
}

// XClaim claims pending messages.
// 参数超过 4 个但可选参数已归入 XClaimOptions，ids 为可变参数。
func (s *BotreonStore) XClaim(key, group, consumer string, opts XClaimOptions, ids ...string) ([]string, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	claimed := []string{}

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

		for _, id := range ids {
			its, iseq, perr := parseStreamID(id)
			if perr != nil {
				return perr
			}
			// FORCE 也只对流中实际存在的条目生效（Redis 实测：不存在的 ID 被忽略）
			inStream := false
			if _, gerr := txn.Get(streamDataKey(key, its, iseq)); gerr == nil {
				inStream = true
			}
			if p, exists := groupData.Pending[id]; exists {
				if opts.MinIdleTime > 0 {
					idleTime := now - p.LastDelivery
					if idleTime < opts.MinIdleTime {
						continue
					}
				}
				p.Consumer = consumer
				p.LastDelivery = lastDelivery
				if opts.RetryCount > 0 {
					p.DeliveryCount = opts.RetryCount
				} else {
					p.DeliveryCount++
				}
				claimed = append(claimed, id)
			} else if opts.Force && inStream {
				// FORCE: 流内存在但不在 PEL —— 直接认领（不存在的 ID 忽略）
				groupData.Pending[id] = &StreamPendingEntry{
					ID:            id,
					Consumer:      consumer,
					LastDelivery:  lastDelivery,
					DeliveryCount: 1,
				}
				claimed = append(claimed, id)
			}
		}

		if len(claimed) > 0 {
			touchStreamConsumer(groupData, consumer, now, true)
		}

		// XCLAIM LASTID <id>：设置组的 last-delivered ID（Redis 语义）
		if opts.LastID != "" {
			groupData.LastDeliveredID = opts.LastID
		}

		data, err := json.Marshal(groupData)
		if err != nil {
			return err
		}
		return txn.Set(groupKey, data)
	}, 30, func() []byte {
		// D4 全重放：XCLAIM key group consumer <min-idle> id... [IDLE ms] [TIME ms]
		// [RETRYCOUNT n] [FORCE] [LASTID id]
		args := make([][]byte, 0, 5+len(ids)+4)
		args = append(
			args,
			[]byte("XCLAIM"),
			[]byte(key),
			[]byte(group),
			[]byte(consumer),
			[]byte(strconv.FormatInt(opts.MinIdleTime, 10)),
		)
		for _, id := range ids {
			args = append(args, []byte(id))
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
		if opts.Force {
			args = append(args, []byte("FORCE"))
		}
		if opts.LastID != "" {
			args = append(args, []byte("LASTID"), []byte(opts.LastID))
		}
		return encodePropagateCommand(args...)
	}())

	return claimed, err
}
