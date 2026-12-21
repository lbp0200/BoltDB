package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"sort"

	"github.com/dgraph-io/badger/v4"
)

// XInfo returns stream information.
// ST-62：key 不存在 → ErrNoSuchKey（Redis：ERR no such key）。
func (s *BotreonStore) XInfo(key string) (*StreamInfo, error) {
	var info StreamInfo

	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		metaKey := streamKey(key)
		item, err := txn.Get(metaKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return ErrNoSuchKey
		}
		if err != nil {
			return err
		}

		var meta *streamMetaData
		if err := item.Value(func(val []byte) error {
			meta, err = decodeStreamMeta(val)
			return err
		}); err != nil {
			return err
		}

		info.Length = meta.Length
		info.FirstID = formatStreamID(meta.FirstID, meta.FirstSeq)
		info.LastID = formatStreamID(meta.LastID, meta.LastSeq)
		info.MaxDeletedID = formatStreamID(meta.MaxDeletedID, meta.MaxDelSeq)
		info.EntriesAdded = meta.EntriesAdded
		info.RadixTreeKeys = 1
		info.RadixTreeNodes = 2
		if info.Length == 0 {
			info.RadixTreeKeys = 0
			info.RadixTreeNodes = 1
		}

		groups := make(map[string]*StreamGroup)
		groupsPrefix := streamGroupKey(key)
		opts := badger.DefaultIteratorOptions
		opts.Prefix = groupsPrefix
		groupIt := txn.NewIterator(opts)
		defer groupIt.Close()

		for groupIt.Seek(groupsPrefix); groupIt.ValidForPrefix(groupsPrefix); groupIt.Next() {
			groupName := string(bytes.TrimPrefix(groupIt.Item().Key(), groupsPrefix))
			groups[groupName] = &StreamGroup{
				Name:      groupName,
				Consumers: make(map[string]*StreamConsumer),
				Pending:   make(map[string]*StreamPendingEntry),
			}
		}
		info.Groups = groups

		return nil
	})

	return &info, err
}

// XInfoGroups returns information about consumer groups
func (s *BotreonStore) XInfoGroups(key string) ([]*StreamGroup, error) {
	groups := []*StreamGroup{}

	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		prefix := streamGroupKey(key)
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		hasKey := false
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			hasKey = true
			item := it.Item()
			var groupData StreamGroup
			if err := item.Value(func(val []byte) error {
				return json.Unmarshal(val, &groupData)
			}); err != nil {
				return err
			}
			groups = append(groups, &groupData)
		}
		// ST-63：key 本身不存在（无任何 group 也无 stream meta）→ no such key
		if !hasKey {
			if _, err := txn.Get(streamKey(key)); errors.Is(err, badger.ErrKeyNotFound) {
				return ErrNoSuchKey
			}
		}
		return nil
	})

	return groups, err
}

// XInfoConsumers returns information about consumers in a group.
// ST-63：组不存在 → ErrNoSuchConsumerGroup（NOGROUP 变体文案）。
// 返回按消费者名排序（稳定回复）。
func (s *BotreonStore) XInfoConsumers(key, group string) ([]*StreamConsumer, error) {
	consumers := []*StreamConsumer{}

	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		groupKey := streamGroupDataKey(key, group)
		item, err := txn.Get(groupKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return &ErrNoSuchConsumerGroup{Key: key, Group: group}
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

		for _, c := range groupData.Consumers {
			cc := *c
			consumers = append(consumers, &cc)
		}
		sort.Slice(consumers, func(i, j int) bool { return consumers[i].Name < consumers[j].Name })
		return nil
	})

	return consumers, err
}

// XInfoConsumersWithPending 返回消费者列表（按名排序）及每个消费者的 PEL 条数。
func (s *BotreonStore) XInfoConsumersWithPending(
	key, group string,
) ([]*StreamConsumer, map[string]int64, error) {
	consumers := []*StreamConsumer{}
	pending := map[string]int64{}

	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		groupKey := streamGroupDataKey(key, group)
		item, err := txn.Get(groupKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return &ErrNoSuchConsumerGroup{Key: key, Group: group}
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

		for _, c := range groupData.Consumers {
			cc := *c
			consumers = append(consumers, &cc)
			pending[c.Name] = 0
		}
		for _, p := range groupData.Pending {
			pending[p.Consumer]++
		}
		sort.Slice(consumers, func(i, j int) bool { return consumers[i].Name < consumers[j].Name })
		return nil
	})

	return consumers, pending, err
}

// GetStreamEntry retrieves a specific entry from a stream
func (s *BotreonStore) GetStreamEntry(key, id string) (*StreamEntry, error) {
	var entry *StreamEntry

	err := s.db.View(func(txn *badger.Txn) error {
		if err := checkKeyType(txn, key, KeyTypeStream); err != nil {
			return err
		}
		ts, seq, parseErr := parseStreamID(id)
		if parseErr != nil {
			return parseErr
		}
		item, err := txn.Get(streamDataKey(key, ts, seq))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return errors.New("ERR no such entry")
		}
		if err != nil {
			return err
		}

		fields, order, values, err := readStreamEntryFields(item)
		if err != nil {
			return err
		}

		entry = &StreamEntry{
			ID:          id,
			Fields:      fields,
			FieldOrder:  order,
			FieldValues: values,
			Timestamp:   ts,
			Sequence:    seq,
		}
		return nil
	})

	return entry, err
}
