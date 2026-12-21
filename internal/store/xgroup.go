package store

import (
	"encoding/json"
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// ErrNoSuchConsumerGroup 是 XGROUP/XINFO 路径的 NOGROUP 变体文案。
type ErrNoSuchConsumerGroup struct {
	Key   string
	Group string
}

func (e *ErrNoSuchConsumerGroup) Error() string {
	return "NOGROUP No such consumer group '" + e.Group + "' for key name '" + e.Key + "'"
}

// ErrBusyGroup mirrors Redis BUSYGROUP.
var ErrBusyGroup = errors.New("BUSYGROUP Consumer Group name already exists")

// ErrXGroupKeyRequired mirrors Redis XGROUP CREATE on missing key.
var ErrXGroupKeyRequired = errors.New(
	"ERR The XGROUP subcommand requires the key to exist. " +
		"Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.")

// XGroupCreate creates a consumer group.
// ST-19：key 不存在且未 MKSTREAM → 错误（不再静默建流）；
// ST-20：组已存在 → BUSYGROUP；ST-21：startID "$" 解析为当前 last id。
func (s *BotreonStore) XGroupCreate(key, group, startID string, mkStream bool) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
		metaKey := streamKey(key)
		typeKey := TypeOfKeyGet(key)

		typeItem, err := txn.Get(typeKey)
		if err == nil {
			typeVal, copyErr := typeItem.ValueCopy(nil)
			if copyErr != nil {
				return copyErr
			}
			if len(typeVal) != 0 && string(typeVal) != KeyTypeStream {
				return ErrWrongType
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		_, metaErr := txn.Get(metaKey)
		metaMissing := errors.Is(metaErr, badger.ErrKeyNotFound)
		if metaErr != nil && !metaMissing {
			return metaErr
		}
		// key 不存在（无 meta）：仅 MKSTREAM 允许创建空流
		if metaMissing && !mkStream {
			return ErrXGroupKeyRequired
		}

		groupKey := streamGroupDataKey(key, group)
		if _, err := txn.Get(groupKey); err == nil {
			return ErrBusyGroup
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		if metaMissing {
			if err := txn.Set(typeKey, []byte(KeyTypeStream)); err != nil {
				return err
			}
			if err := txn.Set(metaKey, encodeStreamMeta(&streamMetaData{})); err != nil {
				return err
			}
		}

		var resolved string
		if startID == "$" {
			meta, err := readStreamMetaTxn(txn, key)
			if err != nil {
				return err
			}
			resolved = formatStreamID(meta.LastID, meta.LastSeq)
		} else {
			pts, pseq, perr := parseStreamID(startID)
			if perr != nil {
				return perr
			}
			resolved = formatStreamID(pts, pseq)
		}

		groupData := &StreamGroup{
			Name:            group,
			LastDeliveredID: resolved,
			Consumers:       make(map[string]*StreamConsumer),
			Pending:         make(map[string]*StreamPendingEntry),
			EntriesRead:     0,
			LagKnown:        true,
		}
		data, err := json.Marshal(groupData)
		if err != nil {
			return err
		}
		return txn.Set(groupKey, data)
	}, 30, func() []byte {
		args := [][]byte{
			[]byte("XGROUP"),
			[]byte("CREATE"),
			[]byte(key),
			[]byte(group),
			[]byte(startID),
		}
		if mkStream {
			args = append(args, []byte("MKSTREAM"))
		}
		return encodePropagateCommand(args...)
	}())
}

// readStreamMetaTxn 读取 stream meta（必须存在）。
func readStreamMetaTxn(txn *badger.Txn, key string) (*streamMetaData, error) {
	item, err := txn.Get(streamKey(key))
	if err != nil {
		return nil, err
	}
	var meta *streamMetaData
	if err := item.Value(func(val []byte) error {
		var derr error
		meta, derr = decodeStreamMeta(val)
		return derr
	}); err != nil {
		return nil, err
	}
	return meta, nil
}

// XGroupCreateConsumer explicitly creates a consumer in a group.
// ST-22：组不存在 → NOGROUP 错误。
func (s *BotreonStore) XGroupCreateConsumer(key, group, consumer string) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var created int64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		created = 0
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

		if groupData.Consumers == nil {
			groupData.Consumers = make(map[string]*StreamConsumer)
		}
		if _, exists := groupData.Consumers[consumer]; !exists {
			groupData.Consumers[consumer] = &StreamConsumer{
				Name:     consumer,
				LastSeen: nowMS(),
			}
			created = 1
		}

		data, err := json.Marshal(groupData)
		if err != nil {
			return err
		}
		return txn.Set(groupKey, data)
	}, 30, encodePropagateCommand(
		[]byte("XGROUP"),
		[]byte("CREATECONSUMER"),
		[]byte(key),
		[]byte(group),
		[]byte(consumer),
	))
	return created, err
}

// XGroupDelConsumer removes a consumer from a group.
// ST-22：组不存在 → NOGROUP 错误。返回该 consumer 名下 PEL 条数（Redis 语义）。
func (s *BotreonStore) XGroupDelConsumer(key, group, consumer string) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var removed int64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		removed = 0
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

		if groupData.Pending != nil {
			for id, p := range groupData.Pending {
				if p.Consumer == consumer {
					delete(groupData.Pending, id)
					removed++
				}
			}
		}

		delete(groupData.Consumers, consumer)
		data, err := json.Marshal(groupData)
		if err != nil {
			return err
		}
		return txn.Set(groupKey, data)
	}, 30, encodePropagateCommand(
		[]byte("XGROUP"),
		[]byte("DELCONSUMER"),
		[]byte(key),
		[]byte(group),
		[]byte(consumer),
	))
	return removed, err
}

// XGroupDestroy destroys a consumer group.
// ST-23：返回是否真实删除（Redis：1 = 已删除，0 = 组不存在）。
func (s *BotreonStore) XGroupDestroy(key, group string) (bool, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var destroyed bool
	err := s.retryUpdate(func(txn *badger.Txn) error {
		destroyed = false
		groupKey := streamGroupDataKey(key, group)
		if _, err := txn.Get(groupKey); errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		} else if err != nil {
			return err
		}
		if err := txn.Delete(groupKey); err != nil {
			return err
		}
		destroyed = true
		return nil
	}, 30, encodePropagateCommand(
		[]byte("XGROUP"),
		[]byte("DESTROY"),
		[]byte(key),
		[]byte(group),
	))
	return destroyed, err
}

// XGroupSetID sets the last delivered ID for a group.
// ST-22：组不存在 → NOGROUP；"$" → 当前流 last id；显式 ID 使 lag 失效（Redis 语义）。
func (s *BotreonStore) XGroupSetID(key, group, id string) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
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

		if id == "$" {
			meta, mErr := readStreamMetaTxn(txn, key)
			if mErr != nil {
				return mErr
			}
			groupData.LastDeliveredID = formatStreamID(meta.LastID, meta.LastSeq)
			groupData.LagKnown = true
		} else {
			if _, _, pErr := parseStreamID(id); pErr != nil {
				return pErr
			}
			groupData.LastDeliveredID = id
			// 显式 SETID 后 Redis 无法确定 lag（entries-read 关系断裂）
			groupData.LagKnown = false
		}
		data, err := json.Marshal(groupData)
		if err != nil {
			return err
		}
		return txn.Set(groupKey, data)
	}, 30, encodePropagateCommand(
		[]byte("XGROUP"),
		[]byte("SETID"),
		[]byte(key),
		[]byte(group),
		[]byte(id),
	))
}

// XGroupRestore restores a full consumer group (including consumers + PEL)
// for RDB FULLRESYNC. Overwrites any existing group with the same name.
func (s *BotreonStore) XGroupRestore(key string, group *StreamGroup) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	if group == nil || group.Name == "" {
		return nil
	}
	return s.retryUpdate(func(txn *badger.Txn) error {
		metaKey := streamKey(key)
		typeKey := TypeOfKeyGet(key)

		typeItem, err := txn.Get(typeKey)
		if err == nil {
			typeVal, copyErr := typeItem.ValueCopy(nil)
			if copyErr != nil {
				return copyErr
			}
			if len(typeVal) != 0 && string(typeVal) != KeyTypeStream {
				return ErrWrongType
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		if _, err = txn.Get(metaKey); errors.Is(err, badger.ErrKeyNotFound) {
			if err := txn.Set(typeKey, []byte(KeyTypeStream)); err != nil {
				return err
			}
			if err := txn.Set(metaKey, encodeStreamMeta(&streamMetaData{})); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}

		if group.Consumers == nil {
			group.Consumers = make(map[string]*StreamConsumer)
		}
		if group.Pending == nil {
			group.Pending = make(map[string]*StreamPendingEntry)
		}
		data, err := json.Marshal(group)
		if err != nil {
			return err
		}
		return txn.Set(streamGroupDataKey(key, group.Name), data)
	}, 30)
}
