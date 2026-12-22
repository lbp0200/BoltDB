package store

import (
	"errors"
	"fmt"
	"strings"
)

// MigrateItem 是单个源键的一致快照。TTLMillis 为 0 表示永不过期。
type MigrateItem struct {
	Key       string
	Payload   []byte
	TTLMillis int64
}

// MigrateKeys 在同一组 key 写锁内完成 DUMP/PTTL、目标 RESTORE 回调与源键删除。
// 所有目标键恢复成功后才删除源键；copyKeys 为 true 时保留源键。
// 返回 migrated 表示目标已确认的键，deleted 表示源端实际删除并已写 REPLLOG 的键。
// 即使源端删除中途失败，调用方也必须对 deleted 触发复制排水。
func (s *BotreonStore) MigrateKeys(
	keys []string,
	copyKeys bool,
	restore func(MigrateItem) error,
) (migrated []string, deleted []string, err error) {
	if restore == nil {
		return nil, nil, errors.New("nil migrate restore callback")
	}
	unlock := s.keyLockMgr.LockMulti(keys)
	defer unlock()

	migrated = []string{}
	deleted = []string{}
	items := []MigrateItem{}
	seen := map[string]struct{}{}
	for _, key := range keys {
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		payload, dumpErr := s.Dump(key)
		if dumpErr != nil {
			if strings.Contains(dumpErr.Error(), "no such key") {
				continue
			}
			return migrated, deleted, fmt.Errorf("dump key %s: %w", key, dumpErr)
		}
		ttl, ttlErr := s.PTTL(key)
		if ttlErr != nil {
			return migrated, deleted, fmt.Errorf("PTTL key %s: %w", key, ttlErr)
		}
		if ttl == -2 {
			continue
		}
		if ttl < 0 {
			ttl = 0
		}
		items = append(items, MigrateItem{Key: key, Payload: payload, TTLMillis: ttl})
	}

	for _, item := range items {
		if err := restore(item); err != nil {
			return migrated, deleted, err
		}
		migrated = append(migrated, item.Key)
	}
	if copyKeys {
		return migrated, deleted, nil
	}
	for _, item := range items {
		count, delErr := s.delLocked(item.Key)
		if delErr != nil {
			return migrated, deleted, fmt.Errorf("delete source key %s: %w", item.Key, delErr)
		}
		if count > 0 {
			deleted = append(deleted, item.Key)
		}
	}
	return migrated, deleted, nil
}
