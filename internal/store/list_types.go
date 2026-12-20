package store

import (
	"errors"
	"strconv"
	"strings"

	"github.com/dgraph-io/badger/v4"
	"github.com/lbp0200/BoltDB/internal/helper"
	"uuid"
)

// ListNode 结构体定义了链表节点的结构
type ListNode struct {
	ID    string
	Value []byte
	Prev  string
	Next  string
}

// listNamespace 是长度定界 list 键空间的前缀：LIST|<len(key)>|<key>|<suffix>。
// <key> 可包含冒号等任意字节（LS-06：旧扁平前缀 LIST:<key>: 会被 DEL/RENAME/
// 前缀删除误伤嵌套兄弟键，且字段名与元数据后缀有歧义）。不做旧格式历史迁移。
const listNamespace = "LIST|"

// listRoot 生成列表键的根前缀（含尾部分隔符）。
func listRoot(key string) string {
	return listNamespace + strconv.Itoa(len(key)) + "|" + key + "|"
}

// listDataPrefixBytes 返回列表全部存储键（meta+节点）的前缀，用于前缀删除/遍历。
// 长度定界——嵌套键（如 a 与 a:1）的根互不为前缀。
func listDataPrefixBytes(key string) []byte {
	return []byte(listRoot(key))
}

// ListRootOf 导出列表数据根前缀（供 replication/RDB 使用）。
func ListRootOf(key string) []byte {
	return []byte(listRoot(key))
}

// ListCountKeyOf 导出长度锚键（键级 TTL 唯一挂点，存活判定的 value key）。
func ListCountKeyOf(key string) []byte {
	return []byte(listRoot(key) + "length")
}

// listKey 生成存储在 Badger 中的键（根前缀 + 后缀拼接）。
func (s *BotreonStore) listKey(key string, parts ...string) string {
	return listRoot(key) + strings.Join(parts, ":")
}

// listLength 获取链表的长度（带判活：length 锚过期即视为 0）
func (s *BotreonStore) listLength(key string) (uint64, error) {
	var length uint64
	errView := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeList)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			length = 0
			return nil
		}
		n, err := s.listLiveLengthInTxn(txn, key)
		if err != nil {
			return err
		}
		length = n
		return nil
	})
	return length, errView
}

// listLiveLengthInTxn 读取活列表的长度（length 锚存在的前提下）。
func (s *BotreonStore) listLiveLengthInTxn(txn *badger.Txn, key string) (uint64, error) {
	lengthItem, err := txn.Get([]byte(s.listKey(key, "length")))
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return 0, nil
		}
		return 0, err
	}
	lengthVal, err := lengthItem.ValueCopy(nil)
	if err != nil {
		return 0, err
	}
	return helper.BytesToUint64(lengthVal), nil
}

// listAliveInTxn 报告 key 是否为活列表（TYPE_ 记录 list 且 length 锚未过期）。
// 活但类型不符返回 ErrWrongType；死键返回 (false, nil)（LS-07b：TYPE_ 可长于锚）。
func (s *BotreonStore) listAliveInTxn(txn *badger.Txn, key string) (bool, error) {
	return s.checkLiveKeyType(txn, key, KeyTypeList)
}

// listWriteCheckInTxn 是所有 list 写路径的统一入口（LS-07a/07b/08）：
//   - 活的非 list 键 → ErrWrongType（在事务内复查，顺带修 TOCTOU LS-22）
//   - 死键（TYPE_ 在但 value key 过期/缺失，或锚缺失）→ 清扫残留后按新表处理
//   - 无 TYPE_ → 全新键（TYPE_ 由 listUpdateMeta 在实际写入时补写）
//
// 返回当前长度（清扫后为 0）。
func (s *BotreonStore) listWriteCheckInTxn(txn *badger.Txn, key string) (uint64, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return 0, err
	}
	if !alive {
		if keyType != "" {
			// 死键（过期/弹空残留）：清扫任意陈旧数据与 TYPE_。
			if err := purgeContainerDataInTxn(txn, s, key, keyType); err != nil {
				return 0, err
			}
			if err := txn.Delete(TypeOfKeyGet(key)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
				return 0, err
			}
		}
		return 0, nil
	}
	if keyType != KeyTypeList {
		return 0, ErrWrongType
	}
	length, err := s.listLiveLengthInTxn(txn, key)
	if err != nil {
		return 0, err
	}
	if length == 0 {
		// 锚键在但内容长度 0（历史残留）：清扫后重建。
		if err := purgeContainerDataInTxn(txn, s, key, KeyTypeList); err != nil {
			return 0, err
		}
		if err := txn.Delete(TypeOfKeyGet(key)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
			return 0, err
		}
		return 0, nil
	}
	return length, nil
}

// deleteListMetaInTxn 删除列表元数据与 TYPE_（弹空/过期清扫的收尾）。
func (s *BotreonStore) deleteListMetaInTxn(txn *badger.Txn, key string) error {
	for _, metaKey := range []string{"length", "start", "end"} {
		if err := txn.Delete([]byte(s.listKey(key, metaKey))); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
	}
	return txn.Delete(TypeOfKeyGet(key))
}

func (s *BotreonStore) listGetMetaTxn(txn *badger.Txn, keyRedis string) (length uint64, start, end string, err error) {
	lengthItem, errGet := txn.Get([]byte(s.listKey(keyRedis, "length")))
	if errGet != nil {
		if errors.Is(errGet, badger.ErrKeyNotFound) {
			length = 0
			start = ""
			end = ""
			return
		}
		err = errGet
		return
	}
	lengthVal, errValueCopy := lengthItem.ValueCopy(nil)
	if errValueCopy != nil {
		err = errValueCopy
		return
	}
	length = helper.BytesToUint64(lengthVal)

	startItem, errStart := txn.Get([]byte(s.listKey(keyRedis, "start")))
	if errStart != nil {
		if !errors.Is(errStart, badger.ErrKeyNotFound) {
			err = errStart
			return
		}
	} else {
		startVal, errValueCopy := startItem.ValueCopy(nil)
		if errValueCopy != nil {
			err = errValueCopy
			return
		}
		start = string(startVal)
	}

	endItem, errEnd := txn.Get([]byte(s.listKey(keyRedis, "end")))
	if errEnd != nil {
		if !errors.Is(errEnd, badger.ErrKeyNotFound) {
			err = errEnd
			return
		}
	} else {
		endVal, errValueCopy := endItem.ValueCopy(nil)
		if errValueCopy != nil {
			err = errValueCopy
			return
		}
		end = string(endVal)
	}
	return
}

// listUpdateMetaOptions holds parameters for listUpdateMeta.
type listUpdateMetaOptions struct {
	Txn    *badger.Txn
	Key    string
	Length uint64
	Start  string
	End    string
}

// listUpdateMeta 写入三元 meta 并维护环形不变量（LS-01/02 根因修复）：
// 调用点保证节点已先建/先链——这里统一补 start.prev=end、end.next=start，
// 使双向链表始终保持环形（head.prev=tail、tail.next=head）。
// length==0 时删除 meta 与 TYPE_（LS-07a：弹空即删键，对齐 Redis）。
func (s *BotreonStore) listUpdateMeta(opts listUpdateMetaOptions) error {
	txn := opts.Txn
	key := opts.Key
	if opts.Length == 0 {
		return s.deleteListMetaInTxn(txn, key)
	}
	// TYPE_ 与 meta 同步落盘：活列表必有 TYPE_=LIST（keyIsAliveInTxn 判活依据）。
	if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeList)); err != nil {
		return err
	}
	if err := setEntryPreserveTTL(txn, []byte(s.listKey(key, "length")), helper.Uint64ToBytes(opts.Length)); err != nil {
		return err
	}
	if err := txn.Set([]byte(s.listKey(key, "start")), []byte(opts.Start)); err != nil {
		return err
	}
	if err := txn.Set([]byte(s.listKey(key, "end")), []byte(opts.End)); err != nil {
		return err
	}
	// 环形收口：end.next=start 且 start.prev=end（单节点即自环）。
	return s.linkNodes(txn, key, opts.End, opts.Start)
}

func (s *BotreonStore) createNode(txn *badger.Txn, key string, value []byte) (string, error) {
	nodeID := uuid.New().String()
	nodeKey := s.listKey(key, nodeID)
	if err := txn.Set([]byte(nodeKey), value); err != nil {
		return "", err
	}
	return nodeID, nil
}

func (s *BotreonStore) linkNodes(txn *badger.Txn, key string, prevID, nextID string) error {
	if prevID != "" {
		prevNextKey := s.listKey(key, prevID, "next")
		if err := txn.Set([]byte(prevNextKey), []byte(nextID)); err != nil {
			return err
		}
	}
	if nextID != "" {
		nextPrevKey := s.listKey(key, nextID, "prev")
		return txn.Set([]byte(nextPrevKey), []byte(prevID))
	}
	return nil
}

func (s *BotreonStore) deleteNode(txn *badger.Txn, key, nodeID string) error {
	if err := txn.Delete([]byte(s.listKey(key, nodeID))); err != nil &&
		!errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}
	for _, suffix := range []string{"prev", "next"} {
		if err := txn.Delete([]byte(s.listKey(key, nodeID, suffix))); err != nil &&
			!errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
	}
	return nil
}

func (s *BotreonStore) lockListKeysOrdered(keys ...string) func() {
	// Delegate to LockMulti: it orders locks by shard index (not by key
	// name). Sorting key names was unsafe because different keys can map to
	// arbitrary shards, so two goroutines holding different key pairs could
	// acquire them in opposite shard order and deadlock (caught by
	// TestFuzzServerConcurrentStateChaos under -race).
	return s.keyLockMgr.LockMulti(keys)
}

// deleteList 删除整个列表（按链走删节点 + meta/TYPE_）。
func (s *BotreonStore) deleteList(txn *badger.Txn, key string) error {
	_, start, _, metaErr := s.listGetMetaTxn(txn, key)
	if metaErr != nil {
		return metaErr
	}
	if start != "" {
		currentNodeID := start
		visited := make(map[string]bool)
		for !visited[currentNodeID] {
			visited[currentNodeID] = true
			// 先读 next 指针再删节点（deleteNode 会一并删掉 :next 键，
			// 同事务内后续 Get 将 ErrKeyNotFound）。
			nextID := ""
			nextKey := s.listKey(key, currentNodeID, "next")
			item, err := txn.Get([]byte(nextKey))
			if err == nil {
				nextVal, valErr := item.ValueCopy(nil)
				if valErr != nil {
					return valErr
				}
				nextID = string(nextVal)
			} else if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
			if err := s.deleteNode(txn, key, currentNodeID); err != nil {
				return err
			}
			if nextID == "" || nextID == start || visited[nextID] {
				break
			}
			currentNodeID = nextID
		}
	}
	return s.deleteListMetaInTxn(txn, key)
}
