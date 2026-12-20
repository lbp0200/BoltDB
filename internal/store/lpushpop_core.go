package store

import (
	"github.com/dgraph-io/badger/v4"
)

// listPopInTxn 弹出一个元素（fromLeft=true 头部 / false 尾部），三态返回
// （LS-03：空串元素与「无元素」不再混淆——ok=false 才表示没有弹出）。
// 弹空即删键（listUpdateMeta length=0 分支）。
func (s *BotreonStore) listPopInTxn(txn *badger.Txn, key string, fromLeft bool) (string, bool, error) {
	if _, err := s.listWriteCheckInTxn(txn, key); err != nil {
		return "", false, err
	}
	length, start, end, err := s.listGetMetaTxn(txn, key)
	if err != nil || length == 0 {
		return "", false, err
	}

	var nodeID, neighborID string
	if fromLeft {
		nodeID = start
		if length > 1 {
			item, err := txn.Get([]byte(s.listKey(key, nodeID, "next")))
			if err != nil {
				return "", false, err
			}
			nextVal, err := item.ValueCopy(nil)
			if err != nil {
				return "", false, err
			}
			neighborID = string(nextVal)
		}
	} else {
		nodeID = end
		if length > 1 {
			item, err := txn.Get([]byte(s.listKey(key, nodeID, "prev")))
			if err != nil {
				return "", false, err
			}
			prevVal, err := item.ValueCopy(nil)
			if err != nil {
				return "", false, err
			}
			neighborID = string(prevVal)
		}
	}

	item, err := txn.Get([]byte(s.listKey(key, nodeID)))
	if err != nil {
		return "", false, err
	}
	valueBytes, err := item.ValueCopy(nil)
	if err != nil {
		return "", false, err
	}
	value := string(valueBytes)

	var newStart, newEnd string
	if length > 1 {
		if fromLeft {
			newStart = neighborID
			newEnd = end
		} else {
			newStart = start
			newEnd = neighborID
		}
	}

	if err := s.deleteNode(txn, key, nodeID); err != nil {
		return "", false, err
	}
	if err := s.listUpdateMeta(listUpdateMetaOptions{
		Txn:    txn,
		Key:    key,
		Length: length - 1,
		Start:  newStart,
		End:    newEnd,
	}); err != nil {
		return "", false, err
	}
	return value, true, nil
}

// listPushInTxn 推入一个元素（toLeft=true 头部 / false 尾部）。
// 统一走 listWriteCheckInTxn（LS-07b/08：WRONGTYPE 在事务内、死键清扫）。
func (s *BotreonStore) listPushInTxn(txn *badger.Txn, key, value string, toLeft bool) error {
	length, err := s.listWriteCheckInTxn(txn, key)
	if err != nil {
		return err
	}
	_, start, end, metaErr := s.listGetMetaTxn(txn, key)
	if metaErr != nil {
		return metaErr
	}

	newNodeID, err := s.createNode(txn, key, []byte(value))
	if err != nil {
		return err
	}

	if length == 0 {
		return s.listUpdateMeta(listUpdateMetaOptions{
			Txn:    txn,
			Key:    key,
			Length: 1,
			Start:  newNodeID,
			End:    newNodeID,
		})
	}

	if toLeft {
		if err := s.linkNodes(txn, key, newNodeID, start); err != nil {
			return err
		}
		start = newNodeID
	} else {
		if err := s.linkNodes(txn, key, end, newNodeID); err != nil {
			return err
		}
		end = newNodeID
	}
	return s.listUpdateMeta(listUpdateMetaOptions{
		Txn:    txn,
		Key:    key,
		Length: length + 1,
		Start:  start,
		End:    end,
	})
}

// listPushXInTxn 仅当 key 为活列表时推入（LS-07a/07b：TYPE_ 残留不算存在，
// 过期/弹空键上 PUSHX 返回 0，对齐 Redis）。
func (s *BotreonStore) listPushXInTxn(txn *badger.Txn, key string, values []string, toLeft bool) (uint64, error) {
	live, liveErr := s.listAliveInTxn(txn, key)
	if liveErr != nil {
		return 0, liveErr
	}
	if !live {
		return 0, nil
	}
	length, start, end, err := s.listGetMetaTxn(txn, key)
	if err != nil {
		return 0, err
	}
	if length == 0 {
		return 0, nil // 防御：活列表必有正长度
	}

	for _, value := range values {
		nodeID, err := s.createNode(txn, key, []byte(value))
		if err != nil {
			return 0, err
		}
		if toLeft {
			if err := s.linkNodes(txn, key, nodeID, start); err != nil {
				return 0, err
			}
			start = nodeID
		} else {
			if err := s.linkNodes(txn, key, end, nodeID); err != nil {
				return 0, err
			}
			end = nodeID
		}
		length++
	}
	return length, s.listUpdateMeta(listUpdateMetaOptions{
		Txn:    txn,
		Key:    key,
		Length: length,
		Start:  start,
		End:    end,
	})
}
