package store

import (
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

// LTrim 实现 Redis LTRIM 命令
func (s *BotreonStore) LTrim(key string, start, stop int64) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
		if _, checkErr := s.listWriteCheckInTxn(txn, key); checkErr != nil {
			return checkErr
		}
		length, startID, _, err := s.listGetMetaTxn(txn, key)
		if err != nil {
			return nil
		}
		if length == 0 {
			return nil
		}

		if start < 0 {
			start = int64(length) + start
		}
		if stop < 0 {
			stop = int64(length) + stop
		}
		if start < 0 {
			start = 0
		}
		if stop >= int64(length) {
			stop = int64(length) - 1
		}
		if start > stop {
			return s.deleteList(txn, key)
		}

		var newStartID, newEndID string
		currentNodeID := startID
		currentIndex := int64(0)
		visitedTrim := make(map[string]bool)

		for currentIndex < start {
			if visitedTrim[currentNodeID] {
				return nil
			}
			visitedTrim[currentNodeID] = true
			nextKey := s.listKey(key, currentNodeID, "next")
			item, err := txn.Get([]byte(nextKey))
			if err != nil {
				return err
			}
			nextVal, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			oldNodeID := currentNodeID
			currentNodeID = string(nextVal)
			if err := s.deleteNode(txn, key, oldNodeID); err != nil {
				return err
			}
			currentIndex++
		}
		newStartID = currentNodeID

		for currentIndex < stop {
			if visitedTrim[currentNodeID] {
				return nil
			}
			visitedTrim[currentNodeID] = true
			nextKey := s.listKey(key, currentNodeID, "next")
			item, err := txn.Get([]byte(nextKey))
			if err != nil {
				return err
			}
			nextVal, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			currentNodeID = string(nextVal)
			currentIndex++
		}
		newEndID = currentNodeID

		// 先收集 newEndID 之后（环回 newStartID 之前）的待删节点再统一删除：
		// deleteNode 会删掉节点自身的 :next 键，边删边读同事务内会提前断链。
		visitedDelete := map[string]bool{newStartID: true, newEndID: true}
		toDelete := []string{}
		currentNodeID = newEndID
		for {
			nextKey := s.listKey(key, currentNodeID, "next")
			item, err := txn.Get([]byte(nextKey))
			if err != nil {
				break
			}
			nextVal, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			nextID := string(nextVal)
			if nextID == newStartID || visitedDelete[nextID] {
				break
			}
			visitedDelete[nextID] = true
			toDelete = append(toDelete, nextID)
			currentNodeID = nextID
		}
		for _, nodeID := range toDelete {
			if err := s.deleteNode(txn, key, nodeID); err != nil {
				return err
			}
		}

		if err := txn.Set([]byte(s.listKey(key, newStartID, "prev")), []byte(newEndID)); err != nil {
			return err
		}
		if err := txn.Set([]byte(s.listKey(key, newEndID, "next")), []byte(newStartID)); err != nil {
			return err
		}

		newLength := uint64(stop - start + 1)
		return s.listUpdateMeta(listUpdateMetaOptions{
			Txn:    txn,
			Key:    key,
			Length: newLength,
			Start:  newStartID,
			End:    newEndID,
		})
	}, 30, encodePropagateCommand(
		[]byte("LTRIM"),
		[]byte(key),
		[]byte(strconv.FormatInt(start, 10)),
		[]byte(strconv.FormatInt(stop, 10)),
	))
}
