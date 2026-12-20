package store

import (
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

func (s *BotreonStore) LPush(key string, values ...string) (int, error) {
	if err := s.checkErrorInjector("LPush"); err != nil {
		return 0, err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var finalLength uint64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		length, err := s.listWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		_, start, end, metaErr := s.listGetMetaTxn(txn, key)
		if metaErr != nil {
			return metaErr
		}
		for _, value := range values {
			nodeID, err := s.createNode(txn, key, []byte(value))
			if err != nil {
				return err
			}
			if length == 0 {
				start = nodeID
				end = nodeID
			} else {
				if err := s.linkNodes(txn, key, nodeID, start); err != nil {
					return err
				}
				start = nodeID
			}
			length++
		}
		finalLength = length
		return s.listUpdateMeta(listUpdateMetaOptions{
			Txn:    txn,
			Key:    key,
			Length: length,
			Start:  start,
			End:    end,
		})
	}, 30, encodePropagateStringArgs([]byte("LPUSH"), append([]string{key}, values...)))

	s.notifyBlockingPop(key, notifyValueFor(values, true))

	return int(finalLength), err
}

// RPush 实现 Redis RPUSH 命令
func (s *BotreonStore) RPush(key string, values ...string) (int, error) {
	if err := s.checkErrorInjector("RPush"); err != nil {
		return 0, err
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var finalLength uint64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		length, err := s.listWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		_, start, end, metaErr := s.listGetMetaTxn(txn, key)
		if metaErr != nil {
			return metaErr
		}
		for _, value := range values {
			nodeID, err := s.createNode(txn, key, []byte(value))
			if err != nil {
				return err
			}
			if length == 0 {
				start = nodeID
				end = nodeID
			} else {
				if err := s.linkNodes(txn, key, end, nodeID); err != nil {
					return err
				}
				end = nodeID
			}
			length++
		}
		finalLength = length
		return s.listUpdateMeta(listUpdateMetaOptions{
			Txn:    txn,
			Key:    key,
			Length: length,
			Start:  start,
			End:    end,
		})
	}, 30, encodePropagateStringArgs([]byte("RPUSH"), append([]string{key}, values...)))

	s.notifyBlockingPop(key, notifyValueFor(values, false))

	return int(finalLength), err
}

// notifyValueFor 计算唤醒阻塞 popper 的通知值（仅作信号；唤醒方会真正弹出，
// LS-04：不再用通知值直接当结果）。
func notifyValueFor(values []string, toLeft bool) string {
	if len(values) == 0 {
		return ""
	}
	if toLeft {
		return values[0]
	}
	return values[len(values)-1]
}

// RPop 实现 Redis RPOP 命令（三态：ok=false 表示无元素，空串元素是合法值）
func (s *BotreonStore) RPop(key string) (string, bool, error) {
	var value string
	var popped bool
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		value = ""
		popped = false
		v, ok, popErr := s.listPopInTxn(txn, key, false)
		if popErr != nil {
			return popErr
		}
		value, popped = v, ok
		return nil
	}, 30, func() []byte {
		if !popped {
			return noopLogValue()
		}
		return encodePropagateCommand([]byte("RPOP"), []byte(key))
	})
	return value, popped, err
}

// LPop 实现 Redis LPOP 命令（三态）
func (s *BotreonStore) LPop(key string) (string, bool, error) {
	var value string
	var popped bool
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		value = ""
		popped = false
		v, ok, popErr := s.listPopInTxn(txn, key, true)
		if popErr != nil {
			return popErr
		}
		value, popped = v, ok
		return nil
	}, 30, func() []byte {
		if !popped {
			return noopLogValue()
		}
		return encodePropagateCommand([]byte("LPOP"), []byte(key))
	})
	return value, popped, err
}

// LPopCount 实现 Redis LPOP key count（LS-09）：弹出最多 count 个头部元素。
// count<=0 不弹（Redis：0 → nil、负数/非数字由 handler 校验）。
func (s *BotreonStore) LPopCount(key string, count int64) ([]string, error) {
	return s.listPopCount(key, count, true)
}

// RPopCount 实现 Redis RPOP key count。
func (s *BotreonStore) RPopCount(key string, count int64) ([]string, error) {
	return s.listPopCount(key, count, false)
}

func (s *BotreonStore) listPopCount(key string, count int64, fromLeft bool) ([]string, error) {
	if count <= 0 {
		return nil, nil
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	results := []string{}
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		results = results[:0]
		length, err := s.listWriteCheckInTxn(txn, key)
		if err != nil {
			return err
		}
		if length == 0 {
			return nil
		}
		n := min(count, int64(length))
		for range n {
			v, ok, popErr := s.listPopInTxn(txn, key, fromLeft)
			if popErr != nil {
				return popErr
			}
			if !ok {
				break
			}
			results = append(results, v)
		}
		return nil
	}, 30, func() []byte {
		if len(results) == 0 {
			return noopLogValue()
		}
		return encodePropagateCommand(
			[]byte(popCommandName(fromLeft)),
			[]byte(key),
			[]byte(strconv.Itoa(len(results))),
		)
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

func popCommandName(fromLeft bool) string {
	if fromLeft {
		return "LPOP"
	}
	return "RPOP"
}

// LPUSHX 实现 Redis LPUSHX 命令（仅活列表上生效）
func (s *BotreonStore) LPUSHX(key string, values ...string) (int, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var finalLength uint64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		finalLength = 0
		length, pushErr := s.listPushXInTxn(
			txn,
			key,
			values,
			true,
		)
		if pushErr != nil {
			return pushErr
		}
		finalLength = length
		return nil
	}, 30, encodePropagateStringArgs([]byte("LPUSHX"), append([]string{key}, values...)))
	if err == nil && finalLength > 0 && len(values) > 0 {
		s.notifyBlockingPop(key, notifyValueFor(values, true))
	}
	return int(finalLength), err
}

// RPUSHX 实现 Redis RPUSHX 命令
func (s *BotreonStore) RPUSHX(key string, values ...string) (int, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)

	var finalLength uint64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		finalLength = 0
		length, pushErr := s.listPushXInTxn(
			txn,
			key,
			values,
			false,
		)
		if pushErr != nil {
			return pushErr
		}
		finalLength = length
		return nil
	}, 30, encodePropagateStringArgs([]byte("RPUSHX"), append([]string{key}, values...)))
	if err == nil && finalLength > 0 && len(values) > 0 {
		s.notifyBlockingPop(key, notifyValueFor(values, false))
	}
	return int(finalLength), err
}

// RPopLPush 实现 Redis RPOPLPUSH 命令（三态；空串元素正常转移——LS-03）
func (s *BotreonStore) RPopLPush(source, destination string) (string, bool, error) {
	unlock := s.lockListKeysOrdered(source, destination)
	defer unlock()

	var value string
	var moved bool
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		value = ""
		moved = false
		popped, ok, err := s.listPopInTxn(txn, source, false)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		value, moved = popped, true
		return s.listPushInTxn(txn, destination, value, true)
	}, 30, func() []byte {
		if !moved {
			return noopLogValue()
		}
		return encodePropagateCommand([]byte("RPOPLPUSH"), []byte(source), []byte(destination))
	})
	return value, moved, err
}

// LMPop 实现 Redis LMPOP 命令：按序取第一个非空列表弹出至多 count 个元素。
// 弹空即删键（listPopInTxn）；传播完整 numkeys 形态（D4 全重放）。
func (s *BotreonStore) LMPop(keys []string, modifier string, count int) (string, []string, error) {
	fromLeft := modifier == "LEFT"
	for _, key := range keys {
		s.keyLockMgr.Lock(key)
		results := []string{}
		err := s.retryUpdateLazy(func(txn *badger.Txn) error {
			results = results[:0]
			length, err := s.listWriteCheckInTxn(txn, key)
			if err != nil {
				return err
			}
			if length == 0 {
				return nil
			}
			n := min(int64(count), int64(length))
			for range n {
				v, ok, popErr := s.listPopInTxn(txn, key, fromLeft)
				if popErr != nil {
					return popErr
				}
				if !ok {
					break
				}
				results = append(results, v)
			}
			return nil
		}, 30, func() []byte {
			if len(results) == 0 {
				return noopLogValue()
			}
			// D4 全重放：LMPOP numkeys key... <LEFT|RIGHT> COUNT count
			args := make([][]byte, 0, 3+len(keys)+2)
			args = append(args, []byte("LMPOP"), []byte(strconv.Itoa(len(keys))))
			for _, k := range keys {
				args = append(args, []byte(k))
			}
			args = append(
				args,
				[]byte(modifier),
				[]byte("COUNT"),
				[]byte(strconv.Itoa(count)),
			)
			return encodePropagateCommand(args...)
		})
		s.keyLockMgr.Unlock(key)
		if err != nil {
			return "", nil, err
		}
		if len(results) > 0 {
			return key, results, nil
		}
	}
	return "", nil, nil
}
