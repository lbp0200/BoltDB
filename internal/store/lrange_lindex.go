package store

import (
	"slices"
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

// LLen 实现 Redis LLEN 命令
func (s *BotreonStore) LLen(key string) (uint64, error) {
	length, err := s.listLength(key)
	return length, err
}

// LIndex 实现 Redis LINDEX 命令（三态：found=false 表示越界或键不存在，
// 空串元素是合法值——LS-03/17）
func (s *BotreonStore) LIndex(key string, index int64) (string, bool, error) {
	var value string
	var found bool
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeList)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		_, val, ok, err := s.getNodeByIndex(txn, key, index)
		if err != nil {
			return err
		}
		value, found = val, ok
		return nil
	})
	return value, found, err
}

// LSet 实现 Redis LSET 命令。错误区分（LS-15）：键不存在/已过期 → no such key；
// 键在但索引越界 → index out of range。
func (s *BotreonStore) LSet(key string, index int64, value string) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
		if _, checkErr := s.listWriteCheckInTxn(txn, key); checkErr != nil {
			return checkErr
		}
		length, _, _, metaErr := s.listGetMetaTxn(txn, key)
		if metaErr != nil {
			return metaErr
		}
		if length == 0 {
			return ErrNoSuchKey
		}
		nodeID, _, _, err := s.getNodeByIndex(txn, key, index)
		if err != nil {
			return err
		}
		if nodeID == "" {
			return ErrIndexOutOfRange
		}
		nodeKey := s.listKey(key, nodeID)
		return txn.Set([]byte(nodeKey), []byte(value))
	}, 30, encodePropagateCommand(
		[]byte("LSET"),
		[]byte(key),
		[]byte(strconv.FormatInt(index, 10)),
		[]byte(value),
	))
}

// LRange 实现 Redis LRANGE 命令
func (s *BotreonStore) LRange(key string, start, stop int64) ([]string, error) {
	result := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeList)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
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
			return nil
		}

		count := stop - start + 1

		if stop > int64(length)/2 {
			_, _, endID, err2 := s.listGetMetaTxn(txn, key)
			if err2 != nil {
				return err2
			}
			r, err := s.lRangeReverse(lRangeReverseOptions{
				Txn:    txn,
				Key:    key,
				Start:  start,
				Stop:   stop,
				Count:  count,
				Length: length,
				EndID:  endID,
			})
			result = r
			return err
		}

		r, err := s.lRangeForward(lRangeForwardOptions{
			Txn:     txn,
			Key:     key,
			Start:   start,
			Stop:    stop,
			StartID: startID,
		})
		result = r
		return err
	})
	return result, err
}

// lRangeForwardOptions holds parameters for lRangeForward.
type lRangeForwardOptions struct {
	Txn     *badger.Txn
	Key     string
	Start   int64
	Stop    int64
	StartID string
}

// lRangeForward 从头部正向遍历
func (s *BotreonStore) lRangeForward(opts lRangeForwardOptions) ([]string, error) {
	txn := opts.Txn
	key := opts.Key
	start := opts.Start
	stop := opts.Stop
	startID := opts.StartID
	result := []string{}
	currentNodeID := startID
	currentIndex := int64(0)
	visitedStart := make(map[string]bool)
	for currentIndex < start {
		if visitedStart[currentNodeID] {
			return result, nil
		}
		visitedStart[currentNodeID] = true
		nextKey := s.listKey(key, currentNodeID, "next")
		item, err := txn.Get([]byte(nextKey))
		if err != nil {
			return result, err
		}
		nextVal, err := item.ValueCopy(nil)
		if err != nil {
			return result, err
		}
		currentNodeID = string(nextVal)
		currentIndex++
	}

	visited := make(map[string]bool)
	for currentIndex <= stop {
		if visited[currentNodeID] {
			break
		}
		visited[currentNodeID] = true

		nodeKey := s.listKey(key, currentNodeID)
		item, err := txn.Get([]byte(nodeKey))
		if err != nil {
			return result, err
		}
		valueBytes, err := item.ValueCopy(nil)
		if err != nil {
			return result, err
		}
		result = append(result, string(valueBytes))

		if currentIndex < stop {
			nextKey := s.listKey(key, currentNodeID, "next")
			item, err = txn.Get([]byte(nextKey))
			if err != nil {
				return result, err
			}
			nextVal, err := item.ValueCopy(nil)
			if err != nil {
				return result, err
			}
			currentNodeID = string(nextVal)
		}
		currentIndex++
	}
	return result, nil
}

// lRangeReverseOptions holds parameters for lRangeReverse.
type lRangeReverseOptions struct {
	Txn    *badger.Txn
	Key    string
	Start  int64
	Stop   int64
	Count  int64
	Length uint64
	EndID  string
}

// lRangeReverse 从尾部反向遍历
func (s *BotreonStore) lRangeReverse(opts lRangeReverseOptions) ([]string, error) {
	txn := opts.Txn
	key := opts.Key
	stop := opts.Stop
	count := opts.Count
	length := opts.Length
	endID := opts.EndID
	currentNodeID := endID
	stepsFromEnd := int64(length-1) - stop
	visitedStart := make(map[string]bool)
	for range stepsFromEnd {
		if visitedStart[currentNodeID] {
			return nil, nil
		}
		visitedStart[currentNodeID] = true
		prevKey := s.listKey(key, currentNodeID, "prev")
		item, err := txn.Get([]byte(prevKey))
		if err != nil {
			return nil, err
		}
		prevVal, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		currentNodeID = string(prevVal)
	}

	tmp := make([]string, 0, count)
	visited := make(map[string]bool)
	for i := range count {
		if visited[currentNodeID] {
			break
		}
		visited[currentNodeID] = true

		nodeKey := s.listKey(key, currentNodeID)
		item, err := txn.Get([]byte(nodeKey))
		if err != nil {
			return nil, err
		}
		valueBytes, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		tmp = append(tmp, string(valueBytes))

		if i < count-1 {
			prevKey := s.listKey(key, currentNodeID, "prev")
			item, err = txn.Get([]byte(prevKey))
			if err != nil {
				return nil, err
			}
			prevVal, err := item.ValueCopy(nil)
			if err != nil {
				return nil, err
			}
			currentNodeID = string(prevVal)
		}
	}

	result := make([]string, len(tmp))
	for i, t := range slices.Backward(tmp) {
		result[len(tmp)-1-i] = t
	}
	return result, nil
}

// getNodeByIndex 根据索引获取节点ID和值（found=false 表示越界/不存在）
func (s *BotreonStore) getNodeByIndex(txn *badger.Txn, key string, index int64) (string, string, bool, error) {
	length, start, _, err := s.listGetMetaTxn(txn, key)
	if err != nil {
		return "", "", false, err
	}
	return s.getNodeByIndexWithMeta(getNodeByIndexWithMetaOptions{
		Txn:    txn,
		Key:    key,
		Index:  index,
		Length: length,
		Start:  start,
	})
}

// getNodeByIndexWithMetaOptions holds parameters for getNodeByIndexWithMeta.
type getNodeByIndexWithMetaOptions struct {
	Txn    *badger.Txn
	Key    string
	Index  int64
	Length uint64
	Start  string
}

// getNodeByIndexWithMeta 根据索引获取节点ID和值，接受预取的元数据
func (s *BotreonStore) getNodeByIndexWithMeta(opts getNodeByIndexWithMetaOptions) (string, string, bool, error) {
	txn := opts.Txn
	key := opts.Key
	index := opts.Index
	length := opts.Length
	start := opts.Start
	if length == 0 {
		return "", "", false, nil
	}

	if index < 0 {
		index = int64(length) + index
	}
	if index < 0 || index >= int64(length) {
		return "", "", false, nil
	}

	var currentNodeID string
	var currentIndex int64
	visited := make(map[string]bool)
	if index < int64(length)/2 {
		currentNodeID = start
		currentIndex = 0
		for currentIndex < index {
			if visited[currentNodeID] {
				return "", "", false, nil
			}
			visited[currentNodeID] = true
			nextKey := s.listKey(key, currentNodeID, "next")
			item, err := txn.Get([]byte(nextKey))
			if err != nil {
				return "", "", false, err
			}
			nextVal, err := item.ValueCopy(nil)
			if err != nil {
				return "", "", false, err
			}
			currentNodeID = string(nextVal)
			currentIndex++
		}
	} else {
		_, _, end, metaErr := s.listGetMetaTxn(txn, key)
		if metaErr != nil {
			return "", "", false, metaErr
		}
		currentNodeID = end
		currentIndex = int64(length) - 1
		for currentIndex > index {
			if visited[currentNodeID] {
				return "", "", false, nil
			}
			visited[currentNodeID] = true
			prevKey := s.listKey(key, currentNodeID, "prev")
			item, err := txn.Get([]byte(prevKey))
			if err != nil {
				return "", "", false, err
			}
			prevVal, err := item.ValueCopy(nil)
			if err != nil {
				return "", "", false, err
			}
			currentNodeID = string(prevVal)
			currentIndex--
		}
	}

	nodeKey := s.listKey(key, currentNodeID)
	item, err := txn.Get([]byte(nodeKey))
	if err != nil {
		return "", "", false, err
	}
	valueBytes, err := item.ValueCopy(nil)
	if err != nil {
		return "", "", false, err
	}
	return currentNodeID, string(valueBytes), true, nil
}

// LPosOptions holds parameters for LPos.
type LPosOptions struct {
	Key     string
	Element string
	Rank    int64
	Count   int64
	Maxlen  int64
	// CountSpecified 区分「未传 COUNT」（单值回复）与「COUNT 0」（数组全量）。
	CountSpecified bool
}

// LPos 实现 Redis LPOS 语义（LS-10）：
//   - rank>0：从头数第 rank 个匹配；rank<0：从尾数第 |rank| 个匹配（结果按扫描方向排序）
//   - 未指定 count（countSpecified=false）：返回单个匹配（rank 语义应用后）
//   - count>0：返回前 count 个匹配；count==0：返回全部匹配（均受 rank 起点约束）
//   - maxlen>0：只扫描前 maxlen 个元素（负 rank 时从尾起算）
//
// 参数校验（rank==0 / count<0 / maxlen<0 的错误文案）在 server 层完成。
func (s *BotreonStore) LPos(opts LPosOptions) ([]int64, error) {
	key := opts.Key
	element := opts.Element
	rank := opts.Rank
	count := opts.Count
	maxlen := opts.Maxlen
	countSpecified := opts.CountSpecified

	var results []int64

	err := s.db.View(func(txn *badger.Txn) error {
		live, liveErr := s.checkLiveKeyType(txn, key, KeyTypeList)
		if liveErr != nil {
			return liveErr
		}
		if !live {
			return nil
		}
		length, startID, endID, err := s.listGetMetaTxn(txn, key)
		if err != nil || length == 0 {
			return nil
		}

		scanLen := int64(length)
		if maxlen > 0 && maxlen < scanLen {
			scanLen = maxlen
		}
		reverse := rank < 0
		var skip int64
		switch {
		case rank > 1:
			skip = rank - 1
		case rank < -1:
			skip = -rank - 1
		}

		// 单趟扫描（负 rank 从尾按 prev 反向走），收集匹配下标（按扫描方向排列）。
		matches := make([]int64, 0)
		currentNodeID := startID
		pos := int64(0)
		var step int64 = 1
		linkSuffix := "next"
		if reverse {
			currentNodeID = endID
			pos = int64(length) - 1
			step = -1
			linkSuffix = "prev"
		}
		visited := make(map[string]bool)
		for i := int64(0); i < scanLen; i++ {
			if visited[currentNodeID] {
				break
			}
			visited[currentNodeID] = true
			item, err := txn.Get([]byte(s.listKey(key, currentNodeID)))
			if err != nil {
				break
			}
			valueBytes, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if string(valueBytes) == element {
				matches = append(matches, pos)
			}
			pos += step
			if i < scanLen-1 {
				linkItem, err := txn.Get([]byte(s.listKey(key, currentNodeID, linkSuffix)))
				if err != nil {
					break
				}
				linkVal, err := linkItem.ValueCopy(nil)
				if err != nil {
					return err
				}
				currentNodeID = string(linkVal)
			}
		}

		if skip >= int64(len(matches)) {
			return nil
		}
		selected := matches[skip:]
		if !countSpecified {
			results = []int64{selected[0]}
			return nil
		}
		n := int64(len(selected))
		if count > 0 && count < n {
			n = count
		}
		results = selected[:n]
		if results == nil {
			results = []int64{}
		}
		return nil
	})

	return results, err
}
