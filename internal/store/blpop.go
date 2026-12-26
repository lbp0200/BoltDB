package store

import (
	"context"
	"errors"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// BLMPopBlockingOptions holds parameters for BLMPopBlocking.
type BLMPopBlockingOptions struct {
	Keys      []string
	FromLeft  bool
	Count     int
	TimeoutMs int64
}

// BLMPopBlocking 实现 Redis BLMPOP 命令：阻塞式从多个 list 按序弹出元素。
// 阻塞等待被唤醒时只弹出 1 个元素（Redis 语义：阻塞时 COUNT 被忽略）。
// timeoutMs 为毫秒；0 表示永久阻塞（Redis 语义），负值非法由 handler 校验。
func (s *BotreonStore) BLMPopBlocking(ctx context.Context, opts BLMPopBlockingOptions) (string, []string, error) {
	keys := opts.Keys
	fromLeft := opts.FromLeft
	count := opts.Count
	timeoutMs := opts.TimeoutMs
	if ctx == nil {
		ctx = context.Background()
	}
	popOne := func(key string) (popValue, error) {
		if fromLeft {
			v, ok, err := s.LPop(key)
			return popValue{value: v, ok: ok}, err
		}
		v, ok, err := s.RPop(key)
		return popValue{value: v, ok: ok}, err
	}

	// 立即尝试：按序对每个 key 弹出最多 count 个
	for _, key := range keys {
		values := make([]string, 0, count)
		for range count {
			v, err := popOne(key)
			if err != nil {
				return "", nil, err
			}
			if !v.ok {
				break
			}
			values = append(values, v.value)
		}
		if len(values) > 0 {
			return key, values, nil
		}
	}

	// 阻塞等待：唤醒后重新弹出（LS-04——通知只作信号，值以真实弹出为准；
	// 唤醒竞态下按 COUNT 弹出，对齐 Redis：阻塞唤醒同样尊重 COUNT）。
	resultCh := make(chan BlockingResult, 1)
	var timerCh <-chan time.Time
	if timeoutMs > 0 {
		timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
		defer func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}()
		timerCh = timer.C
	}

	if key, values, ok := s.registerAndRecheckMulti(keys, resultCh, count, fromLeft); ok {
		return key, values, nil
	}

	for {
		notifyBlockingWait(ctx, true)
		select {
		case <-resultCh:
			notifyBlockingWait(ctx, false)
			// 通道注册保持有效（唤醒消费的是缓冲值，不移除注册）。
			for _, key := range keys {
				values := make([]string, 0, count)
				for range count {
					v, err := popOne(key)
					if err != nil {
						return "", nil, err
					}
					if !v.ok {
						break
					}
					values = append(values, v.value)
				}
				if len(values) > 0 {
					s.unregisterBlockingPop(resultCh, keys)
					return key, values, nil
				}
			}
			// 被其它等待者抢先：保持注册，继续等待。
		case <-timerCh:
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", nil, nil
		case <-ctx.Done():
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", nil, nil
		case <-s.closeCh:
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", nil, nil
		}
	}
}

// popValue 是三态弹出结果的轻量载体。
type popValue struct {
	value string
	ok    bool
}

// LMove 实现 Redis LMOVE 命令（三态：ok=false 表示源无元素；空串元素正常转移）
func (s *BotreonStore) LMove(source, destination, sourceDirection, destinationDirection string) (string, bool, error) {
	var fromLeft, toLeft bool
	switch sourceDirection {
	case "LEFT":
		fromLeft = true
	case "RIGHT":
		fromLeft = false
	default:
		return "", false, errors.New("ERR wrong source direction argument")
	}
	switch destinationDirection {
	case "LEFT":
		toLeft = true
	case "RIGHT":
		toLeft = false
	default:
		return "", false, errors.New("ERR wrong destination direction argument")
	}

	unlock := s.lockListKeysOrdered(source, destination)
	defer unlock()

	var value string
	var moved bool
	err := s.retryUpdateLazy(func(txn *badger.Txn) error {
		value = ""
		moved = false
		popped, ok, err := s.listPopInTxn(txn, source, fromLeft)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		value, moved = popped, true
		return s.listPushInTxn(
			txn,
			destination,
			value,
			toLeft,
		)
	}, 30, func() []byte {
		if !moved {
			return noopLogValue()
		}
		return encodePropagateCommand(
			[]byte("LMOVE"),
			[]byte(source),
			[]byte(destination),
			[]byte(sourceDirection),
			[]byte(destinationDirection),
		)
	})
	if err == nil && moved {
		s.notifyBlockingPop(destination, value)
	}
	return value, moved, err
}

// BLMoveOptions holds parameters for BLMove.
type BLMoveOptions struct {
	Source               string
	Destination          string
	SourceDirection      string
	DestinationDirection string
	Timeout              float64
}

// BLMove 实现 Redis BLMOVE 命令（非阻塞直通形态）
func (s *BotreonStore) BLMove(opts BLMoveOptions) (string, bool, error) {
	source := opts.Source
	destination := opts.Destination
	sourceDirection := opts.SourceDirection
	destinationDirection := opts.DestinationDirection
	return s.LMove(
		source,
		destination,
		sourceDirection,
		destinationDirection,
	)
}

// notifyBlockingPop notifies one waiting channel for a key
func (s *BotreonStore) notifyBlockingPop(key, value string) {
	s.blockingMu.Lock()
	defer s.blockingMu.Unlock()

	chans, exists := s.blockingPopChans[key]
	if !exists || len(chans) == 0 {
		return
	}

	select {
	case chans[0] <- BlockingResult{Key: key, Value: value}:
		s.blockingPopChans[key] = chans[1:]
	default:
	}
}

// unregisterBlockingPop removes a specific channel from all keys' wait lists
func (s *BotreonStore) unregisterBlockingPop(ch chan BlockingResult, keys []string) {
	s.blockingMu.Lock()
	defer s.blockingMu.Unlock()

	for _, key := range keys {
		chans := s.blockingPopChans[key]
		for j, c := range chans {
			if c == ch {
				s.blockingPopChans[key] = append(chans[:j], chans[j+1:]...)
				break
			}
		}
		if len(s.blockingPopChans[key]) == 0 {
			delete(s.blockingPopChans, key)
		}
	}
}

// registerAndRecheck registers a channel for keys and re-checks for data after
// registration. popFn 三态（LS-03：空串元素是合法数据，不能当无元素）。
func (s *BotreonStore) registerAndRecheck(
	keys []string,
	ch chan BlockingResult,
	popFn func(string) (popValue, error),
) (string, string, bool) {
	s.blockingMu.Lock()
	for _, key := range keys {
		s.blockingPopChans[key] = append(s.blockingPopChans[key], ch)
	}
	s.blockingMu.Unlock()

	for _, key := range keys {
		v, err := popFn(key)
		if err != nil {
			continue
		}
		if v.ok {
			s.unregisterBlockingPop(ch, keys)
			return key, v.value, true
		}
	}
	return "", "", false
}

// registerAndRecheckMulti 注册后按 BLMPOP 语义复查（首个非空键弹至多 count 个）。
func (s *BotreonStore) registerAndRecheckMulti(
	keys []string,
	ch chan BlockingResult,
	count int,
	fromLeft bool,
) (string, []string, bool) {
	s.blockingMu.Lock()
	for _, key := range keys {
		s.blockingPopChans[key] = append(s.blockingPopChans[key], ch)
	}
	s.blockingMu.Unlock()

	for _, key := range keys {
		values := s.tryPopCount(key, count, fromLeft)
		if len(values) > 0 {
			s.unregisterBlockingPop(ch, keys)
			return key, values, true
		}
	}
	return "", nil, false
}

// tryPopCount 从 key 弹出至多 count 个（出错返回空）。
func (s *BotreonStore) tryPopCount(key string, count int, fromLeft bool) []string {
	values := make([]string, 0, count)
	for range count {
		var (
			v   string
			ok  bool
			err error
		)
		if fromLeft {
			v, ok, err = s.LPop(key)
		} else {
			v, ok, err = s.RPop(key)
		}
		if err != nil || !ok {
			return values
		}
		values = append(values, v)
	}
	return values
}

// BLPOPBlocking implements blocking left pop with timeout in milliseconds
// (0 = block forever, matching redis). 唤醒后重新弹出（LS-04：通知值不作结果，
// 元素真实从列表移除；空串元素经三态正常弹出）。
func (s *BotreonStore) BLPOPBlocking(ctx context.Context, keys []string, timeoutMs int64) (string, string, error) {
	return s.blockingPop(ctx, keys, timeoutMs, true)
}

// BRPOPBlocking implements blocking right pop with timeout in milliseconds.
func (s *BotreonStore) BRPOPBlocking(ctx context.Context, keys []string, timeoutMs int64) (string, string, error) {
	return s.blockingPop(ctx, keys, timeoutMs, false)
}

// blockingPop 是 BLPOP/BRPOP 的共享实现：立即路径 → 注册+复查 → 唤醒重弹循环。
func (s *BotreonStore) blockingPop(ctx context.Context, keys []string, timeoutMs int64, fromLeft bool) (string, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	popOne := func(key string) (popValue, error) {
		if fromLeft {
			v, ok, err := s.LPop(key)
			return popValue{value: v, ok: ok}, err
		}
		v, ok, err := s.RPop(key)
		return popValue{value: v, ok: ok}, err
	}

	// 立即尝试
	for _, key := range keys {
		v, err := popOne(key)
		if err != nil {
			return "", "", err
		}
		if v.ok {
			return key, v.value, nil
		}
	}

	resultCh := make(chan BlockingResult, 1)
	var timerCh <-chan time.Time
	if timeoutMs > 0 {
		timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
		defer func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}()
		timerCh = timer.C
	}

	if key, value, ok := s.registerAndRecheck(keys, resultCh, popOne); ok {
		return key, value, nil
	}

	for {
		notifyBlockingWait(ctx, true)
		select {
		case <-resultCh:
			notifyBlockingWait(ctx, false)
			// 唤醒：重新弹出（注册保持有效——缓冲值被消费，注册未移除）。
			for _, key := range keys {
				v, err := popOne(key)
				if err != nil {
					return "", "", err
				}
				if v.ok {
					s.unregisterBlockingPop(resultCh, keys)
					return key, v.value, nil
				}
			}
			// 被其它等待者抢先：继续等待。
		case <-timerCh:
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", "", nil
		case <-ctx.Done():
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", "", nil
		case <-s.closeCh:
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", "", nil
		}
	}
}

// BRPOPLPUSHBlocking implements blocking rpoplpush with timeout in
// milliseconds (0 = block forever, matching redis).
func (s *BotreonStore) BRPOPLPUSHBlocking(
	ctx context.Context,
	source, destination string,
	timeoutMs int64,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	value, moved, err := s.RPopLPush(source, destination)
	if err != nil {
		return "", err
	}
	if moved {
		return value, nil
	}

	resultCh := make(chan BlockingResult, 1)
	keys := []string{source}

	s.blockingMu.Lock()
	s.blockingPopChans[source] = append(s.blockingPopChans[source], resultCh)
	s.blockingMu.Unlock()

	value, moved, err = s.RPopLPush(source, destination)
	if err != nil {
		s.unregisterBlockingPop(resultCh, keys)
		return "", err
	}
	if moved {
		s.unregisterBlockingPop(resultCh, keys)
		return value, nil
	}

	var timerCh <-chan time.Time
	if timeoutMs > 0 {
		timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
		defer func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}()
		timerCh = timer.C
	}

	for {
		notifyBlockingWait(ctx, true)
		select {
		case <-resultCh:
			notifyBlockingWait(ctx, false)
			value, moved, err := s.RPopLPush(source, destination)
			if err != nil {
				s.unregisterBlockingPop(resultCh, keys)
				return "", err
			}
			if moved {
				s.unregisterBlockingPop(resultCh, keys)
				return value, nil
			}
			// 被其它等待者抢先：保持注册继续等待
		case <-timerCh:
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", nil
		case <-ctx.Done():
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", nil
		case <-s.closeCh:
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", nil
		}
	}
}

// BLMoveBlockingOptions holds parameters for BLMoveBlocking.
type BLMoveBlockingOptions struct {
	Source               string
	Destination          string
	SourceDirection      string
	DestinationDirection string
	TimeoutMs            int64
}

// BLMoveBlocking implements blocking lmove with timeout in milliseconds
// (0 = block forever, matching redis).
func (s *BotreonStore) BLMoveBlocking(ctx context.Context, opts BLMoveBlockingOptions) (string, bool, error) {
	source := opts.Source
	destination := opts.Destination
	sourceDirection := opts.SourceDirection
	destinationDirection := opts.DestinationDirection
	timeoutMs := opts.TimeoutMs
	if ctx == nil {
		ctx = context.Background()
	}

	value, moved, err := s.LMove(
		source,
		destination,
		sourceDirection,
		destinationDirection,
	)
	if err != nil {
		return "", false, err
	}
	if moved {
		return value, true, nil
	}

	resultCh := make(chan BlockingResult, 1)
	keys := []string{source}

	s.blockingMu.Lock()
	s.blockingPopChans[source] = append(s.blockingPopChans[source], resultCh)
	s.blockingMu.Unlock()

	value, moved, err = s.LMove(
		source,
		destination,
		sourceDirection,
		destinationDirection,
	)
	if err != nil {
		s.unregisterBlockingPop(resultCh, keys)
		return "", false, err
	}
	if moved {
		s.unregisterBlockingPop(resultCh, keys)
		return value, true, nil
	}

	var timerCh <-chan time.Time
	if timeoutMs > 0 {
		timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
		defer func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}()
		timerCh = timer.C
	}

	for {
		notifyBlockingWait(ctx, true)
		select {
		case <-resultCh:
			notifyBlockingWait(ctx, false)
			value, moved, err := s.LMove(
				source,
				destination,
				sourceDirection,
				destinationDirection,
			)
			if err != nil {
				s.unregisterBlockingPop(resultCh, keys)
				return "", false, err
			}
			if moved {
				s.unregisterBlockingPop(resultCh, keys)
				return value, true, nil
			}
			// 被其它等待者抢先：保持注册继续等待
		case <-timerCh:
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", false, nil
		case <-ctx.Done():
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", false, nil
		case <-s.closeCh:
			notifyBlockingWait(ctx, false)
			s.unregisterBlockingPop(resultCh, keys)
			return "", false, nil
		}
	}
}
