package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// TimeSeriesRuleInfo describes one outgoing compaction rule.
type TimeSeriesRuleInfo struct {
	DestKey        string
	BucketDuration int64
	Aggregator     string
}

// TimeSeriesRuleOptions controls single- and multi-series range aggregation.
type TimeSeriesRuleOptions struct {
	Aggregator     string
	BucketDuration int64
}

// TSRangeOptions controls filtering, aggregation and result limits.
type TSRangeOptions struct {
	Start          string
	Stop           string
	Count          int64
	Aggregator     string
	BucketDuration int64
	FilterTS       []int64
	FilterValueMin *float64
	FilterValueMax *float64
}

func tsLabelsKey(key string) []byte     { return []byte(prefixTS + key + ":labels") }
func tsLabelOrderKey(key string) []byte { return []byte(prefixTS + key + ":label-order") }
func tsPolicyKey(key string) []byte     { return []byte(prefixTS + key + ":policy") }
func tsRulePrefix(source string) []byte { return []byte(prefixTS + "rule:" + source + ":") }

func tsOrderedLabelNames(labels map[string]string, order []string) []string {
	seen := map[string]bool{}
	result := []string{}
	for _, name := range order {
		if _, exists := labels[name]; exists && !seen[name] {
			result = append(result, name)
			seen[name] = true
		}
	}
	rest := make([]string, 0, len(labels)-len(result))
	for name := range labels {
		if !seen[name] {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)
	return append(result, rest...)
}

func tsReadMeta(txn *badger.Txn, key string) (*tsMetaData, error) {
	if err := checkKeyType(txn, key, KeyTypeTimeSeries); err != nil {
		return nil, err
	}
	item, err := txn.Get(tsMetaKey(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, ErrKeyNotFound
	}
	if err != nil {
		return nil, err
	}
	data, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	return decodeTSMeta(data)
}

func tsReadLabels(txn *badger.Txn, key string) (map[string]string, error) {
	labels := map[string]string{}
	item, err := txn.Get(tsLabelsKey(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return labels, nil
	}
	if err != nil {
		return nil, err
	}
	data, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &labels); err != nil {
		return nil, err
	}
	return labels, nil
}

func tsWriteLabels(txn *badger.Txn, key string, labels map[string]string, order []string) error {
	data, err := json.Marshal(labels)
	if err != nil {
		return err
	}
	if err := txn.Set(tsLabelsKey(key), data); err != nil {
		return err
	}
	orderData, err := json.Marshal(tsOrderedLabelNames(labels, order))
	if err != nil {
		return err
	}
	return txn.Set(tsLabelOrderKey(key), orderData)
}

func tsReadLabelOrder(txn *badger.Txn, key string, labels map[string]string) ([]string, error) {
	item, err := txn.Get(tsLabelOrderKey(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return tsOrderedLabelNames(labels, nil), nil
	}
	if err != nil {
		return nil, err
	}
	data, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	order := []string{}
	if err := json.Unmarshal(data, &order); err != nil {
		return nil, err
	}
	return tsOrderedLabelNames(labels, order), nil
}

func tsReadPolicy(txn *badger.Txn, key string) (string, error) {
	item, err := txn.Get(tsPolicyKey(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	data, err := item.ValueCopy(nil)
	return string(data), err
}

func tsNormalizePolicy(policy string) string {
	switch strings.ToUpper(policy) {
	case "FIRST", "SKIP":
		return "FIRST"
	case "LAST", "UPDATE":
		return "LAST"
	case "BLOCK", "MIN", "MAX", "SUM":
		return strings.ToUpper(policy)
	default:
		return ""
	}
}

func tsReadPoints(txn *badger.Txn, key string) ([]TimeSeriesDataPoint, error) {
	points := []TimeSeriesDataPoint{}
	prefix := tsDataPrefix(key)
	iterator := txn.NewIterator(badger.DefaultIteratorOptions)
	defer iterator.Close()
	for iterator.Seek(prefix); iterator.ValidForPrefix(prefix); iterator.Next() {
		item := iterator.Item()
		keyBytes := item.KeyCopy(nil)
		timestamp, err := strconv.ParseInt(string(keyBytes[len(prefix):]), 10, 64)
		if err != nil {
			continue
		}
		data, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		if len(data) != 16 {
			continue
		}
		points = append(points, TimeSeriesDataPoint{
			Timestamp: timestamp,
			Value:     math.Float64frombits(binary.BigEndian.Uint64(data[8:])),
		})
	}
	sort.Slice(points, func(i, j int) bool { return points[i].Timestamp < points[j].Timestamp })
	return points, nil
}

func tsWritePoint(txn *badger.Txn, key string, point TimeSeriesDataPoint) error {
	data := make([]byte, 16)
	binary.BigEndian.PutUint64(data[:8], uint64(point.Timestamp))
	binary.BigEndian.PutUint64(data[8:], math.Float64bits(point.Value))
	return txn.Set(tsDataKey(key, point.Timestamp), data)
}

func (s *BotreonStore) TSCreate(key string, opts TSCreateOptions) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
		alive, _, err := s.keyIsAliveInTxn(txn, key)
		if err != nil {
			return err
		}
		if alive {
			return errors.New("ERR TSDB: key already exists")
		}
		encoding := strings.ToLower(opts.Encoding)
		if encoding == "" {
			encoding = "compressed"
		}
		if err := txn.Set(TypeOfKeyGet(key), []byte(KeyTypeTimeSeries)); err != nil {
			return err
		}
		meta := &tsMetaData{Retention: opts.Retention, Encoding: encoding}
		if err := txn.Set(tsMetaKey(key), encodeTSMeta(meta)); err != nil {
			return err
		}
		if opts.Labels != nil {
			if err := tsWriteLabels(txn, key, opts.Labels, opts.LabelOrder); err != nil {
				return err
			}
		}
		policy := tsNormalizePolicy(opts.DuplicatePolicy)
		if policy != "" {
			return txn.Set(tsPolicyKey(key), []byte(policy))
		}
		return nil
	}, 30, func() []byte {
		args := [][]byte{[]byte("TS.CREATE"), []byte(key)}
		if opts.Retention > 0 {
			args = append(args, []byte("RETENTION"), []byte(strconv.FormatInt(opts.Retention, 10)))
		}
		if opts.Encoding != "" {
			args = append(args, []byte("ENCODING"), []byte(opts.Encoding))
		}
		if opts.DuplicatePolicy != "" {
			args = append(args, []byte("DUPLICATE_POLICY"), []byte(opts.DuplicatePolicy))
		}
		if len(opts.Labels) > 0 {
			args = append(args, []byte("LABELS"))
			for _, label := range tsOrderedLabelNames(opts.Labels, opts.LabelOrder) {
				args = append(args, []byte(label), []byte(opts.Labels[label]))
			}
		}
		return encodePropagateCommand(args...)
	}())
}

func tsAddSingle(txn *badger.Txn, key string, timestamp int64, value float64, opts TSAddOptions, applyRules bool) error {
	if err := tsAddEnsureType(txn, key); err != nil {
		return err
	}
	meta, err := tsReadMeta(txn, key)
	if err != nil {
		return err
	}
	if opts.Retention > 0 {
		meta.Retention = opts.Retention
	}
	if opts.Encoding != "" {
		meta.Encoding = strings.ToLower(opts.Encoding)
	}
	policy := tsNormalizePolicy(opts.OnDuplicate)
	if policy == "" {
		policy = tsNormalizePolicy(opts.DuplicatePolicy)
	}
	if opts.DuplicatePolicy != "" && policy != "" {
		if err := txn.Set(tsPolicyKey(key), []byte(policy)); err != nil {
			return err
		}
	}
	storedPolicy, err := tsReadPolicy(txn, key)
	if err != nil {
		return err
	}
	if policy == "" {
		policy = tsNormalizePolicy(storedPolicy)
	}
	if policy == "" {
		policy = "BLOCK"
	}
	newSample := true
	if old, err := txn.Get(tsDataKey(key, timestamp)); err == nil {
		newSample = false
		data, valueErr := old.ValueCopy(nil)
		if valueErr != nil {
			return valueErr
		}
		oldValue := math.Float64frombits(binary.BigEndian.Uint64(data[8:]))
		switch policy {
		case "BLOCK":
			return errors.New("ERR TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode")
		case "FIRST":
			return nil
		case "MIN":
			value = math.Min(oldValue, value)
		case "MAX":
			value = math.Max(oldValue, value)
		case "SUM":
			value += oldValue
		}
	} else if !errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}
	if err := tsWritePoint(txn, key, TimeSeriesDataPoint{Timestamp: timestamp, Value: value}); err != nil {
		return err
	}
	if newSample {
		meta.TotalSamples++
	}
	if meta.TotalSamples == 1 {
		meta.FirstTimestamp, meta.LastTimestamp = timestamp, timestamp
	} else {
		meta.FirstTimestamp = min(meta.FirstTimestamp, timestamp)
		meta.LastTimestamp = max(meta.LastTimestamp, timestamp)
	}
	if opts.Labels != nil {
		if err := tsWriteLabels(txn, key, opts.Labels, opts.LabelOrder); err != nil {
			return err
		}
	}
	if meta.Retention > 0 && meta.LastTimestamp-meta.FirstTimestamp > meta.Retention {
		points, err := tsReadPoints(txn, key)
		if err != nil {
			return err
		}
		kept := points[:0]
		minimum := meta.LastTimestamp - meta.Retention
		for _, point := range points {
			if point.Timestamp < minimum {
				if err := txn.Delete(tsDataKey(key, point.Timestamp)); err != nil {
					return err
				}
				meta.TotalSamples--
				continue
			}
			kept = append(kept, point)
		}
		if len(kept) > 0 {
			meta.FirstTimestamp = kept[0].Timestamp
		}
	}
	if err := setEntryPreserveTTL(txn, tsMetaKey(key), encodeTSMeta(meta)); err != nil {
		return err
	}
	if applyRules {
		return tsApplyCompactionRules(txn, key, timestamp)
	}
	return nil
}

func (s *BotreonStore) TSAdd(key string, timestamp int64, value float64, opts TSAddOptions) (int64, error) {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		return tsAddSingle(txn, key, timestamp, value, opts, true)
	}, 30, tsAddPropagateArgs(key, timestamp, value, opts))
	return timestamp, err
}

func tsAggregate(points []TimeSeriesDataPoint, aggregator string) float64 {
	if len(points) == 0 {
		return 0
	}
	aggregator = strings.ToUpper(aggregator)
	switch aggregator {
	case "COUNT":
		return float64(len(points))
	case "FIRST":
		return points[0].Value
	case "LAST":
		return points[len(points)-1].Value
	}
	minValue, maxValue, sum := points[0].Value, points[0].Value, 0.0
	for _, point := range points {
		minValue = math.Min(minValue, point.Value)
		maxValue = math.Max(maxValue, point.Value)
		sum += point.Value
	}
	switch aggregator {
	case "MIN":
		return minValue
	case "MAX":
		return maxValue
	case "RANGE":
		return maxValue - minValue
	case "SUM":
		return sum
	case "AVG":
		return sum / float64(len(points))
	case "STD.P", "STD.S", "VAR.P", "VAR.S":
		mean := sum / float64(len(points))
		variance := 0.0
		for _, point := range points {
			delta := point.Value - mean
			variance += delta * delta
		}
		if strings.HasSuffix(aggregator, ".S") {
			if len(points) == 1 {
				return 0
			}
			variance /= float64(len(points) - 1)
		} else {
			variance /= float64(len(points))
		}
		if strings.HasPrefix(aggregator, "STD") {
			return math.Sqrt(variance)
		}
		return variance
	case "TWA":
		if len(points) == 1 {
			return points[0].Value
		}
		area := 0.0
		for i := 1; i < len(points); i++ {
			dt := float64(points[i].Timestamp - points[i-1].Timestamp)
			area += (points[i-1].Value + points[i].Value) / 2 * dt
		}
		duration := float64(points[len(points)-1].Timestamp - points[0].Timestamp)
		if duration == 0 {
			return points[0].Value
		}
		return area / duration
	default:
		return sum / float64(len(points))
	}
}

func tsApplyCompactionRules(txn *badger.Txn, source string, timestamp int64) error {
	prefix := tsRulePrefix(source)
	iterator := txn.NewIterator(badger.DefaultIteratorOptions)
	defer iterator.Close()
	for iterator.Seek(prefix); iterator.ValidForPrefix(prefix); iterator.Next() {
		item := iterator.Item()
		data, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		parts := strings.Split(string(data), "|")
		if len(parts) != 2 {
			continue
		}
		duration, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || duration <= 0 {
			continue
		}
		dest := string(item.Key()[len(prefix):])
		points, err := tsReadPoints(txn, source)
		if err != nil {
			return err
		}
		activeBucket := timestamp - timestamp%duration
		closed := map[int64][]TimeSeriesDataPoint{}
		for _, point := range points {
			if point.Timestamp >= activeBucket {
				continue
			}
			bucket := point.Timestamp - point.Timestamp%duration
			closed[bucket] = append(closed[bucket], point)
		}
		buckets := make([]int64, 0, len(closed))
		for bucket := range closed {
			buckets = append(buckets, bucket)
		}
		slices.Sort(buckets)
		for _, bucket := range buckets {
			value := tsAggregate(closed[bucket], parts[0])
			if err := tsAddSingle(txn, dest, bucket, value, TSAddOptions{OnDuplicate: "LAST"}, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *BotreonStore) TSRangeWithOptions(key string, opts TSRangeOptions) ([]TimeSeriesDataPoint, error) {
	result := []TimeSeriesDataPoint{}
	err := s.db.View(func(txn *badger.Txn) error {
		if _, err := tsReadMeta(txn, key); err != nil {
			return err
		}
		start, err := parseTimestamp(opts.Start)
		if err != nil {
			return fmt.Errorf("ERR invalid start timestamp: %v", err)
		}
		stop, err := parseTimestamp(opts.Stop)
		if err != nil {
			return fmt.Errorf("ERR invalid stop timestamp: %v", err)
		}
		points, err := tsReadPoints(txn, key)
		if err != nil {
			return err
		}
		filtered := make([]TimeSeriesDataPoint, 0, len(points))
		for _, point := range points {
			if point.Timestamp < start || point.Timestamp > stop {
				continue
			}
			if len(opts.FilterTS) > 0 {
				found := slices.Contains(opts.FilterTS, point.Timestamp)
				if !found {
					continue
				}
			}
			if opts.FilterValueMin != nil && point.Value < *opts.FilterValueMin {
				continue
			}
			if opts.FilterValueMax != nil && point.Value > *opts.FilterValueMax {
				continue
			}
			filtered = append(filtered, point)
		}
		if opts.BucketDuration > 0 {
			buckets := map[int64][]TimeSeriesDataPoint{}
			for _, point := range filtered {
				bucket := point.Timestamp - point.Timestamp%opts.BucketDuration
				buckets[bucket] = append(buckets[bucket], point)
			}
			keys := make([]int64, 0, len(buckets))
			for bucket := range buckets {
				keys = append(keys, bucket)
			}
			slices.Sort(keys)
			for _, bucket := range keys {
				result = append(result, TimeSeriesDataPoint{
					Timestamp: bucket,
					Value:     tsAggregate(buckets[bucket], opts.Aggregator),
				})
			}
		} else {
			result = filtered
		}
		if opts.Count == 0 {
			result = []TimeSeriesDataPoint{}
		} else if opts.Count > 0 && int64(len(result)) > opts.Count {
			result = result[:opts.Count]
		}
		return nil
	})
	return result, err
}

func (s *BotreonStore) TSRange(key, start, stop string, count int64) ([]TimeSeriesDataPoint, error) {
	if count == 0 {
		count = -1 // store 旧 API 约定 0=不限量；server 的 COUNT 0 在参数层拒绝。
	}
	return s.TSRangeWithOptions(key, TSRangeOptions{Start: start, Stop: stop, Count: count})
}

func (s *BotreonStore) TSRevRangeWithOptions(key string, opts TSRangeOptions) ([]TimeSeriesDataPoint, error) {
	requestedCount := opts.Count
	opts.Count = -1
	points, err := s.TSRangeWithOptions(key, opts)
	if err != nil {
		return nil, err
	}
	sort.Slice(points, func(i, j int) bool { return points[i].Timestamp > points[j].Timestamp })
	if requestedCount == 0 {
		return []TimeSeriesDataPoint{}, nil
	}
	if requestedCount > 0 && int64(len(points)) > requestedCount {
		points = points[:requestedCount]
	}
	return points, nil
}

func (s *BotreonStore) TSRevRange(key, start, stop string, count int64) ([]TimeSeriesDataPoint, error) {
	if count == 0 {
		count = -1
	}
	points, err := s.TSRevRangeWithOptions(key, TSRangeOptions{Start: start, Stop: stop, Count: count})
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return []TimeSeriesDataPoint{}, nil
	}
	if count > 0 && int64(len(points)) > count {
		points = points[:count]
	}
	return points, nil
}

func (s *BotreonStore) TSLabelsWithOrder(key string) (map[string]string, []string, error) {
	labels := map[string]string{}
	order := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		if _, err := tsReadMeta(txn, key); err != nil {
			return err
		}
		var err error
		labels, err = tsReadLabels(txn, key)
		if err != nil {
			return err
		}
		order, err = tsReadLabelOrder(txn, key, labels)
		return err
	})
	return labels, order, err
}

func (s *BotreonStore) TSLabels(key string) (map[string]string, error) {
	labels, _, err := s.TSLabelsWithOrder(key)
	return labels, err
}

func tsMatchFilters(labels map[string]string, filters []string) bool {
	for _, filter := range filters {
		name, expected, found := strings.Cut(filter, "=")
		if !found {
			return false
		}
		actual, exists := labels[name]
		if strings.HasPrefix(expected, "(") && strings.HasSuffix(expected, ")") {
			expected = strings.TrimSuffix(strings.TrimPrefix(expected, "("), ")")
			matched := false
			for candidate := range strings.SplitSeq(expected, "|") {
				if actual == candidate && exists {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
			continue
		}
		if expected == "" {
			if exists {
				return false
			}
			continue
		}
		if !exists || actual != expected {
			return false
		}
	}
	return true
}

func (s *BotreonStore) TSQueryIndex(filters []string) ([]string, error) {
	keys := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		iterator := txn.NewIterator(badger.DefaultIteratorOptions)
		defer iterator.Close()
		prefix := []byte(prefixTS)
		for iterator.Seek(prefix); iterator.ValidForPrefix(prefix); iterator.Next() {
			keyBytes := iterator.Item().KeyCopy(nil)
			if !strings.HasSuffix(string(keyBytes), ":meta") {
				continue
			}
			key := string(keyBytes[len(prefixTS) : len(keyBytes)-len(":meta")])
			labels, err := tsReadLabels(txn, key)
			if err != nil {
				return err
			}
			if tsMatchFilters(labels, filters) {
				keys = append(keys, key)
			}
		}
		return nil
	})
	sort.Strings(keys)
	return keys, err
}

func tsInfoInTxn(txn *badger.Txn, key string) (*TimeSeriesInfo, error) {
	meta, err := tsReadMeta(txn, key)
	if err != nil {
		return nil, err
	}
	labels, err := tsReadLabels(txn, key)
	if err != nil {
		return nil, err
	}
	policy, err := tsReadPolicy(txn, key)
	if err != nil {
		return nil, err
	}
	labelOrder, err := tsReadLabelOrder(txn, key, labels)
	if err != nil {
		return nil, err
	}
	info := &TimeSeriesInfo{
		TotalSamples:    meta.TotalSamples,
		MemoryUsage:     4856 + meta.TotalSamples*88,
		FirstTimestamp:  meta.FirstTimestamp,
		LastTimestamp:   meta.LastTimestamp,
		RetentionTime:   meta.Retention,
		Encoding:        strings.ToLower(meta.Encoding),
		ChunkCount:      max(1, (meta.TotalSamples+127)/128),
		ChunkSize:       4096,
		Labels:          labels,
		LabelOrder:      labelOrder,
		DuplicatePolicy: policy,
		Rules:           []TimeSeriesRuleInfo{},
	}
	prefix := tsRulePrefix(key)
	iterator := txn.NewIterator(badger.DefaultIteratorOptions)
	defer iterator.Close()
	for iterator.Seek(prefix); iterator.ValidForPrefix(prefix); iterator.Next() {
		item := iterator.Item()
		data, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		parts := strings.Split(string(data), "|")
		if len(parts) != 2 {
			continue
		}
		duration, _ := strconv.ParseInt(parts[1], 10, 64)
		info.Rules = append(info.Rules, TimeSeriesRuleInfo{
			DestKey: string(item.Key()[len(prefix):]), BucketDuration: duration, Aggregator: parts[0],
		})
	}
	allRules := txn.NewIterator(badger.DefaultIteratorOptions)
	defer allRules.Close()
	rulePrefix := []byte(prefixTS + "rule:")
	for allRules.Seek(rulePrefix); allRules.ValidForPrefix(rulePrefix); allRules.Next() {
		if strings.HasSuffix(string(allRules.Item().Key()), ":"+key) {
			ruleName := string(allRules.Item().Key()[len(rulePrefix):])
			info.SourceKey = strings.TrimSuffix(ruleName, ":"+key)
			break
		}
	}
	return info, nil
}

// ReadTimeSeriesInfoInTxn exposes metadata for the single-snapshot RDB encoder.
func ReadTimeSeriesInfoInTxn(txn *badger.Txn, key string) (*TimeSeriesInfo, error) {
	return tsInfoInTxn(txn, key)
}

func (s *BotreonStore) TSInfo(key string) (*TimeSeriesInfo, error) {
	var info *TimeSeriesInfo
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		info, err = tsInfoInTxn(txn, key)
		return err
	})
	return info, err
}

func (s *BotreonStore) TSIncrBy(key string, timestamp int64, value float64, opts TSAddOptions) (int64, error) {
	if timestamp == 0 || timestamp == -1 {
		timestamp = time.Now().UnixMilli()
	}
	current := 0.0
	point, err := s.TSGet(key)
	if err == nil {
		current = point.Value
	} else if !errors.Is(err, ErrKeyNotFound) {
		return 0, err
	}
	opts.OnDuplicate = "LAST"
	return s.TSAdd(key, timestamp, current+value, opts)
}

// RestoreTimeSeries restores samples and metadata from the extended type-16 representation.
func (s *BotreonStore) RestoreTimeSeries(key string, points []TimeSeriesDataPoint, info *TimeSeriesInfo) error {
	if info == nil {
		info = &TimeSeriesInfo{}
	}
	opts := TSAddOptions{
		Retention: info.RetentionTime, Encoding: info.Encoding, DuplicatePolicy: info.DuplicatePolicy,
		Labels: info.Labels, LabelOrder: info.LabelOrder,
	}
	if len(points) == 0 {
		if err := s.TSCreate(key, TSCreateOptions{
			Retention: info.RetentionTime, Encoding: info.Encoding, DuplicatePolicy: info.DuplicatePolicy,
			Labels: info.Labels, LabelOrder: info.LabelOrder,
		}); err != nil {
			return err
		}
	}
	for _, point := range points {
		if _, err := s.TSAdd(key, point.Timestamp, point.Value, opts); err != nil {
			return err
		}
	}
	for _, rule := range info.Rules {
		if err := s.RestoreTimeSeriesRule(key, rule.DestKey, rule.Aggregator, rule.BucketDuration); err != nil {
			return err
		}
	}
	return nil
}

// RestoreTimeSeriesRule writes a rule without destination-order validation for RDB/DUMP restore.
func (s *BotreonStore) RestoreTimeSeriesRule(sourceKey, destKey, aggregator string, bucketDuration int64) error {
	unlock := s.keyLockMgr.LockMulti([]string{sourceKey, destKey})
	defer unlock()
	value := fmt.Sprintf("%s|%d", strings.ToUpper(aggregator), bucketDuration)
	return s.retryUpdate(func(txn *badger.Txn) error {
		return txn.Set(tsRuleKey(sourceKey, destKey), []byte(value))
	}, 30, encodePropagateCommand(
		[]byte("TS.CREATERULE"), []byte(sourceKey), []byte(destKey),
		[]byte("AGGREGATION"), []byte(aggregator), []byte(strconv.FormatInt(bucketDuration, 10)),
	))
}

func (s *BotreonStore) TSAddRule(sourceKey, destKey, aggregator string, bucketDuration int64) error {
	agg := strings.ToUpper(aggregator)
	if !validAggregators[agg] {
		return fmt.Errorf("ERR unknown aggregator '%s'", aggregator)
	}
	if bucketDuration <= 0 {
		return errors.New("ERR bucket duration must be positive")
	}
	unlock := s.keyLockMgr.LockMulti([]string{sourceKey, destKey})
	defer unlock()
	return s.retryUpdate(func(txn *badger.Txn) error {
		if _, err := tsReadMeta(txn, sourceKey); err != nil {
			return err
		}
		if _, err := tsReadMeta(txn, destKey); err != nil {
			return err
		}
		if _, err := txn.Get(tsRuleKey(sourceKey, destKey)); err == nil {
			return errors.New("ERR TSDB: the destination key already has a src rule")
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		value := fmt.Sprintf("%s|%d", agg, bucketDuration)
		return txn.Set(tsRuleKey(sourceKey, destKey), []byte(value))
	}, 30, encodePropagateCommand(
		[]byte("TS.CREATERULE"), []byte(sourceKey), []byte(destKey),
		[]byte("AGGREGATION"), []byte(aggregator), []byte(strconv.FormatInt(bucketDuration, 10)),
	))
}
