package server

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

func tsArity(command string) proto.RESP {
	return proto.NewError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(command)))
}

func tsMissingKey() proto.RESP { return proto.NewError("ERR TSDB: the key does not exist") }

func tsWrongType() proto.RESP {
	return proto.NewError("ERR WRONGTYPE Operation against a key holding the wrong kind of value")
}

func tsCommandError(err error) proto.RESP {
	if errors.Is(err, store.ErrWrongType) {
		return tsWrongType()
	}
	if errors.Is(err, store.ErrKeyNotFound) {
		return tsMissingKey()
	}
	return wrapLogError(err)
}

func tsPoint(point store.TimeSeriesDataPoint, resp3 bool) proto.RESP {
	if resp3 {
		return &proto.NestedArray{Elems: []proto.RESP{proto.NewInteger(point.Timestamp), &proto.Double{Value: point.Value}}}
	}
	return &proto.NestedArray{Elems: []proto.RESP{
		proto.NewInteger(point.Timestamp),
		proto.NewSimpleString(strconv.FormatFloat(point.Value, 'f', -1, 64)),
	}}
}

func tsPoints(points []store.TimeSeriesDataPoint, resp3 bool) proto.RESP {
	elems := make([]proto.RESP, len(points))
	for i, point := range points {
		elems[i] = tsPoint(point, resp3)
	}
	return &proto.NestedArray{Elems: elems}
}

func tsLabels(labels map[string]string, selected []string, resp3 bool, order ...[]string) proto.RESP {
	if resp3 {
		elems := []proto.RESP{}
		if selected == nil {
			if len(order) > 0 {
				selected = order[0]
			} else {
				keys := make([]string, 0, len(labels))
				for key := range labels {
					keys = append(keys, key)
				}
				sort.Strings(keys)
				selected = keys
			}
		}
		for _, key := range selected {
			value, exists := labels[key]
			elems = append(elems, proto.NewBulkString([]byte(key)))
			if exists {
				elems = append(elems, proto.NewBulkString([]byte(value)))
			} else {
				elems = append(elems, nilBulkString(3))
			}
		}
		return &proto.Map{Elems: elems}
	}
	elems := []proto.RESP{}
	if selected == nil {
		if len(order) > 0 {
			selected = order[0]
		} else {
			keys := make([]string, 0, len(labels))
			for key := range labels {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			selected = keys
		}
	}
	for _, key := range selected {
		value, exists := labels[key]
		valueRESP := nilBulkString(2)
		if exists {
			valueRESP = proto.NewBulkString([]byte(value))
		}
		elems = append(elems, &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte(key)), valueRESP,
		}})
	}
	return &proto.NestedArray{Elems: elems}
}

func tsSeriesResult(key string, labels map[string]string, selected []string, data proto.RESP, resp3 bool,
	multiRange bool, aggregator string, order []string) proto.RESP {
	labelRESP := tsLabels(labels, selected, resp3, order)
	if resp3 {
		valueElems := []proto.RESP{labelRESP}
		if multiRange {
			aggregators := []proto.RESP{}
			if aggregator != "" {
				aggregators = append(aggregators, proto.NewBulkString([]byte(aggregator)))
			}
			valueElems = append(valueElems, &proto.Map{Elems: []proto.RESP{
				proto.NewBulkString([]byte("aggregators")), &proto.NestedArray{Elems: aggregators},
			}})
		}
		valueElems = append(valueElems, data)
		return &proto.Map{Elems: []proto.RESP{
			proto.NewBulkString([]byte(key)), &proto.NestedArray{Elems: valueElems},
		}}
	}
	return &proto.NestedArray{Elems: []proto.RESP{proto.NewBulkString([]byte(key)), labelRESP, data}}
}

func tsParseLabels(args [][]byte, start int, labels map[string]string, order ...*[]string) int {
	i := start
	for i+1 < len(args) {
		name := string(args[i])
		labels[name] = string(args[i+1])
		if len(order) > 0 {
			*order[0] = append(*order[0], name)
		}
		i += 2
	}
	return i
}

func (h *Handler) handleTS_CREATE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return tsArity("TS.CREATE")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	opts := store.TSCreateOptions{}
	for i := 1; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "RETENTION":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			value, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || value < 0 {
				return proto.NewError("ERR invalid RETENTION value")
			}
			opts.Retention = value
			i++
		case "ENCODING":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			opts.Encoding = string(args[i+1])
			i++
		case "DUPLICATE_POLICY":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			opts.DuplicatePolicy = string(args[i+1])
			i++
		case "LABELS":
			opts.Labels = map[string]string{}
			i = tsParseLabels(args, i+1, opts.Labels, &opts.LabelOrder) - 1
		default:
			// RedisTimeSeries 1.12 ignores unknown CREATE options.
		}
	}
	if err := h.Db.TSCreate(key, opts); err != nil {
		return tsCommandError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.OK
}

func (h *Handler) handleTS_ADD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return tsArity("TS.ADD")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	timestamp, err := tsParseTimestampArg(args[1])
	if err != nil {
		return proto.NewError("ERR TSDB: invalid timestamp")
	}
	value, err := strconv.ParseFloat(string(args[2]), 64)
	if err != nil {
		return proto.NewError("ERR TSDB: invalid value")
	}
	opts := store.TSAddOptions{}
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "ON_DUPLICATE", "DUPLICATE_POLICY":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			if strings.ToUpper(string(args[i])) == "ON_DUPLICATE" {
				opts.OnDuplicate = string(args[i+1])
			} else {
				opts.DuplicatePolicy = string(args[i+1])
			}
			i++
		case "RETENTION":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			retention, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || retention < 0 {
				return proto.NewError("ERR invalid RETENTION value")
			}
			opts.Retention = retention
			i++
		case "ENCODING":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			opts.Encoding = string(args[i+1])
			i++
		case "LABELS":
			opts.Labels = map[string]string{}
			i = tsParseLabels(args, i+1, opts.Labels, &opts.LabelOrder) - 1
		default:
			return proto.NewError(fmt.Sprintf("ERR unsupported option '%s'", string(args[i])))
		}
	}
	ts, err := h.Db.TSAdd(key, timestamp, value, opts)
	if errors.Is(err, store.ErrWrongType) {
		return proto.NewError("ERR TSDB: the key is not a TSDB key")
	}
	if err != nil {
		return tsCommandError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewInteger(ts)
}

func tsParseTimestampArg(arg []byte) (int64, error) {
	if string(arg) == "*" {
		return time.Now().UnixMilli(), nil
	}
	return strconv.ParseInt(string(arg), 10, 64)
}

func (h *Handler) handleTS_GET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return tsArity("TS.GET")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	point, err := h.Db.TSGet(key)
	if errors.Is(err, store.ErrKeyNotFound) {
		if _, infoErr := h.Db.TSInfo(key); infoErr == nil {
			return &proto.NestedArray{Elems: []proto.RESP{}}
		}
		return tsMissingKey()
	}
	if err != nil {
		return tsCommandError(err)
	}
	return tsPoint(*point, state.respVersion == 3)
}

func (h *Handler) handleTS_RANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleTSRange(state, args, remoteAddr, false)
}

func (h *Handler) handleTS_REVRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleTSRange(state, args, remoteAddr, true)
}

func (h *Handler) handleTSRange(state *connState, args [][]byte, remoteAddr string, reverse bool) proto.RESP {
	if len(args) < 3 {
		if reverse {
			return tsArity("TS.REVRANGE")
		}
		return tsArity("TS.RANGE")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	opts, err := tsParseRangeOptions(args[1:])
	if err != nil {
		return proto.NewError(err.Error())
	}
	var points []store.TimeSeriesDataPoint
	if reverse {
		points, err = h.Db.TSRevRangeWithOptions(key, opts)
	} else {
		points, err = h.Db.TSRangeWithOptions(key, opts)
	}
	if err != nil {
		return tsCommandError(err)
	}
	return tsPoints(points, state.respVersion == 3)
}

func tsIsRangeOption(arg []byte) bool {
	switch strings.ToUpper(string(arg)) {
	case "COUNT", "AGGREGATION", "FILTER_BY_TS", "FILTER_BY_VALUE", "WITHLABELS", "SELECTED_LABELS":
		return true
	default:
		return false
	}
}

func tsParseRangeOptions(args [][]byte) (store.TSRangeOptions, error) {
	opts := store.TSRangeOptions{Start: string(args[0]), Stop: string(args[1]), Count: -1}
	for i := 2; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "COUNT":
			if i+1 >= len(args) {
				return opts, errors.New("ERR syntax error")
			}
			count, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || count <= 0 {
				return opts, errors.New("ERR TSDB: Invalid COUNT value")
			}
			opts.Count = count
			i++
		case "AGGREGATION":
			if i+2 >= len(args) {
				return opts, errors.New("ERR syntax error")
			}
			opts.Aggregator = string(args[i+1])
			duration, err := strconv.ParseInt(string(args[i+2]), 10, 64)
			if err != nil || duration <= 0 {
				return opts, errors.New("ERR invalid bucket duration")
			}
			opts.BucketDuration = duration
			i += 2
		case "FILTER_BY_TS":
			for i+1 < len(args) {
				timestamp, err := strconv.ParseInt(string(args[i+1]), 10, 64)
				if err != nil {
					return opts, errors.New("ERR invalid timestamp")
				}
				opts.FilterTS = append(opts.FilterTS, timestamp)
				i++
			}
		case "WITHLABELS":
			// 由多 series 外层处理。
		case "SELECTED_LABELS":
			for i+1 < len(args) && !tsIsRangeOption(args[i+1]) {
				i++
			}
		case "FILTER_BY_VALUE":
			if i+2 >= len(args) {
				return opts, errors.New("ERR syntax error")
			}
			minimum, err := strconv.ParseFloat(string(args[i+1]), 64)
			if err != nil {
				return opts, errors.New("ERR invalid value")
			}
			maximum, err := strconv.ParseFloat(string(args[i+2]), 64)
			if err != nil {
				return opts, errors.New("ERR invalid value")
			}
			opts.FilterValueMin, opts.FilterValueMax = &minimum, &maximum
			i += 2
		default:
			return opts, errors.New("ERR syntax error")
		}
	}
	return opts, nil
}

func (h *Handler) handleTS_DEL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 3 {
		return tsArity("TS.DEL")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	deleted, err := h.Db.TSDel(key, string(args[1]), string(args[2]))
	if err != nil {
		return tsCommandError(err)
	}
	if deleted > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(deleted)
}

func (h *Handler) handleTS_INFO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return tsArity("TS.INFO")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	info, err := h.Db.TSInfo(key)
	if err != nil {
		return tsCommandError(err)
	}
	return tsInfoRESP(info, state.respVersion == 3)
}

func tsInfoRESP(info *store.TimeSeriesInfo, resp3 bool) proto.RESP {
	elems := []proto.RESP{}
	add := func(key string, value proto.RESP) {
		elems = append(elems, proto.NewSimpleString(key), value)
	}
	add("totalSamples", proto.NewInteger(info.TotalSamples))
	add("memoryUsage", proto.NewInteger(info.MemoryUsage))
	add("firstTimestamp", proto.NewInteger(info.FirstTimestamp))
	add("lastTimestamp", proto.NewInteger(info.LastTimestamp))
	add("retentionTime", proto.NewInteger(info.RetentionTime))
	add("chunkCount", proto.NewInteger(info.ChunkCount))
	add("chunkSize", proto.NewInteger(4096))
	add("chunkType", proto.NewSimpleString(info.Encoding))
	if info.DuplicatePolicy == "" {
		if resp3 {
			add("duplicatePolicy", &proto.Null{})
		} else {
			add("duplicatePolicy", proto.NewBulkString(nil))
		}
	} else {
		add("duplicatePolicy", proto.NewSimpleString(info.DuplicatePolicy))
	}
	if resp3 {
		add("labels", tsLabels(info.Labels, nil, true, info.LabelOrder))
	} else {
		add("labels", tsLabels(info.Labels, nil, false, info.LabelOrder))
	}
	if info.SourceKey == "" {
		if resp3 {
			add("sourceKey", &proto.Null{})
		} else {
			add("sourceKey", proto.NewBulkString(nil))
		}
	} else {
		add("sourceKey", proto.NewBulkString([]byte(info.SourceKey)))
	}
	rules := []proto.RESP{}
	for _, rule := range info.Rules {
		if resp3 {
			rules = append(rules, proto.NewBulkString([]byte(rule.DestKey)), &proto.NestedArray{Elems: []proto.RESP{
				proto.NewInteger(rule.BucketDuration), proto.NewSimpleString(rule.Aggregator), proto.NewInteger(0),
			}})
		} else {
			rules = append(rules, &proto.NestedArray{Elems: []proto.RESP{
				proto.NewBulkString([]byte(rule.DestKey)), proto.NewInteger(rule.BucketDuration),
				proto.NewSimpleString(rule.Aggregator), proto.NewInteger(0),
			}})
		}
	}
	if resp3 {
		add("rules", &proto.Map{Elems: rules})
	} else {
		add("rules", &proto.NestedArray{Elems: rules})
	}
	add("ignoreMaxTimeDiff", proto.NewInteger(0))
	if resp3 {
		add("ignoreMaxValDiff", &proto.Double{Value: 0})
		return &proto.Map{Elems: elems}
	}
	add("ignoreMaxValDiff", proto.NewBulkString([]byte("0")))
	return &proto.NestedArray{Elems: elems}
}

func (h *Handler) handleTS_LEN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return tsArity("TS.LEN")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	length, err := h.Db.TSLen(key)
	if err != nil {
		return tsCommandError(err)
	}
	return proto.NewInteger(length)
}

func (h *Handler) handleTS_MGET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	filters, selected, err := tsParseMultiFilter(args)
	if err != nil {
		return tsArity("TS.MGET")
	}
	keys, err := h.Db.TSQueryIndex(filters)
	if err != nil {
		return tsCommandError(err)
	}
	elems := []proto.RESP{}
	for _, key := range keys {
		labels, labelOrder, err := h.Db.TSLabelsWithOrder(key)
		if err != nil {
			return tsCommandError(err)
		}
		point, err := h.Db.TSGet(key)
		data := proto.RESP(&proto.NestedArray{Elems: []proto.RESP{}})
		if err == nil {
			data = tsPoint(*point, state.respVersion == 3)
		} else if !errors.Is(err, store.ErrKeyNotFound) {
			return tsCommandError(err)
		}
		result := tsSeriesResult(key, labels, selected, data, state.respVersion == 3, false, "", labelOrder)
		if state.respVersion == 3 {
			elems = append(elems, result.(*proto.Map).Elems...)
		} else {
			elems = append(elems, result)
		}
	}
	if state.respVersion == 3 {
		return &proto.Map{Elems: elems}
	}
	return &proto.NestedArray{Elems: elems}
}

func tsParseMultiFilter(args [][]byte) ([]string, []string, error) {
	selected := []string{}
	for i := 0; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "WITHLABELS":
			selected = nil
		case "SELECTED_LABELS":
			selected = []string{}
			for i+1 < len(args) && !strings.EqualFold(string(args[i+1]), "FILTER") {
				selected = append(selected, string(args[i+1]))
				i++
			}
		case "FILTER":
			if i+1 >= len(args) {
				return nil, nil, errors.New("missing filter")
			}
			filters := make([]string, len(args)-i-1)
			for j, arg := range args[i+1:] {
				filters[j] = string(arg)
			}
			return filters, selected, nil
		case "LATEST":
		default:
			return nil, nil, errors.New("syntax error")
		}
	}
	return nil, nil, errors.New("missing filter")
}

func (h *Handler) handleTS_MRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleTSMultiRange(state, args, remoteAddr, false)
}

func (h *Handler) handleTS_MREVRANGE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleTSMultiRange(state, args, remoteAddr, true)
}

func (h *Handler) handleTSMultiRange(state *connState, args [][]byte, remoteAddr string, reverse bool) proto.RESP {
	if len(args) < 3 {
		if reverse {
			return tsArity("TS.MREVRANGE")
		}
		return tsArity("TS.MRANGE")
	}
	filterIndex := -1
	for i, arg := range args {
		if strings.EqualFold(string(arg), "FILTER") {
			filterIndex = i
			break
		}
	}
	if filterIndex < 0 || filterIndex+1 >= len(args) {
		return tsArity("TS.MRANGE")
	}
	rangeArgs := append([][]byte{args[0], args[1]}, args[2:filterIndex]...)
	opts, err := tsParseRangeOptions(rangeArgs)
	if err != nil {
		return proto.NewError(err.Error())
	}
	selected := []string(nil)
	withLabels := false
	for i := 2; i < filterIndex; i++ {
		switch strings.ToUpper(string(args[i])) {
		case "WITHLABELS":
			withLabels = true
		case "SELECTED_LABELS":
			selected = []string{}
			for i+1 < filterIndex && !tsIsRangeOption(args[i+1]) {
				selected = append(selected, string(args[i+1]))
				i++
			}
		case "COUNT", "FILTER_BY_VALUE":
			i++
		case "AGGREGATION":
			i += 2
		}
	}
	filters := make([]string, len(args)-filterIndex-1)
	for i, arg := range args[filterIndex+1:] {
		filters[i] = string(arg)
	}
	keys, err := h.Db.TSQueryIndex(filters)
	if err != nil {
		return tsCommandError(err)
	}
	elems := []proto.RESP{}
	for _, key := range keys {
		labels, labelOrder, err := h.Db.TSLabelsWithOrder(key)
		if err != nil {
			return tsCommandError(err)
		}
		var points []store.TimeSeriesDataPoint
		if reverse {
			points, err = h.Db.TSRevRangeWithOptions(key, opts)
		} else {
			points, err = h.Db.TSRangeWithOptions(key, opts)
		}
		if err != nil {
			return tsCommandError(err)
		}
		labelSelection := selected
		if !withLabels && selected == nil {
			labelSelection = []string{}
		}
		result := tsSeriesResult(key, labels, labelSelection, tsPoints(points, state.respVersion == 3),
			state.respVersion == 3, true, opts.Aggregator, labelOrder)
		if state.respVersion == 3 {
			elems = append(elems, result.(*proto.Map).Elems...)
		} else {
			elems = append(elems, result)
		}
	}
	if state.respVersion == 3 {
		return &proto.Map{Elems: elems}
	}
	return &proto.NestedArray{Elems: elems}
}

func (h *Handler) handleTS_QUERYINDEX(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return tsArity("TS.QUERYINDEX")
	}
	filters := make([]string, len(args))
	for i, arg := range args {
		filters[i] = string(arg)
	}
	keys, err := h.Db.TSQueryIndex(filters)
	if err != nil {
		return tsCommandError(err)
	}
	if state.respVersion == 3 {
		elems := make([]proto.RESP, len(keys))
		for i, key := range keys {
			elems[i] = proto.NewBulkString([]byte(key))
		}
		return &proto.Set{Elems: elems}
	}
	arr := make([][]byte, len(keys))
	for i, key := range keys {
		arr[i] = []byte(key)
	}
	return &proto.Array{Args: arr}
}

func (h *Handler) handleTS_MADD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 || len(args)%3 != 0 {
		return tsArity("TS.MADD")
	}
	results := make([]proto.RESP, len(args)/3)
	for i := 0; i < len(args); i += 3 {
		key := string(args[i])
		timestamp, err := tsParseTimestampArg(args[i+1])
		if err != nil {
			results[i/3] = proto.NewError("ERR TSDB: invalid timestamp")
			continue
		}
		value, err := strconv.ParseFloat(string(args[i+2]), 64)
		if err != nil {
			results[i/3] = proto.NewError("ERR TSDB: invalid value")
			continue
		}
		if _, err := h.Db.TSInfo(key); err != nil {
			results[i/3] = proto.NewError("ERR TSDB: the key is not a TSDB key")
			continue
		}
		ts, err := h.Db.TSAdd(key, timestamp, value, store.TSAddOptions{})
		if err != nil {
			if errors.Is(err, store.ErrWrongType) {
				results[i/3] = proto.NewError("ERR TSDB: the key is not a TSDB key")
			} else {
				results[i/3] = proto.NewError(err.Error())
			}
			continue
		}
		h.markDirtyKeys(state, key)
		results[i/3] = proto.NewInteger(ts)
	}
	return &proto.NestedArray{Elems: results}
}

func (h *Handler) handleTS_INCRBY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return tsArity("TS.INCRBY")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	value, err := strconv.ParseFloat(string(args[1]), 64)
	if err != nil {
		return proto.NewError("ERR TSDB: invalid value")
	}
	timestamp := time.Now().UnixMilli()
	opts := store.TSAddOptions{}
	for i := 2; i < len(args); i++ {
		switch strings.ToUpper(string(args[i])) {
		case "TIMESTAMP":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			timestamp, err = tsParseTimestampArg(args[i+1])
			if err != nil {
				return proto.NewError("ERR TSDB: invalid timestamp")
			}
			i++
		case "RETENTION":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			opts.Retention, err = strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || opts.Retention < 0 {
				return proto.NewError("ERR invalid RETENTION value")
			}
			i++
		case "DUPLICATE_POLICY":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			opts.DuplicatePolicy = string(args[i+1])
			i++
		case "LABELS":
			opts.Labels = map[string]string{}
			i = tsParseLabels(args, i+1, opts.Labels, &opts.LabelOrder) - 1
		default:
			return proto.NewError(fmt.Sprintf("ERR unsupported option '%s'", string(args[i])))
		}
	}
	ts, err := h.Db.TSIncrBy(key, timestamp, value, opts)
	if err != nil {
		return tsCommandError(err)
	}
	h.markDirtyKeys(state, key)
	return proto.NewInteger(ts)
}

func (h *Handler) handleTS_CREATERULE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 5 {
		return tsArity("TS.CREATERULE")
	}
	sourceKey, destKey := string(args[0]), string(args[1])
	if !strings.EqualFold(string(args[2]), "AGGREGATION") {
		return proto.NewError("ERR syntax error")
	}
	duration, err := strconv.ParseInt(string(args[4]), 10, 64)
	if err != nil {
		return proto.NewError("ERR invalid bucket duration")
	}
	if err := h.Db.TSAddRule(sourceKey, destKey, string(args[3]), duration); err != nil {
		return tsCommandError(err)
	}
	h.markDirtyKeys(state, sourceKey, destKey)
	return proto.OK
}

func (h *Handler) handleTS_DELETERULE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 2 {
		return tsArity("TS.DELETERULE")
	}
	sourceKey, destKey := string(args[0]), string(args[1])
	if err := h.Db.TSDelRule(sourceKey, destKey, "", 0); err != nil {
		return tsCommandError(err)
	}
	h.markDirtyKeys(state, sourceKey, destKey)
	return proto.OK
}
