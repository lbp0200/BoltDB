package server

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

func TestTimeSeriesAudit_DuplicatePoliciesAndShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	keyAuditExec(t, handler, state, "TS.CREATE", "ts", "DUPLICATE_POLICY", "LAST", "LABELS", "sensor", "1", "room", "kitchen")
	assert.Equal(t, int64(100), shapeInteger(t, keyAuditExec(t, handler, state, "TS.ADD", "ts", "100", "1")))
	assert.Equal(t, int64(100), shapeInteger(t, keyAuditExec(t, handler, state, "TS.ADD", "ts", "100", "2")))
	point, ok := keyAuditExec(t, handler, state, "TS.GET", "ts").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, int64(100), int64(*point.Elems[0].(*proto.Integer)))
	assert.Equal(t, "2", string(*point.Elems[1].(*proto.SimpleString)))
	keyAuditExec(t, handler, state, "TS.CREATE", "block")
	keyAuditExec(t, handler, state, "TS.ADD", "block", "1", "1")
	assert.Equal(t,
		"ERR TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode",
		keyAuditErr(t, keyAuditExec(t, handler, state, "TS.ADD", "block", "1", "2")))
	keyAuditExec(t, handler, state, "TS.ADD", "once", "100", "1")
	keyAuditExec(t, handler, state, "TS.ADD", "once", "100", "2", "ON_DUPLICATE", "LAST")
	assert.Equal(t,
		"ERR TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode",
		keyAuditErr(t, keyAuditExec(t, handler, state, "TS.ADD", "once", "100", "3")))
	missing, ok := keyAuditExec(t, handler, state, "TS.MADD", "new", "1", "1").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, "ERR TSDB: the key is not a TSDB key", string(*missing.Elems[0].(*proto.Error)))
}

func TestTimeSeriesAudit_LabelsQueryAndRESP3(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	keyAuditExec(t, handler, state, "TS.CREATE", "ts", "LABELS", "sensor", "1", "room", "kitchen")
	keyAuditExec(t, handler, state, "TS.ADD", "ts", "100", "1")

	basic, ok := keyAuditExec(t, handler, state, "TS.MGET", "FILTER", "sensor=1").(*proto.NestedArray)
	assert.True(t, ok)
	series := basic.Elems[0].(*proto.NestedArray)
	assert.Equal(t, 0, len(series.Elems[1].(*proto.NestedArray).Elems))
	state.respVersion = 3
	withLabels := keyAuditExec(t, handler, state, "TS.MGET", "WITHLABELS", "FILTER", "sensor=1").(*proto.Map)
	assert.Equal(t, 2, len(withLabels.Elems))
	values := withLabels.Elems[1].(*proto.NestedArray)
	labels := values.Elems[0].(*proto.Map)
	assert.Equal(t, "sensor", string(*labels.Elems[0].(*proto.BulkString)))
	assert.Equal(t, "room", string(*labels.Elems[2].(*proto.BulkString)))
	_, ok = keyAuditExec(t, handler, state, "TS.QUERYINDEX", "sensor=1").(*proto.Set)
	assert.True(t, ok)
}

func TestTimeSeriesAudit_RangeAggregationAndIncr(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	for _, sample := range []struct {
		ts, value string
	}{{"100", "1"}, {"200", "3"}, {"300", "5"}} {
		keyAuditExec(t, handler, state, "TS.ADD", "ts", sample.ts, sample.value)
	}
	aggregated, ok := keyAuditExec(t, handler, state, "TS.RANGE", "ts", "-", "+", "AGGREGATION", "avg", "150").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(aggregated.Elems))
	assert.Equal(t, int64(0), int64(*aggregated.Elems[0].(*proto.NestedArray).Elems[0].(*proto.Integer)))
	assert.Equal(t, int64(100), int64(*keyAuditExec(t, handler, state, "TS.RANGE", "ts", "-", "+", "COUNT", "1").(*proto.NestedArray).Elems[0].(*proto.NestedArray).Elems[0].(*proto.Integer)))
	assert.Equal(t, "ERR TSDB: Invalid COUNT value",
		keyAuditErr(t, keyAuditExec(t, handler, state, "TS.RANGE", "ts", "-", "+", "COUNT", "0")))
	keyAuditExec(t, handler, state, "TS.INCRBY", "ts", "2", "TIMESTAMP", "400")
	point := keyAuditExec(t, handler, state, "TS.GET", "ts").(*proto.NestedArray)
	assert.Equal(t, "7", string(*point.Elems[1].(*proto.SimpleString)))
}

func TestTimeSeriesAudit_CompactionAndMetadataRoundTrip(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	keyAuditExec(t, handler, state, "TS.CREATE", "src", "LABELS", "sensor", "1")
	keyAuditExec(t, handler, state, "TS.CREATE", "dst")
	keyAuditExec(t, handler, state, "TS.CREATERULE", "src", "dst", "AGGREGATION", "avg", "100")
	keyAuditExec(t, handler, state, "TS.ADD", "src", "100", "1")
	keyAuditExec(t, handler, state, "TS.ADD", "src", "150", "3")
	assert.Equal(t, 0, len(keyAuditExec(t, handler, state, "TS.RANGE", "dst", "-", "+").(*proto.NestedArray).Elems))
	keyAuditExec(t, handler, state, "TS.ADD", "src", "250", "5")
	points := keyAuditExec(t, handler, state, "TS.RANGE", "dst", "-", "+").(*proto.NestedArray)
	assert.Equal(t, 1, len(points.Elems))
	assert.Equal(t, "2", string(*points.Elems[0].(*proto.NestedArray).Elems[1].(*proto.SimpleString)))

	payload, err := handler.Db.Dump("src")
	assert.NoError(t, err)
	assert.NoError(t, handler.Db.Restore("copy", payload, 0, false))
	info, err := handler.Db.TSInfo("copy")
	assert.NoError(t, err)
	assert.Equal(t, "1", info.Labels["sensor"])
	assert.Equal(t, 1, len(info.Rules))
	assert.Equal(t, "dst", info.Rules[0].DestKey)
	destInfo, err := handler.Db.TSInfo("dst")
	assert.NoError(t, err)
	assert.Equal(t, "copy", destInfo.SourceKey)
}

func TestTimeSeriesAudit_TTLPreserved(t *testing.T) {
	t.Parallel()
	handler, _ := setupTestHandler(t)
	defer handler.Db.Close()
	s := handler.Db
	assert.NoError(t, s.TSCreate("ts", store.TSCreateOptions{}))
	_, err := s.PExpire("ts", 100000)
	assert.NoError(t, err)
	_, err = s.TSAdd("ts", 100, 1, store.TSAddOptions{})
	assert.NoError(t, err)
	ttl, err := s.PTTL("ts")
	assert.NoError(t, err)
	assert.True(t, ttl > 0)
}
