package server

// geo_audit_fixes_test.go — geo 审核报告（docs/audits/geo-code-audit-2026-12-21.md）
// 修复项的 server 层回归（错误文案/arity/RESP 形态/排序）。

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func geoAuditErr(t *testing.T, resp proto.RESP) string {
	t.Helper()
	e, ok := resp.(*proto.Error)
	assert.True(t, ok)
	return string(*e)
}

func geoAuditSetup(t *testing.T) (*Handler, *connState) {
	t.Helper()
	handler, state := setupTestHandler(t)
	sicily := [][]byte{
		[]byte("sicily"),
		[]byte("13.361389"), []byte("38.115556"), []byte("Palermo"),
		[]byte("15.087269"), []byte("37.502669"), []byte("Catania"),
		[]byte("12.434250"), []byte("37.798680"), []byte("Agrigento"),
		[]byte("14.249500"), []byte("40.830000"), []byte("Napoli"),
		[]byte("9.110000"), []byte("39.210000"), []byte("Cagliari"),
		[]byte("15.280000"), []byte("38.190000"), []byte("Siracusa-ok"),
	}
	resp := handler.executeCommand(state, "GEOADD", sicily, "127.0.0.1:12345")
	_, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	return handler, state
}

// TestGeoAudit_Server_ArityAndSyntax 守卫 GEO-09/10/11/12/13/14/15/16/17。
func TestGeoAudit_Server_ArityAndSyntax(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	cases := []struct {
		cmd  string
		args []string
		want string
	}{
		{"GEOADD", []string{"k"}, "ERR wrong number of arguments for 'geoadd' command"},
		{"GEOADD", []string{"k", "13.3", "38.1"}, "ERR wrong number of arguments for 'geoadd' command"},
		{"GEOADD", []string{"k", "13.3", "38.1", "m", "extra"}, "ERR syntax error"},
		{"GEOADD", []string{"k", "13.3", "38.1", "m", "15.0", "37.5"}, "ERR syntax error"},
		{"GEOADD", []string{"k", "NX", "XX", "13.3", "38.1", "m"}, "ERR syntax error"},
		{"GEOADD", []string{"k", "181", "38", "m"},
			"ERR invalid longitude,latitude pair 181.000000,38.000000"},
		{"GEOADD", []string{"k", "13", "90", "m"},
			"ERR invalid longitude,latitude pair 13.000000,90.000000"},
		{"GEOADD", []string{"k", "abc", "38", "m"}, "ERR value is not a valid float"},
		{"GEODIST", []string{"k", "m1"}, "ERR wrong number of arguments for 'geodist' command"},
		{"GEODIST", []string{"k"}, "ERR wrong number of arguments for 'geodist' command"},
		{"GEODIST", []string{"k", "m1", "m2", "unit", "extra"},
			"ERR wrong number of arguments for 'geodist' command"},
		{"GEORADIUS", []string{"k"}, "ERR wrong number of arguments for 'georadius' command"},
		{"GEORADIUS", []string{"k", "15", "37", "200"},
			"ERR wrong number of arguments for 'georadius' command"},
		{"GEORADIUS", []string{"sicily", "15", "37", "200", "km", "FOO"}, "ERR syntax error"},
		{"GEORADIUS", []string{"sicily", "15", "37", "200", "km", "COUNT", "x"},
			"ERR value is not an integer or out of range"},
		{"GEORADIUSBYMEMBER", []string{"sicily", "Catania"},
			"ERR wrong number of arguments for 'georadiusbymember' command"},
		{"GEOSEARCH", []string{"k"}, "ERR wrong number of arguments for 'geosearch' command"},
		{"GEOSEARCH", []string{"k", "FROMLONLAT", "15", "37"},
			"ERR wrong number of arguments for 'geosearch' command"},
		{"GEOSEARCH", []string{"k", "FROMLONLAT", "15", "BYRADIUS", "200", "km"},
			"ERR value is not a valid float"},
		{"GEOSEARCH", []string{"k", "FROMLONLAT", "15", "37", "BYFOO", "200", "km"},
			"ERR syntax error"},
		{"GEOSEARCH", []string{"k", "FROMLONLAT", "15", "37", "BYRADIUS", "-1", "km"},
			"ERR radius cannot be negative"},
		{"GEOSEARCH", []string{"k", "FROMLONLAT", "14", "38", "BYBOX", "-1", "400", "km"},
			"ERR height or width cannot be negative"},
		{"GEOSEARCH", []string{"k", "FROMLONLAT", "14", "38", "BYBOX", "400", "-1", "km"},
			"ERR height or width cannot be negative"},
		{"GEOSEARCH", []string{"k", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "STORE", "x"},
			"ERR syntax error"},
		{"GEOSEARCH", []string{"k", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "FOO"},
			"ERR syntax error"},
		{"GEOSEARCHSTORE", []string{"dest"},
			"ERR wrong number of arguments for 'geosearchstore' command"},
		{"GEOSEARCHSTORE", []string{"dest", "src"},
			"ERR wrong number of arguments for 'geosearchstore' command"},
		{"GEOSEARCHSTORE", []string{"dest", "src", "FROMLONLAT", "15", "37"},
			"ERR wrong number of arguments for 'geosearchstore' command"},
		{"GEOSEARCHSTORE", []string{"dest", "src", "FROMLONLAT", "15", "37", "BYRADIUS"},
			"ERR wrong number of arguments for 'geosearchstore' command"},
		{"GEOSEARCHSTORE", []string{"dest", "src", "FROMLONLAT", "15", "37",
			"BYRADIUS", "200", "km", "WITHCOORD"},
			"ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options"},
	}
	for _, c := range cases {
		resp := stringAuditExec(t, handler, state, c.cmd, c.args...)
		got := geoAuditErr(t, resp)
		if got != c.want {
			t.Errorf("%s %v: got %q, want %q", c.cmd, c.args, got, c.want)
		}
	}
}

// TestGeoAudit_Server_MessagesAndShapes 守卫 GEO-06/07/08/16。
func TestGeoAudit_Server_MessagesAndShapes(t *testing.T) {
	t.Parallel()
	handler, state := geoAuditSetup(t)
	defer handler.Db.Close()

	// GEODIST 缺失成员 → nil bulk（RESP2）
	resp := stringAuditExec(t, handler, state, "GEODIST", "sicily", "nope", "Palermo")
	shapeIsNilBulk(t, resp)
	resp = stringAuditExec(t, handler, state, "GEODIST", "nokey", "a", "b")
	shapeIsNilBulk(t, resp)

	// GEODIST 正常值：bulk %.4f
	resp = stringAuditExec(t, handler, state, "GEODIST", "sicily", "Palermo", "Catania")
	got := shapeBulkString(t, resp, 1)
	assert.Equal(t, "166274.1516", got)

	// GEOPOS 缺失成员 → 空数组元素（RESP2，GEO-07）
	resp = stringAuditExec(t, handler, state, "GEOPOS", "sicily", "nope")
	outer, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(outer.Elems))
	empty, ok := outer.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 0, len(empty.Elems))

	// GEOHASH key（无成员）→ 空数组
	resp = stringAuditExec(t, handler, state, "GEOHASH", "sicily")
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))

	// FROMMEMBER 缺失 → Redis 文案（GEO-16）
	resp = stringAuditExec(t, handler, state, "GEOSEARCH", "sicily", "FROMMEMBER",
		"nope", "BYRADIUS", "100", "km")
	assert.Equal(t, "ERR could not decode requested zset member", geoAuditErr(t, resp))
	resp = stringAuditExec(t, handler, state, "GEORADIUSBYMEMBER", "sicily", "nope", "100", "km")
	assert.Equal(t, "ERR could not decode requested zset member", geoAuditErr(t, resp))
}

// TestGeoAudit_Server_SortCountShapes 守卫 GEO-01/02：ASC/DESC/COUNT 回复。
func TestGeoAudit_Server_SortCountShapes(t *testing.T) {
	t.Parallel()
	handler, state := geoAuditSetup(t)
	defer handler.Db.Close()

	memberNames := func(resp proto.RESP) []string {
		t.Helper()
		arr, ok := resp.(*proto.Array)
		assert.True(t, ok)
		out := make([]string, len(arr.Args))
		for i, a := range arr.Args {
			out[i] = string(a)
		}
		return out
	}

	// ASC：按距离升序
	resp := stringAuditExec(t, handler, state, "GEORADIUS", "sicily", "15", "37",
		"1000", "km", "ASC")
	assert.Equal(t, []string{"Catania", "Siracusa-ok", "Palermo", "Agrigento", "Napoli", "Cagliari"},
		memberNames(resp))

	// DESC：按距离降序
	resp = stringAuditExec(t, handler, state, "GEORADIUS", "sicily", "15", "37",
		"1000", "km", "DESC")
	assert.Equal(t, []string{"Cagliari", "Napoli", "Agrigento", "Palermo", "Siracusa-ok", "Catania"},
		memberNames(resp))

	// COUNT 2（无 ANY）：最近 2 个
	resp = stringAuditExec(t, handler, state, "GEORADIUS", "sicily", "15", "37",
		"1000", "km", "COUNT", "2")
	assert.Equal(t, []string{"Catania", "Siracusa-ok"}, memberNames(resp))

	// GEOSEARCH 同语义
	resp = stringAuditExec(t, handler, state, "GEOSEARCH", "sicily", "FROMLONLAT",
		"15", "37", "BYRADIUS", "1000", "km", "COUNT", "2")
	assert.Equal(t, []string{"Catania", "Siracusa-ok"}, memberNames(resp))

	// GEORADIUS STORE + COUNT 2：存最近 2 个
	resp = stringAuditExec(t, handler, state, "GEORADIUS", "sicily", "15", "37",
		"1000", "km", "COUNT", "2", "ASC", "STORE", "dst")
	assert.Equal(t, int64(2), shapeInteger(t, resp))
	resp = stringAuditExec(t, handler, state, "ZRANGE", "dst", "0", "-1")
	assert.Equal(t, []string{"Catania", "Siracusa-ok"}, memberNames(resp))
}

// TestGeoAudit_Server_StoreReplace 守卫 GEO-03/04/05：STORE 覆盖语义（server 层）。
func TestGeoAudit_Server_StoreReplace(t *testing.T) {
	t.Parallel()
	handler, state := geoAuditSetup(t)
	defer handler.Db.Close()

	// 覆盖异类型 dest（string）
	stringAuditExec(t, handler, state, "SET", "str", "v")
	resp := stringAuditExec(t, handler, state, "GEOSEARCHSTORE", "str", "sicily",
		"FROMLONLAT", "15", "37", "BYRADIUS", "200", "km")
	assert.Equal(t, int64(3), shapeInteger(t, resp))
	assert.Equal(t, "zset",
		listAuditSimple(t, stringAuditExec(t, handler, state, "TYPE", "str")))
	assert.Equal(t, int64(3),
		shapeInteger(t, stringAuditExec(t, handler, state, "ZCARD", "str")))

	// 空结果删除 dest
	resp = stringAuditExec(t, handler, state, "GEOSEARCHSTORE", "str", "sicily",
		"FROMLONLAT", "15", "37", "BYRADIUS", "1", "m")
	assert.Equal(t, int64(0), shapeInteger(t, resp))
	assert.Equal(t, int64(0),
		shapeInteger(t, stringAuditExec(t, handler, state, "EXISTS", "str")))

	// dst == src：覆盖（ZCARD = 结果数）
	resp = stringAuditExec(t, handler, state, "GEOSEARCHSTORE", "sicily", "sicily",
		"FROMLONLAT", "15", "37", "BYRADIUS", "200", "km")
	assert.Equal(t, int64(3), shapeInteger(t, resp))
	assert.Equal(t, int64(3),
		shapeInteger(t, stringAuditExec(t, handler, state, "ZCARD", "sicily")))
}

// TestGeoAudit_Server_RESP3Shapes 守卫 GEO-07/08：RESP3 形态。
func TestGeoAudit_Server_RESP3Shapes(t *testing.T) {
	t.Parallel()
	handler, state := setupRESP3(t)
	defer handler.Db.Close()

	resp := stringAuditExec(t, handler, state, "GEOADD", "k",
		"13.36", "38.11", "m1", "15.08", "37.50", "m2")
	assert.Equal(t, int64(2), shapeInteger(t, resp))

	// GEOPOS：坐标为 Double（GEO-08）
	resp = stringAuditExec(t, handler, state, "GEOPOS", "k", "m1", "nope")
	outer, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(outer.Elems))
	pos, ok := outer.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	d, ok := pos.Elems[0].(*proto.Double)
	assert.True(t, ok)
	assert.True(t, d.Value > 13 && d.Value < 14)
	// 缺失成员 → Null（GEO-07）
	_, isNull := outer.Elems[1].(*proto.Null)
	assert.True(t, isNull)

	// GEODIST 缺失 → Null
	resp = stringAuditExec(t, handler, state, "GEODIST", "k", "nope", "m1")
	_, isNull = resp.(*proto.Null)
	assert.True(t, isNull)

	// GEOSEARCH WITHCOORD：坐标 Double
	resp = stringAuditExec(t, handler, state, "GEOSEARCH", "k", "FROMLONLAT",
		"15", "37", "BYRADIUS", "200", "km", "WITHCOORD")
	outer, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	entry, ok := outer.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	coord, ok := entry.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	_, isDouble := coord.Elems[0].(*proto.Double)
	assert.True(t, isDouble)

	// GEOSEARCH 回复恒为 Array（非 Set）
	resp = stringAuditExec(t, handler, state, "GEOSEARCH", "k", "FROMLONLAT",
		"15", "37", "BYRADIUS", "200", "km")
	_, isArray := resp.(*proto.Array)
	assert.True(t, isArray)
}
