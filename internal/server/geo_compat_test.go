package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func setupGeoKey(t *testing.T, handler *Handler, state *connState) {
	t.Helper()
	resp := handler.executeCommand(
		state,
		"GEOADD",
		[][]byte{
			[]byte("geo_compat"), []byte("13.361389"), []byte("38.115556"), []byte("Palermo"),
			[]byte("15.087269"), []byte("37.502669"), []byte("Catania"),
		},
		"127.0.0.1:12345",
	)
	_, ok := resp.(*proto.Integer)
	assert.True(t, ok)
}

func TestGEO_InvalidCoords(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	setupGeoKey(t, handler, state)

	cases := []struct {
		name string
		cmd  string
		args [][]byte
	}{
		{"nan_lon", "GEOADD", [][]byte{[]byte("geo_compat"), []byte("nan"), []byte("38"), []byte("m")}},
		{"nan_lat", "GEOADD", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("nan"), []byte("m")}},
		{"lon_out_of_range", "GEOADD", [][]byte{[]byte("geo_compat"), []byte("200"), []byte("38"), []byte("m")}},
		{"lat_out_of_range", "GEOADD", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("90"), []byte("m")}},
		{
			"search_nan_lon", "GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("nan"),
				[]byte("38"),
				[]byte("BYRADIUS"),
				[]byte("100"),
				[]byte("km"),
			},
		},
		{
			"search_inf_lat", "GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("13"),
				[]byte("inf"),
				[]byte("BYRADIUS"),
				[]byte("100"),
				[]byte("km"),
			},
		},
		{
			"search_lon_out_of_range", "GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("200"),
				[]byte("38"),
				[]byte("BYRADIUS"),
				[]byte("100"),
				[]byte("km"),
			},
		},
		{"radius_nan_lon", "GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("nan"), []byte("38"), []byte("100"), []byte("km")}},
		{"radius_lat_out_of_range", "GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("90"), []byte("100"), []byte("km")}},
	}

	for _, tc := range cases {
		resp := handler.executeCommand(
			state,
			tc.cmd,
			tc.args,
			"127.0.0.1:12345",
		)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		msg := string(*errResp)
		// 非数值坐标 → value is not a valid float；越界 → invalid longitude,latitude（GEO-11）
		assert.True(t, strings.Contains(msg, "value is not a valid float") ||
			strings.Contains(msg, "invalid longitude,latitude"))
	}
}

func TestGEO_InvalidRadius(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	setupGeoKey(t, handler, state)

	cases := []struct {
		name string
		cmd  string
		args [][]byte
	}{
		{
			"search_radius_nan", "GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("13"),
				[]byte("38"),
				[]byte("BYRADIUS"),
				[]byte("nan"),
				[]byte("km"),
			},
		},
		{
			"search_radius_negative",
			"GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("13"),
				[]byte("38"),
				[]byte("BYRADIUS"),
				[]byte("-1"),
				[]byte("km"),
			},
		},
		{
			"search_box_negative",
			"GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("13"),
				[]byte("38"),
				[]byte("BYBOX"),
				[]byte("-1"),
				[]byte("1"),
				[]byte("km"),
			},
		},
		{"radius_nan", "GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("38"), []byte("nan"), []byte("km")}},
		{"radius_negative", "GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("38"), []byte("-1"), []byte("km")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := handler.executeCommand(
				state,
				tc.cmd,
				tc.args,
				"127.0.0.1:12345",
			)
			errResp, ok := resp.(*proto.Error)
			assert.True(t, ok)
			msg := string(*errResp)
			// BYRADIUS 负值 → radius cannot be negative；BYBOX 负宽高 →
			// height or width cannot be negative（GEO-15）
			assert.True(t, strings.Contains(msg, "radius") ||
				strings.Contains(msg, "height or width"))
		})
	}
}

func TestGEO_InvalidUnit(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	setupGeoKey(t, handler, state)

	cases := []struct {
		name string
		cmd  string
		args [][]byte
	}{
		{
			"search_invalid_unit",
			"GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("13"),
				[]byte("38"),
				[]byte("BYRADIUS"),
				[]byte("100"),
				[]byte("xx"),
			},
		},
		{"radius_invalid_unit", "GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("38"), []byte("100"), []byte("xx")}},
		{"dist_invalid_unit", "GEODIST", [][]byte{[]byte("geo_compat"), []byte("Palermo"), []byte("Catania"), []byte("xx")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := handler.executeCommand(
				state,
				tc.cmd,
				tc.args,
				"127.0.0.1:12345",
			)
			errResp, ok := resp.(*proto.Error)
			assert.True(t, ok)
			assert.True(t, strings.Contains(string(*errResp), "unsupported unit"))
		})
	}
}

func TestGEO_CountZeroRejected(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	setupGeoKey(t, handler, state)

	cases := []struct {
		name string
		cmd  string
		args [][]byte
	}{
		{
			"search_count_zero",
			"GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("13"),
				[]byte("38"),
				[]byte("BYRADIUS"),
				[]byte("100"),
				[]byte("km"),
				[]byte("COUNT"),
				[]byte("0"),
			},
		},
		{
			"radius_count_zero",
			"GEORADIUS",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("13"),
				[]byte("38"),
				[]byte("100"),
				[]byte("km"),
				[]byte("COUNT"),
				[]byte("0"),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := handler.executeCommand(
				state,
				tc.cmd,
				tc.args,
				"127.0.0.1:12345",
			)
			errResp, ok := resp.(*proto.Error)
			assert.True(t, ok)
			assert.True(t, strings.Contains(string(*errResp), "COUNT must be > 0"))
		})
	}
}

func TestGEO_CountAny(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	setupGeoKey(t, handler, state)

	for _, tc := range []struct {
		cmd  string
		args [][]byte
	}{
		{
			"GEOSEARCH",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("FROMLONLAT"),
				[]byte("13"),
				[]byte("38"),
				[]byte("BYRADIUS"),
				[]byte("200"),
				[]byte("km"),
				[]byte("COUNT"),
				[]byte("1"),
				[]byte("ANY"),
			},
		},
		{
			"GEORADIUS",
			[][]byte{
				[]byte("geo_compat"),
				[]byte("13"),
				[]byte("38"),
				[]byte("200"),
				[]byte("km"),
				[]byte("COUNT"),
				[]byte("1"),
				[]byte("ANY"),
			},
		},
	} {
		resp := handler.executeCommand(
			state,
			tc.cmd,
			tc.args,
			"127.0.0.1:12345",
		)
		arr, ok := resp.(*proto.Array)
		assert.True(t, ok)
		assert.Equal(t, 1, len(arr.Args))
	}

	// ANY without COUNT is a syntax error.
	resp := handler.executeCommand(
		state,
		"GEOSEARCH",
		[][]byte{
			[]byte("geo_compat"),
			[]byte("FROMLONLAT"),
			[]byte("13"),
			[]byte("38"),
			[]byte("BYRADIUS"),
			[]byte("200"),
			[]byte("km"),
			[]byte("ANY"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))
}
