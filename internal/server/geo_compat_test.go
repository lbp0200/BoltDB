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
		cmd  string
		args [][]byte
	}{
		{"GEOADD", [][]byte{[]byte("geo_compat"), []byte("nan"), []byte("38"), []byte("m")}},
		{"GEOADD", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("nan"), []byte("m")}},
		{"GEOADD", [][]byte{[]byte("geo_compat"), []byte("200"), []byte("38"), []byte("m")}},
		{"GEOADD", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("90"), []byte("m")}},
		{
			"GEOSEARCH",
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
			"GEOSEARCH",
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
			"GEOSEARCH",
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
		{"GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("nan"), []byte("38"), []byte("100"), []byte("km")}},
		{"GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("90"), []byte("100"), []byte("km")}},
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
		assert.True(t, strings.Contains(string(*errResp), "invalid longitude,latitude"))
	}
}

func TestGEO_InvalidRadius(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	setupGeoKey(t, handler, state)

	cases := []struct {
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
				[]byte("nan"),
				[]byte("km"),
			},
		},
		{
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
		{"GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("38"), []byte("nan"), []byte("km")}},
		{"GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("38"), []byte("-1"), []byte("km")}},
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
		assert.True(t, strings.Contains(string(*errResp), "radius"))
	}
}

func TestGEO_InvalidUnit(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	setupGeoKey(t, handler, state)

	cases := []struct {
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
				[]byte("100"),
				[]byte("xx"),
			},
		},
		{"GEORADIUS", [][]byte{[]byte("geo_compat"), []byte("13"), []byte("38"), []byte("100"), []byte("xx")}},
		{"GEODIST", [][]byte{[]byte("geo_compat"), []byte("Palermo"), []byte("Catania"), []byte("xx")}},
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
		assert.True(t, strings.Contains(string(*errResp), "unsupported unit"))
	}
}

func TestGEO_CountZeroRejected(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	setupGeoKey(t, handler, state)

	cases := []struct {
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
				[]byte("100"),
				[]byte("km"),
				[]byte("COUNT"),
				[]byte("0"),
			},
		},
		{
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
		resp := handler.executeCommand(
			state,
			tc.cmd,
			tc.args,
			"127.0.0.1:12345",
		)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.True(t, strings.Contains(string(*errResp), "COUNT must be > 0"))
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
