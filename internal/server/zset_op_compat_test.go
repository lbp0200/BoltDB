package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// ---------------------------------------------------------------------------
// ZUNION/ZINTER/ZDIFF numkeys bounds (regression: used to panic)
// ---------------------------------------------------------------------------

func TestZSetOp_NumKeysBounds(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zo_a"), []byte("1"), []byte("x"),
		},
		"127.0.0.1:12345",
	)

	cases := []struct {
		cmd  string
		args [][]byte
	}{
		{"ZUNION", [][]byte{[]byte("2"), []byte("zo_a")}},
		{"ZINTER", [][]byte{[]byte("2"), []byte("zo_a")}},
		{"ZDIFF", [][]byte{[]byte("2"), []byte("zo_a")}},
		{"ZUNIONSTORE", [][]byte{[]byte("dst"), []byte("2"), []byte("zo_a")}},
		{"ZINTERSTORE", [][]byte{[]byte("dst"), []byte("2"), []byte("zo_a")}},
		{"ZDIFFSTORE", [][]byte{[]byte("dst"), []byte("2"), []byte("zo_a")}},
	}
	for _, tc := range cases {
		t.Run(tc.cmd, func(t *testing.T) {
			// A panic here would crash the test process (executeCommand bypasses
			// the per-connection recover in handleConnection).
			resp := handler.executeCommand(
				state,
				tc.cmd,
				tc.args,
				"127.0.0.1:12345",
			)
			errResp, ok := resp.(*proto.Error)
			assert.True(t, ok)
			assert.True(t, strings.Contains(string(*errResp), "syntax error"))
		})
	}
}

// ---------------------------------------------------------------------------
// WEIGHTS: NaN rejected, zero honored, inf + -inf aggregated to 0
// ---------------------------------------------------------------------------

func TestZSetOp_WeightsValidation(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zw_a"), []byte("5"), []byte("x"),
		},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zw_b"), []byte("1"), []byte("x"),
		},
		"127.0.0.1:12345",
	)

	for _, cmd := range []string{"ZUNION", "ZINTER"} {
		resp := handler.executeCommand(
			state,
			cmd,
			[][]byte{
				[]byte("2"), []byte("zw_a"), []byte("zw_b"), []byte("WEIGHTS"), []byte("nan"), []byte("1"),
			},
			"127.0.0.1:12345",
		)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.True(t, strings.Contains(string(*errResp), "weight value is not a float"))
	}
	for _, cmd := range []string{"ZUNIONSTORE", "ZINTERSTORE"} {
		resp := handler.executeCommand(
			state,
			cmd,
			[][]byte{
				[]byte("zw_dst"), []byte("2"), []byte("zw_a"), []byte("zw_b"), []byte("WEIGHTS"), []byte("nan"), []byte("1"),
			},
			"127.0.0.1:12345",
		)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.True(t, strings.Contains(string(*errResp), "weight value is not a float"))
	}

	// WEIGHTS 0 must zero out that input (5*0 + 1*1 = 1).
	resp := handler.executeCommand(
		state,
		"ZUNIONSTORE",
		[][]byte{
			[]byte("zw_dst"), []byte("2"), []byte("zw_a"), []byte("zw_b"), []byte("WEIGHTS"), []byte("0"), []byte("1"),
		},
		"127.0.0.1:12345",
	)
	_, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	scoreResp := handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("zw_dst"), []byte("x")},
		"127.0.0.1:12345",
	)
	bulk, ok := scoreResp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "1", string(*bulk))
}

func TestZSetOp_InfPlusNegInfAggregatesToZero(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zi_pos"), []byte("+inf"), []byte("x"),
		},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zi_neg"), []byte("-inf"), []byte("x"),
		},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"ZUNIONSTORE",
		[][]byte{
			[]byte("zi_dst"), []byte("2"), []byte("zi_pos"), []byte("zi_neg"), []byte("AGGREGATE"), []byte("SUM"),
		},
		"127.0.0.1:12345",
	)
	_, ok := resp.(*proto.Integer)
	assert.True(t, ok)

	scoreResp := handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("zi_dst"), []byte("x")},
		"127.0.0.1:12345",
	)
	bulk, ok := scoreResp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "0", string(*bulk))
}

// ---------------------------------------------------------------------------
// ZDIFF / ZDIFFSTORE option validation
// ---------------------------------------------------------------------------

func TestZDiff_RejectsUnknownOptions(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zd_a"), []byte("1"), []byte("x"),
		},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"ZDIFF",
		[][]byte{
			[]byte("1"), []byte("zd_a"), []byte("FOO"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))
}

func TestZDiffStore_RejectsOptions(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zds_a"), []byte("1"), []byte("x"),
		},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"ZDIFFSTORE",
		[][]byte{
			[]byte("zds_dst"), []byte("1"), []byte("zds_a"), []byte("WEIGHTS"), []byte("1"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))
}

// ---------------------------------------------------------------------------
// ZMPOP / BZMPOP option validation
// ---------------------------------------------------------------------------

func TestZMPOP_RejectsTrailingTokens(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zm_a"), []byte("1"), []byte("x"),
		},
		"127.0.0.1:12345",
	)

	cases := []struct {
		name string
		args [][]byte
	}{
		{"unknown_min_aggregation", [][]byte{[]byte("1"), []byte("zm_a"), []byte("MIN"), []byte("FOO")}},
		{"trailing_token_after_count", [][]byte{[]byte("1"), []byte("zm_a"), []byte("MIN"), []byte("COUNT"), []byte("1"), []byte("X")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := handler.executeCommand(
				state,
				"ZMPOP",
				tc.args,
				"127.0.0.1:12345",
			)
			errResp, ok := resp.(*proto.Error)
			assert.True(t, ok)
			assert.True(t, strings.Contains(string(*errResp), "syntax error"))
		})
	}

	// COUNT 0 → "count should be greater than 0".
	resp := handler.executeCommand(
		state,
		"ZMPOP",
		[][]byte{
			[]byte("1"), []byte("zm_a"), []byte("MIN"), []byte("COUNT"), []byte("0"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "count should be greater than 0"))
}

// ---------------------------------------------------------------------------
// ZRANDMEMBER validation
// ---------------------------------------------------------------------------

func TestZRANDMEMBER_Validation(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zr_a"), []byte("1"), []byte("a"), []byte("2"), []byte("b"),
		},
		"127.0.0.1:12345",
	)

	// Trailing garbage.
	for _, args := range [][][]byte{
		{[]byte("zr_a"), []byte("2"), []byte("FOO")},
		{[]byte("zr_a"), []byte("2"), []byte("WITHSCORES"), []byte("X")},
		{[]byte("zr_a"), []byte("WITHSCORES")},
	} {
		resp := handler.executeCommand(
			state,
			"ZRANDMEMBER",
			args,
			"127.0.0.1:12345",
		)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.True(t, strings.Contains(string(*errResp), "syntax error"))
	}

	// Explicit count 0 → empty array.
	resp := handler.executeCommand(
		state,
		"ZRANDMEMBER",
		[][]byte{
			[]byte("zr_a"), []byte("0"),
		},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))

	// No count → single bulk string.
	resp = handler.executeCommand(
		state,
		"ZRANDMEMBER",
		[][]byte{
			[]byte("zr_a"),
		},
		"127.0.0.1:12345",
	)
	_, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
}
