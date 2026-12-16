package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// ---------------------------------------------------------------------------
// NaN handling (P0): ZADD/ZINCRBY must never store NaN.
// ---------------------------------------------------------------------------

func TestZADD_RejectsNaN(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("znan"), []byte("nan"), []byte("m"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "not a valid float"))

	// +Inf is a legal Redis score and must still work.
	resp = handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("znan"), []byte("+inf"), []byte("m"),
		},
		"127.0.0.1:12345",
	)
	_, ok = resp.(*proto.Integer)
	assert.True(t, ok)

	resp = handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("znan"), []byte("m")},
		"127.0.0.1:12345",
	)
	bulk, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "inf", string(*bulk))
}

func TestZINCRBY_RejectsNaNResult(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_nan"), []byte("+inf"), []byte("m"),
		},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"ZINCRBY",
		[][]byte{
			[]byte("zincr_nan"), []byte("-inf"), []byte("m"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "not a number (NaN)"))

	// The score must be left untouched (still +inf).
	resp = handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("zincr_nan"), []byte("m")},
		"127.0.0.1:12345",
	)
	bulk, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "inf", string(*bulk))
}

// ---------------------------------------------------------------------------
// ZADD option/response semantics (P1)
// ---------------------------------------------------------------------------

func TestZADD_INCR_ReturnsNewScoreForExistingMember(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_ok"), []byte("10"), []byte("a"),
		},
		"127.0.0.1:12345",
	)

	// Existing member: Redis replies with the new score, not nil.
	resp := handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_ok"), []byte("INCR"), []byte("2"), []byte("a"),
		},
		"127.0.0.1:12345",
	)
	bulk, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "12", string(*bulk))

	// New member still replies with the score.
	resp = handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_ok"), []byte("INCR"), []byte("5"), []byte("b"),
		},
		"127.0.0.1:12345",
	)
	bulk, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "5", string(*bulk))

	// XX on a missing member is skipped -> nil reply.
	resp = handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_ok"), []byte("XX"), []byte("INCR"), []byte("1"), []byte("missing"),
		},
		"127.0.0.1:12345",
	)
	bulk, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, *bulk == nil)
}

func TestZADD_INCR_ComparesGTAndLTAgainstResult(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_gt"), []byte("10"), []byte("a"),
		},
		"127.0.0.1:12345",
	)

	// GT compares the *result* (10+5=15 > 10) -> applied, returns 15.
	resp := handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_gt"), []byte("GT"), []byte("INCR"), []byte("5"), []byte("a"),
		},
		"127.0.0.1:12345",
	)
	bulk, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "15", string(*bulk))

	// GT compares the result (15-5=10, not > 15) -> skipped, nil.
	resp = handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_gt"), []byte("GT"), []byte("INCR"), []byte("-5"), []byte("a"),
		},
		"127.0.0.1:12345",
	)
	bulk, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, *bulk == nil)

	// LT compares the result (15-5=10 < 15) -> applied, returns 10.
	resp = handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_gt"), []byte("LT"), []byte("INCR"), []byte("-5"), []byte("a"),
		},
		"127.0.0.1:12345",
	)
	bulk, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "10", string(*bulk))

	// LT compares the result (10+5=15, not < 10) -> skipped, nil.
	resp = handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zincr_gt"), []byte("LT"), []byte("INCR"), []byte("5"), []byte("a"),
		},
		"127.0.0.1:12345",
	)
	bulk, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, *bulk == nil)
}

func TestZADD_RejectsNXWithGTOrLT(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	for _, opt := range []string{"GT", "LT"} {
		resp := handler.executeCommand(
			state,
			"ZADD",
			[][]byte{
				[]byte("znx"), []byte(opt), []byte("NX"), []byte("1"), []byte("a"),
			},
			"127.0.0.1:12345",
		)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.True(t, strings.Contains(string(*errResp), "not compatible"))
	}
}

// ---------------------------------------------------------------------------
// Score-range option validation (P1)
// ---------------------------------------------------------------------------

func TestZRangeByScore_RejectsUnknownOptions(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zopt"), []byte("1"), []byte("a"),
		},
		"127.0.0.1:12345",
	)

	cases := [][][]byte{
		{[]byte("zopt"), []byte("1"), []byte("5"), []byte("FOO")},
		{[]byte("zopt"), []byte("1"), []byte("5"), []byte("BYLEX")},
		{[]byte("zopt"), []byte("1"), []byte("5"), []byte("LIMIT"), []byte("0")},
	}
	for _, args := range cases {
		resp := handler.executeCommand(
			state,
			"ZRANGEBYSCORE",
			args,
			"127.0.0.1:12345",
		)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.True(t, strings.Contains(string(*errResp), "syntax error"))
	}
}

func TestZRevRangeByScore_RejectsUnknownOptions(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zopt_rev"), []byte("1"), []byte("a"),
		},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"ZREVRANGEBYSCORE",
		[][]byte{
			[]byte("zopt_rev"), []byte("5"), []byte("1"), []byte("FOO"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))
}

func TestZRangeByLex_RejectsUnknownOptions(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zlexopt"), []byte("0"), []byte("a"),
		},
		"127.0.0.1:12345",
	)

	for _, cmd := range []string{"ZRANGEBYLEX", "ZREVRANGEBYLEX"} {
		resp := handler.executeCommand(
			state,
			cmd,
			[][]byte{
				[]byte("zlexopt"), []byte("-"), []byte("+"), []byte("FOO"),
			},
			"127.0.0.1:12345",
		)
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.True(t, strings.Contains(string(*errResp), "syntax error"))
	}
}

func TestZRangeStore_RejectsConflictingOrInvalidOptions(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zrs_src2"), []byte("1"), []byte("a"), []byte("2"), []byte("b"),
		},
		"127.0.0.1:12345",
	)

	cases := []struct {
		name string
		args [][]byte
	}{
		{"byscore_and_bylex", [][]byte{[]byte("zrs_dst2"), []byte("zrs_src2"), []byte("1"), []byte("2"), []byte("BYSCORE"), []byte("BYLEX")}},
		{"limit_without_score_options", [][]byte{[]byte("zrs_dst2"), []byte("zrs_src2"), []byte("0"), []byte("1"), []byte("LIMIT"), []byte("0"), []byte("1")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := handler.executeCommand(
				state,
				"ZRANGESTORE",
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
// Exact arity for the range-removal commands (P1)
// ---------------------------------------------------------------------------

func TestZRemRange_RejectsExtraArgs(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	cases := []struct {
		cmd  string
		args [][]byte
	}{
		{"ZREMRANGEBYSCORE", [][]byte{[]byte("nokey"), []byte("1"), []byte("2"), []byte("3")}},
		{"ZREMRANGEBYLEX", [][]byte{[]byte("nokey"), []byte("-"), []byte("+"), []byte("3")}},
	}
	for _, tc := range cases {
		t.Run(tc.cmd, func(t *testing.T) {
			resp := handler.executeCommand(
				state,
				tc.cmd,
				tc.args,
				"127.0.0.1:12345",
			)
			errResp, ok := resp.(*proto.Error)
			assert.True(t, ok)
			assert.True(t, strings.Contains(string(*errResp), "wrong number of arguments"))
		})
	}
}

// ---------------------------------------------------------------------------
// RESP score formatting (P2): infinities are inf/-inf, not +Inf/-Inf.
// ---------------------------------------------------------------------------

func TestZScore_InfFormatting(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zinf"), []byte("+inf"), []byte("p"), []byte("-inf"), []byte("n"),
		},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("zinf"), []byte("p")},
		"127.0.0.1:12345",
	)
	bulk, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "inf", string(*bulk))

	resp = handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("zinf"), []byte("n")},
		"127.0.0.1:12345",
	)
	bulk, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "-inf", string(*bulk))

	// RESP3 double uses the same spelling.
	state.respVersion = 3
	resp = handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("zinf"), []byte("p")},
		"127.0.0.1:12345",
	)
	doubleResp, ok := resp.(*proto.Double)
	assert.True(t, ok)
	assert.Equal(t, ",inf\r\n", doubleResp.String())
}

// ---------------------------------------------------------------------------
// ZRANGESTORE REV (BYSCORE/BYLEX) must honour max/min argument order.
// ---------------------------------------------------------------------------

func TestZRANGESTORE_ByScoreAndByLexRev(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zrs_rev"), []byte("1"), []byte("a"), []byte("2"), []byte("b"), []byte("3"), []byte("c"),
		},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"ZRANGESTORE",
		[][]byte{
			[]byte("zrs_rev_dst"), []byte("zrs_rev"), []byte("3"), []byte("1"), []byte("BYSCORE"), []byte("REV"),
		},
		"127.0.0.1:12345",
	)
	n, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(3), int64(*n))

	// REV + LIMIT takes the highest score first.
	resp = handler.executeCommand(
		state,
		"ZRANGESTORE",
		[][]byte{
			[]byte("zrs_rev_dst2"),
			[]byte("zrs_rev"),
			[]byte("3"),
			[]byte("1"),
			[]byte("BYSCORE"),
			[]byte("REV"),
			[]byte("LIMIT"),
			[]byte("0"),
			[]byte("1"),
		},
		"127.0.0.1:12345",
	)
	n, ok = resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*n))
	scoreResp := handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("zrs_rev_dst2"), []byte("c")},
		"127.0.0.1:12345",
	)
	bulk, ok := scoreResp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "3", string(*bulk))

	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{
			[]byte("zlex_rev"), []byte("0"), []byte("a"), []byte("0"), []byte("b"), []byte("0"), []byte("c"),
		},
		"127.0.0.1:12345",
	)

	resp = handler.executeCommand(
		state,
		"ZRANGESTORE",
		[][]byte{
			[]byte("zlex_rev_dst"), []byte("zlex_rev"), []byte("+"), []byte("-"), []byte("BYLEX"), []byte("REV"),
		},
		"127.0.0.1:12345",
	)
	n, ok = resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(3), int64(*n))

	resp = handler.executeCommand(
		state,
		"ZRANGESTORE",
		[][]byte{
			[]byte("zlex_rev_dst2"),
			[]byte("zlex_rev"),
			[]byte("+"),
			[]byte("-"),
			[]byte("BYLEX"),
			[]byte("REV"),
			[]byte("LIMIT"),
			[]byte("0"),
			[]byte("1"),
		},
		"127.0.0.1:12345",
	)
	n, ok = resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*n))
}
