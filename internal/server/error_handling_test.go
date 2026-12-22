package server

import (
	"errors"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// TestWrapLogError_NoDoublePrefix guards against client-visible "ERR ERR ...":
// store-level protocol errors already carry a Redis prefix.
func TestWrapLogError_NoDoublePrefix(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want string
	}{
		{"already ERR", errors.New("ERR invalid JSON"), "ERR invalid JSON"},
		{"already WRONGTYPE", errors.New("WRONGTYPE Operation against a key holding the wron" +
			"g kind of value"), "WRONGTYPE Operation against a key holding the wron" +
			"g kind of value"},
		{"plain", errors.New("boom"), "ERR boom"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := wrapLogError(tc.err)
			errResp, ok := resp.(*proto.Error)
			assert.True(t, ok)
			assert.Equal(t, tc.want, string(*errResp))
		})
	}
}

// TestJSONSet_InvalidJSON_SingleERR is the command-level regression guard.
func TestJSONSet_InvalidJSON_SingleERR(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"JSON.SET",
		[][]byte{
			[]byte("jk"), []byte("$"), []byte("notjson"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "expected value at line 1 column 1", string(*errResp))
}
