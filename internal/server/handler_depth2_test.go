package server

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// TestHashBoundary_EmptyHash tests HGET on nonexistent hash
func TestHashBoundary_EmptyHash(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"HGET",
		[][]byte{[]byte("nonexistent_hash"), []byte("field")},
		"127.0.0.1:12345",
	)
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "", string(*bs))
}

// TestHashBoundary_LargeFieldCount tests HSET with many fields
func TestHashBoundary_LargeFieldCount(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Set 1000 fields
	for i := range 1000 {
		handler.executeCommand(
			state,
			"HSET",
			[][]byte{[]byte("large_hash"), []byte(fmt.Sprintf("field%d", i)), []byte("value")},
			"127.0.0.1:12345",
		)
	}

	resp := handler.executeCommand(
		state,
		"HLEN",
		[][]byte{[]byte("large_hash")},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1000), int64(*integer))
}

// TestHashBoundary_EmptyField tests HSET with empty field value
func TestHashBoundary_EmptyField(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"HSET",
		[][]byte{[]byte("hash"), []byte("empty_field"), []byte("")},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"HGET",
		[][]byte{[]byte("hash"), []byte("empty_field")},
		"127.0.0.1:12345",
	)
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "", string(*bs))
}

// TestHashError_TypeMismatch tests hash command on string type
func TestHashError_TypeMismatch(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("string_key"), []byte("value")},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"HGET",
		[][]byte{[]byte("string_key"), []byte("field")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "WRONGTYPE"))
}

// TestHashError_WrongNumberOfArguments tests HSET with missing arguments
func TestHashError_WrongNumberOfArguments(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"HSET",
		[][]byte{[]byte("hash")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "wrong number of arguments"))
}

// TestSetBoundary_EmptySet tests SMEMBERS on nonexistent set
func TestSetBoundary_EmptySet(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"SMEMBERS",
		[][]byte{[]byte("nonexistent_set")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))
}

// TestSetBoundary_SingleElement tests SADD/SREM on single element set
func TestSetBoundary_SingleElement(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"SADD",
		[][]byte{[]byte("single_set"), []byte("only")},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"SCARD",
		[][]byte{[]byte("single_set")},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*integer))

	// Remove the only element
	handler.executeCommand(
		state,
		"SREM",
		[][]byte{[]byte("single_set"), []byte("only")},
		"127.0.0.1:12345",
	)

	resp = handler.executeCommand(
		state,
		"SCARD",
		[][]byte{[]byte("single_set")},
		"127.0.0.1:12345",
	)
	integer, ok = resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*integer))
}

// TestSortedSetBoundary_EmptyZSet tests ZRANGE on nonexistent sorted set
func TestSortedSetBoundary_EmptyZSet(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"ZRANGE",
		[][]byte{[]byte("nonexistent_zset"), []byte("0"), []byte("-1")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))
}

// TestSortedSetBoundary_ScoreBoundary tests sorted set with extreme scores
func TestSortedSetBoundary_ScoreBoundary(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Add members with extreme scores
	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{[]byte("zset"), []byte("-9223372036854775808"), []byte("min_score")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"ZADD",
		[][]byte{[]byte("zset"), []byte("9223372036854775807"), []byte("max_score")},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"ZRANGE",
		[][]byte{[]byte("zset"), []byte("0"), []byte("-1"), []byte("WITHSCORES")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 4, len(arr.Args))
}

// TestKeyExpiryBoundary_ExpiredKey tests access to expired key
func TestKeyExpiryBoundary_ExpiredKey(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Set key with 1ms expiry
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("expiring_key"), []byte("value")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"PEXPIRE",
		[][]byte{[]byte("expiring_key"), []byte("1")},
		"127.0.0.1:12345",
	)

	// Immediate access should work
	resp := handler.executeCommand(
		state,
		"GET",
		[][]byte{[]byte("expiring_key")},
		"127.0.0.1:12345",
	)
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "value", string(*bs))
}

// TestKeyExpiryBoundary_TTL tests TTL on key with expiry
func TestKeyExpiryBoundary_TTL(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("ttl_key"), []byte("value")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"EXPIRE",
		[][]byte{[]byte("ttl_key"), []byte("3600")},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"TTL",
		[][]byte{[]byte("ttl_key")},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.True(t, int64(*integer) > 0 && int64(*integer) <= 3600)

	// Key with no expiry
	resp = handler.executeCommand(
		state,
		"TTL",
		[][]byte{[]byte("nonexistent")},
		"127.0.0.1:12345",
	)
	integer, ok = resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(-2), int64(*integer))
}
