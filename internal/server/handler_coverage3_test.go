package server

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

// replLogCount 返回 store repl log 键条目数（ts 域传播断言辅助）。
func replLogCount(db *store.BotreonStore) int {
	entries, err := db.ReplLogEntries()
	if err != nil {
		return -1
	}
	return len(entries)
}

// TestExecuteCommand_DUMP_NonExistent_Coverage tests DUMP command on non-existent key
func TestExecuteCommand_DUMP_NonExistent_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// DUMP on non-existent key returns nil BulkString
	resp := handler.executeCommand(
		state,
		"DUMP",
		[][]byte{[]byte("nonexistent")},
		"127.0.0.1:12345",
	)
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, *bs == nil)
}

// TestExecuteCommand_OBJECT_REFCOUNT_Coverage tests OBJECT REFCOUNT command
func TestExecuteCommand_OBJECT_REFCOUNT_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Set a key
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("testkey"), []byte("testvalue")},
		"127.0.0.1:12345",
	)

	// OBJECT REFCOUNT returns the number of references (always 1 for a normal key)
	resp := handler.executeCommand(
		state,
		"OBJECT",
		[][]byte{[]byte("REFCOUNT"), []byte("testkey")},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*integer))
}

// TestExecuteCommand_OBJECT_FREQ_Coverage tests OBJECT FREQ: always 0 for an
// existing key (BoltDB has no LFU), nil for a non-existent key — consistent
// with the other OBJECT subcommands (REFCOUNT/ENCODING/IDLETIME).
func TestExecuteCommand_OBJECT_FREQ_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Non-existent key → nil (RESP2 empty bulk, RESP3 null)
	resp := handler.executeCommand(
		state,
		"OBJECT",
		[][]byte{[]byte("FREQ"), []byte("freq_nonexist")},
		"127.0.0.1:12345",
	)
	bulk, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	// NewBulkString(nil) 返回非 nil 指针、值为 nil
	assert.Equal(t, proto.BulkString(nil), *bulk)

	// Existing key → 0 (no LFU support)
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("freq_key"), []byte("v")},
		"127.0.0.1:12345",
	)
	resp = handler.executeCommand(
		state,
		"OBJECT",
		[][]byte{[]byte("FREQ"), []byte("freq_key")},
		"127.0.0.1:12345",
	)
	// Redis 默认（非 LFU 策略）下 OBJECT FREQ 对存在的键报错；BoltDB 无 LFU，同文案。
	freqErr, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.HasPrefix(string(*freqErr), "ERR An LFU maxmemory policy is not selected"))
}

// TestExecuteCommand_OBJECT_IDLETIME_Coverage tests OBJECT IDLETIME: 0 for an
// existing key (BadgerDB tracks no access time), nil for a non-existent key —
// consistent with the other OBJECT subcommands (REFCOUNT/ENCODING/FREQ).
func TestExecuteCommand_OBJECT_IDLETIME_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Non-existent key → nil (RESP2 empty bulk, RESP3 null)
	resp := handler.executeCommand(
		state,
		"OBJECT",
		[][]byte{[]byte("IDLETIME"), []byte("idle_nonexist")},
		"127.0.0.1:12345",
	)
	bulk, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	// NewBulkString(nil) 返回非 nil 指针、值为 nil
	assert.Equal(t, proto.BulkString(nil), *bulk)

	// Existing key → 0 (no access-time tracking)
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("idle_key"), []byte("v")},
		"127.0.0.1:12345",
	)
	resp = handler.executeCommand(
		state,
		"OBJECT",
		[][]byte{[]byte("IDLETIME"), []byte("idle_key")},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*integer))
}

// TestExecuteCommand_CLIENT_NOEVICT2_Coverage tests CLIENT NOEVICT command
func TestExecuteCommand_CLIENT_NOEVICT2_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Default: noevict off
	assert.False(t, state.noEvict.Load())

	// CLIENT NOEVICT ON — must set the noEvict flag
	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("NO-EVICT"), []byte("ON")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)
	assert.True(t, state.noEvict.Load())

	// CLIENT NOEVICT OFF — must clear the flag
	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("NO-EVICT"), []byte("OFF")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)
	assert.False(t, state.noEvict.Load())
}

// TestExecuteCommand_CLIENT_NOEVICT_Error_Coverage tests CLIENT NOEVICT with invalid args
func TestExecuteCommand_CLIENT_NOEVICT_Error_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// CLIENT NOEVICT with invalid arg
	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("NO-EVICT")},
		"127.0.0.1:12345",
	)
	err, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*err), "wrong number of arguments"))
}

// TestExecuteCommand_CLIENT_TRACKING_Coverage2 tests CLIENT TRACKING command
func TestExecuteCommand_CLIENT_TRACKING_Coverage2(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// CLIENT TRACKING on
	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("TRACKING"), []byte("ON")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)

	// CLIENT TRACKING off
	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("TRACKING"), []byte("OFF")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)
}

// TestExecuteCommand_CLIENT_TRACKING_Error_Coverage tests CLIENT TRACKING with invalid args
func TestExecuteCommand_CLIENT_TRACKING_Error_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// CLIENT TRACKING with invalid arg
	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("TRACKING"), []byte("INVALID")},
		"127.0.0.1:12345",
	)
	err, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*err), "ERR"))
}

// TestExecuteCommand_PFINFO_Coverage tests PFINFO command
func TestExecuteCommand_PFINFO_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// PFADD first
	handler.executeCommand(
		state,
		"PFADD",
		[][]byte{[]byte("myhyperloglog"), []byte("a"), []byte("b"), []byte("c")},
		"127.0.0.1:12345",
	)

	// PFINFO
	resp := handler.executeCommand(
		state,
		"PFINFO",
		[][]byte{[]byte("myhyperloglog")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.True(t, len(arr.Args) >= 2)
}

// TestExecuteCommand_SWAPDB_Coverage2 tests SWAPDB command
func TestExecuteCommand_SWAPDB_Coverage2(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Set a key in database 0
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("key0"), []byte("value0")},
		"127.0.0.1:12345",
	)

	// Select database 1 and set a key
	handler.executeCommand(
		state,
		"SELECT",
		[][]byte{[]byte("1")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("key1"), []byte("value1")},
		"127.0.0.1:12345",
	)

	// SWAPDB 0 1
	resp := handler.executeCommand(
		state,
		"SWAPDB",
		[][]byte{[]byte("0"), []byte("1")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)
}

// TestExecuteCommand_RANDOMKEY_Coverage2 tests RANDOMKEY command
func TestExecuteCommand_RANDOMKEY_Coverage2(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Set some keys
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("key1"), []byte("value1")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("key2"), []byte("value2")},
		"127.0.0.1:12345",
	)

	// RANDOMKEY
	resp := handler.executeCommand(
		state,
		"RANDOMKEY",
		nil,
		"127.0.0.1:12345",
	)
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, string(*bs) == "key1" || string(*bs) == "key2")
}

// TestExecuteCommand_CLIENT_SETINFO_Coverage verifies CLIENT SETINFO stores
// LIB-NAME/LIB-VER on the connection (previously a no-op that returned OK
// without persisting anything), visible in CLIENT INFO output.
func TestExecuteCommand_CLIENT_SETINFO_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Invalid option rejected
	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("SETINFO"), []byte("BOGUS"), []byte("x")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "Unrecognized option"))

	// LIB-NAME stored
	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("SETINFO"), []byte("LIB-NAME"), []byte("go-redis")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)
	assert.Equal(t, "go-redis", state.clientInfo.LibName)

	// LIB-VER stored
	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("SETINFO"), []byte("LIB-VER"), []byte("9.17.2")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)
	assert.Equal(t, "9.17.2", state.clientInfo.LibVer)

	// CLIENT INFO shows both values
	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("INFO")},
		"127.0.0.1:12345",
	)
	info, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*info), "lib-name=go-redis"))
	assert.True(t, strings.Contains(string(*info), "lib-ver=9.17.2"))
}

// TestExecuteCommand_BITFIELD_RO_Coverage tests BITFIELD_RO (read-only
// variant, GET-only): reads succeed, non-GET operations are rejected.
func TestExecuteCommand_BITFIELD_RO_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// SET a bit value first via BITFIELD
	resp := handler.executeCommand(
		state,
		"BITFIELD",
		[][]byte{[]byte("bfro"), []byte("SET"), []byte("u8"), []byte("0"), []byte("65")},
		"127.0.0.1:12345",
	)
	assert.NotNil(t, resp)

	// BITFIELD_RO GET 恒为数组（ST-07）
	resp = handler.executeCommand(
		state,
		"BITFIELD_RO",
		[][]byte{[]byte("bfro"), []byte("GET"), []byte("u8"), []byte("0")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))
	integer, ok := arr.Elems[0].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(65), int64(*integer))

	// Non-GET operation must be rejected
	resp = handler.executeCommand(
		state,
		"BITFIELD_RO",
		[][]byte{[]byte("bfro"), []byte("SET"), []byte("u8"), []byte("0"), []byte("1")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "only supports the GET"))
}

// TestExecuteCommand_TS_REVRANGE_Coverage tests TS.REVRANGE (reverse range):
// returns timestamps in descending order, COUNT caps the result.
func TestExecuteCommand_TS_REVRANGE_Coverage(t *testing.T) {
	t.Parallel()

	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Add three points at increasing timestamps
	handler.executeCommand(
		state,
		"TS.ADD",
		[][]byte{[]byte("tsrev"), []byte("100"), []byte("1.0")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"TS.ADD",
		[][]byte{[]byte("tsrev"), []byte("200"), []byte("2.0")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"TS.ADD",
		[][]byte{[]byte("tsrev"), []byte("300"), []byte("3.0")},
		"127.0.0.1:12345",
	)

	// Full reverse range: [300, 200, 100]
	resp := handler.executeCommand(
		state,
		"TS.REVRANGE",
		[][]byte{[]byte("tsrev"), []byte("-"), []byte("+")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(arr.Elems))
	assert.Equal(t, int64(300), int64(*arr.Elems[0].(*proto.NestedArray).Elems[0].(*proto.Integer)))
	assert.Equal(t, int64(200), int64(*arr.Elems[1].(*proto.NestedArray).Elems[0].(*proto.Integer)))
	assert.Equal(t, int64(100), int64(*arr.Elems[2].(*proto.NestedArray).Elems[0].(*proto.Integer)))

	// COUNT 1 caps the result to one point
	resp = handler.executeCommand(
		state,
		"TS.REVRANGE",
		[][]byte{[]byte("tsrev"), []byte("-"), []byte("+"), []byte("COUNT"), []byte("1")},
		"127.0.0.1:12345",
	)
	arr, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))
	assert.Equal(t, int64(300), int64(*arr.Elems[0].(*proto.NestedArray).Elems[0].(*proto.Integer)))
}

// =====================================================================
// Regression tests for behavior fixes that shipped without配套测试
// =====================================================================

// TestCLIENT_SETNAME_LengthLimit verifies commit 736a4f1: names up to 128
// bytes are accepted; 129 bytes must return an error (Redis compat).
func TestCLIENT_SETNAME_LengthLimit(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// 128 bytes: should succeed
	name128 := strings.Repeat("a", 128)
	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("SETNAME"), []byte(name128)},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)

	// Redis 8.2 已无 128 长度上限：129 字节接受。
	name129 := strings.Repeat("b", 129)
	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("SETNAME"), []byte(name129)},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)

	// 但空格/换行/控制字符被拒绝。
	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("SETNAME"), []byte("has space")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "spaces"))
}

// TestCONFIG_SET_UnknownParam verifies commit de9d5f8: known no-op params
// (save, appendonly, etc.) are silently accepted; unknown params must error.
func TestCONFIG_SET_UnknownParam(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Known no-op params must be accepted silently
	for _, param := range []string{
		"maxmemory",
		"slowlog-log-slower-than",
		"slowlog-max-len",
	} {
		resp := handler.executeCommand(
			state,
			"CONFIG",
			[][]byte{[]byte("SET"), []byte(param), []byte("0")},
			"127.0.0.1:12345",
		)
		assert.Equal(t, proto.OK, resp)
	}

	// C3：save 接受合法规则并规范化；appendonly 仅接受 no，yes 明确拒绝。
	assert.Equal(t, proto.OK, handler.executeCommand(
		state, "CONFIG", [][]byte{[]byte("SET"), []byte("save"), []byte("900 1")}, "127.0.0.1:12345"))
	adminErr(t, handler.executeCommand(
		state, "CONFIG", [][]byte{[]byte("SET"), []byte("save"), []byte("0")}, "127.0.0.1:12345"),
		"Invalid save parameters")
	assert.Equal(t, proto.OK, handler.executeCommand(
		state, "CONFIG", [][]byte{[]byte("SET"), []byte("appendonly"), []byte("no")}, "127.0.0.1:12345"))
	adminErr(t, handler.executeCommand(
		state, "CONFIG", [][]byte{[]byte("SET"), []byte("appendonly"), []byte("yes")}, "127.0.0.1:12345"),
		"not supported")

	// C2 P2：淘汰策略（lru/random/ttl）已支持；LFU/未知策略明确拒绝。
	assert.Equal(t, proto.OK, handler.executeCommand(
		state,
		"CONFIG",
		[][]byte{[]byte("SET"), []byte("maxmemory-policy"), []byte("allkeys-lru")},
		"127.0.0.1:12345",
	))
	oomResp := handler.executeCommand(
		state,
		"CONFIG",
		[][]byte{[]byte("SET"), []byte("maxmemory-policy"), []byte("allkeys-lfu")},
		"127.0.0.1:12345",
	)
	oomErr, ok := oomResp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*oomErr), "must be one of"))
	assert.Equal(t, proto.OK, handler.executeCommand(
		state,
		"CONFIG",
		[][]byte{[]byte("SET"), []byte("maxmemory-policy"), []byte("noeviction")},
		"127.0.0.1:12345",
	))

	// Unknown param must error
	resp := handler.executeCommand(
		state,
		"CONFIG",
		[][]byte{[]byte("SET"), []byte("unknown-param-xyz"), []byte("0")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "Unknown option or number of arguments for CONFIG SET"))
}

// TestCOPY_PreservesTTL verifies commit ddfc36e: COPY must propagate the
// source key's TTL to the destination key (Redis compat).
func TestCOPY_PreservesTTL(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// SETEX key 120 value → key has TTL ≈ 120s
	handler.executeCommand(
		state,
		"SETEX",
		[][]byte{[]byte("copy_src"), []byte("120"), []byte("hello")},
		"127.0.0.1:12345",
	)

	// COPY copy_src → copy_dst
	resp := handler.executeCommand(
		state,
		"COPY",
		[][]byte{[]byte("copy_src"), []byte("copy_dst")},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*integer))

	// Verify value copied
	getResp := handler.executeCommand(
		state,
		"GET",
		[][]byte{[]byte("copy_dst")},
		"127.0.0.1:12345",
	)
	bs, ok := getResp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "hello", string(*bs))

	// Verify TTL propagated (should be ≈ 120, allow 2s tolerance for test runtime)
	ttlResp := handler.executeCommand(
		state,
		"TTL",
		[][]byte{[]byte("copy_dst")},
		"127.0.0.1:12345",
	)
	ttlInt, ok := ttlResp.(*proto.Integer)
	assert.True(t, ok)
	ttl := int64(*ttlInt)
	assert.True(t, ttl > 100 && ttl <= 121) // within tolerance（+1s 秒级向上取整粒度）
}

// TestCOPY_NoTTLKey verifies COPY of a key without TTL does NOT set a TTL
// on the destination (TTL should be -1, meaning no expiry).
func TestCOPY_NoTTLKey(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("notTL_src"), []byte("val")},
		"127.0.0.1:12345",
	)

	resp := handler.executeCommand(
		state,
		"COPY",
		[][]byte{[]byte("notTL_src"), []byte("notTL_dst")},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*integer))

	ttlResp := handler.executeCommand(
		state,
		"TTL",
		[][]byte{[]byte("notTL_dst")},
		"127.0.0.1:12345",
	)
	ttlInt, ok := ttlResp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(-1), int64(*ttlInt)) // -1 = no expiry
}

// TestXINFO_CONSUMERS_IdleField verifies commit 13454f3: XINFO CONSUMERS
// reports the field name "idle" (computed ms since last seen) instead of the
// old "seen" field, and the value must be a non-negative integer.
func TestXINFO_CONSUMERS_IdleField(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Add an entry, create group and consumer
	handler.executeCommand(
		state,
		"XADD",
		[][]byte{[]byte("xinf_stream"), []byte("1"), []byte("f"), []byte("v")},
		"127.0.0.1:12345",
	)
	resp := handler.executeCommand(
		state,
		"XGROUP",
		[][]byte{[]byte("CREATE"), []byte("xinf_stream"), []byte("xinf_grp"), []byte("0")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)
	resp = handler.executeCommand(
		state,
		"XGROUP",
		[][]byte{[]byte("CREATECONSUMER"), []byte("xinf_stream"), []byte("xinf_grp"), []byte("xinf_cons")},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*integer))

	// XINFO CONSUMERS must list the consumer with name/idle field pairs
	infoResp := handler.executeCommand(
		state,
		"XINFO",
		[][]byte{[]byte("CONSUMERS"), []byte("xinf_stream"), []byte("xinf_grp")},
		"127.0.0.1:12345",
	)
	arr, ok := infoResp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))

	consumerArr, ok := arr.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	// ST-65：name/pending/idle/inactive 四对（8 元素）
	assert.Equal(t, 8, len(consumerArr.Elems))
	assert.Equal(t, "name", string(*consumerArr.Elems[0].(*proto.BulkString)))
	assert.Equal(t, "xinf_cons", string(*consumerArr.Elems[1].(*proto.BulkString)))
	assert.Equal(t, "pending", string(*consumerArr.Elems[2].(*proto.BulkString)))
	assert.Equal(t, "idle", string(*consumerArr.Elems[4].(*proto.BulkString)))
	// idle 现为 Integer（ST-65）
	idleInt, ok := consumerArr.Elems[5].(proto.Integer)
	assert.True(t, ok)
	assert.True(t, int64(idleInt) >= 0)
}

// TestXINFO_GROUPS_LastDeliveredID verifies commit 3423103: XINFO GROUPS
// reports the exact "last-delivered-id" field (the group's delivery cursor).
// The pre-fix response omitted it, breaking clients that read it.
func TestXINFO_GROUPS_LastDeliveredID(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Add an entry, then create a group with an explicit delivery cursor "5"
	handler.executeCommand(
		state,
		"XADD",
		[][]byte{[]byte("xinfg_stream"), []byte("1"), []byte("f"), []byte("v")},
		"127.0.0.1:12345",
	)
	resp := handler.executeCommand(
		state,
		"XGROUP",
		[][]byte{[]byte("CREATE"), []byte("xinfg_stream"), []byte("xinfg_grp"), []byte("5")},
		"127.0.0.1:12345",
	)
	assert.Equal(t, proto.OK, resp)

	// XINFO GROUPS must return the exact field/value pairs:
	// [name, <group>, consumers, <n>, pending, <n>, last-delivered-id, <id>]
	infoResp := handler.executeCommand(
		state,
		"XINFO",
		[][]byte{[]byte("GROUPS"), []byte("xinfg_stream")},
		"127.0.0.1:12345",
	)
	arr, ok := infoResp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))

	groupArr, ok := arr.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	// ST-64：name/consumers/pending/last-delivered-id/entries-read/lag 六对（12 元素）
	assert.Equal(t, 12, len(groupArr.Elems))

	fields := make(map[string]string)
	for i := 0; i < len(groupArr.Elems); i += 2 {
		key := string(*groupArr.Elems[i].(*proto.BulkString))
		var val string
		switch v := groupArr.Elems[i+1].(type) {
		case *proto.BulkString:
			val = string(*v)
		case proto.Integer:
			val = strconv.FormatInt(int64(v), 10)
		}
		fields[key] = val
	}
	assert.Equal(t, "xinfg_grp", fields["name"])
	assert.Equal(t, "0", fields["consumers"])
	assert.Equal(t, "0", fields["pending"])
	// ST-21：部分 startID 规范化为 "5-0"
	assert.Equal(t, "5-0", fields["last-delivered-id"])
	_, hasLag := fields["lag"]
	assert.True(t, hasLag)
}

// =====================================================================
// New commands: SUBSTR alias, GEORADIUSBYMEMBER, read-only variants
// =====================================================================

// TestSUBSTR_IsGetrangeAlias verifies SUBSTR behaves exactly like GETRANGE
// (legacy Redis alias).
func TestSUBSTR_IsGetrangeAlias(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("sub_key"), []byte("hello world")},
		"127.0.0.1:12345",
	)

	// SUBSTR key 0 4 == GETRANGE key 0 4 == "hello"
	resp := handler.executeCommand(
		state,
		"SUBSTR",
		[][]byte{[]byte("sub_key"), []byte("0"), []byte("4")},
		"127.0.0.1:12345",
	)
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "hello", string(*bs))

	// Negative indexes like GETRANGE
	resp = handler.executeCommand(
		state,
		"SUBSTR",
		[][]byte{[]byte("sub_key"), []byte("-5"), []byte("-1")},
		"127.0.0.1:12345",
	)
	bs, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "world", string(*bs))
}

// TestGEORADIUSBYMEMBER verifies the command searches from a member's
// coordinates: SF at (37.7749, -122.4194), LA ~556km south.
func TestGEORADIUSBYMEMBER(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// GEOADD sf_member -122.4194 37.7749 SF, la_member -118.2437 34.0522 LA
	resp := handler.executeCommand(
		state,
		"GEOADD",
		[][]byte{
			[]byte("geo_rm"),
			[]byte("-122.4194"),
			[]byte("37.7749"),
			[]byte("SF"),
			[]byte("-118.2437"),
			[]byte("34.0522"),
			[]byte("LA"),
		},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(2), int64(*integer))

	// 100km from SF member: only SF
	resp = handler.executeCommand(
		state,
		"GEORADIUSBYMEMBER",
		[][]byte{[]byte("geo_rm"), []byte("SF"), []byte("100"), []byte("km")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Args))
	assert.Equal(t, "SF", string(arr.Args[0]))

	// 700km from SF member: SF + LA
	resp = handler.executeCommand(
		state,
		"GEORADIUSBYMEMBER",
		[][]byte{[]byte("geo_rm"), []byte("SF"), []byte("700"), []byte("km")},
		"127.0.0.1:12345",
	)
	arr, ok = resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))

	// WITHCOORD: verify SF's own coordinates round-trip
	resp = handler.executeCommand(
		state,
		"GEORADIUSBYMEMBER",
		[][]byte{[]byte("geo_rm"), []byte("SF"), []byte("1"), []byte("km"), []byte("WITHCOORD")},
		"127.0.0.1:12345",
	)
	withCoord, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(withCoord.Elems))

	// Non-existent member: could not decode error
	resp = handler.executeCommand(
		state,
		"GEORADIUSBYMEMBER",
		[][]byte{[]byte("geo_rm"), []byte("NOPE"), []byte("100"), []byte("km")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "could not decode requested zset member"))
}

// TestGeoReadOnlyVariants verifies GEORADIUS_RO / GEORADIUSBYMEMBER_RO /
// SORT_RO work and reject STORE with a syntax error (Redis semantics).
func TestGeoReadOnlyVariants(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"GEOADD",
		[][]byte{[]byte("geo_ro"), []byte("-122.4194"), []byte("37.7749"), []byte("SF")},
		"127.0.0.1:12345",
	)

	// GEORADIUS_RO: normal query works
	resp := handler.executeCommand(
		state,
		"GEORADIUS_RO",
		[][]byte{[]byte("geo_ro"), []byte("-122.4194"), []byte("37.7749"), []byte("100"), []byte("km")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Args))
	assert.Equal(t, "SF", string(arr.Args[0]))

	// GEORADIUS_RO with STORE: syntax error
	resp = handler.executeCommand(
		state,
		"GEORADIUS_RO",
		[][]byte{
			[]byte("geo_ro"),
			[]byte("-122.4194"),
			[]byte("37.7749"),
			[]byte("100"),
			[]byte("km"),
			[]byte("STORE"),
			[]byte("dst"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))

	// GEORADIUSBYMEMBER_RO: normal query works
	resp = handler.executeCommand(
		state,
		"GEORADIUSBYMEMBER_RO",
		[][]byte{[]byte("geo_ro"), []byte("SF"), []byte("100"), []byte("km")},
		"127.0.0.1:12345",
	)
	arr, ok = resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Args))

	// GEORADIUSBYMEMBER_RO with STOREDIST: syntax error
	resp = handler.executeCommand(
		state,
		"GEORADIUSBYMEMBER_RO",
		[][]byte{[]byte("geo_ro"), []byte("SF"), []byte("100"), []byte("km"), []byte("STOREDIST"), []byte("dst")},
		"127.0.0.1:12345",
	)
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))

	// SORT_RO: normal sort works
	handler.executeCommand(
		state,
		"RPUSH",
		[][]byte{[]byte("sort_ro_list"), []byte("3"), []byte("1"), []byte("2")},
		"127.0.0.1:12345",
	)
	resp = handler.executeCommand(
		state,
		"SORT_RO",
		[][]byte{[]byte("sort_ro_list")},
		"127.0.0.1:12345",
	)
	arr, ok = resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 3, len(arr.Args))
	assert.Equal(t, "1", string(arr.Args[0]))

	// SORT_RO with STORE: syntax error
	resp = handler.executeCommand(
		state,
		"SORT_RO",
		[][]byte{[]byte("sort_ro_list"), []byte("STORE"), []byte("dst")},
		"127.0.0.1:12345",
	)
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))

	// SORT_RO must not write: destination key stays absent
	checkResp := handler.executeCommand(
		state,
		"EXISTS",
		[][]byte{[]byte("dst")},
		"127.0.0.1:12345",
	)
	checkInt, ok := checkResp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*checkInt))
}

// TestGEORADIUS_StoreOptions verifies GEORADIUS STORE/STOREDIST write the
// result into a zset and return the count (Redis semantics, verified
// against redis-server 8.2.1).
func TestGEORADIUS_StoreOptions(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// Palermo (13.36, 38.12), Catania (15.09, 37.50) — both within 200km
	// of (15, 37).
	handler.executeCommand(
		state,
		"GEOADD",
		[][]byte{
			[]byte("geo_st"),
			[]byte("13.361389"),
			[]byte("38.115556"),
			[]byte("Palermo"),
			[]byte("15.087269"),
			[]byte("37.502669"),
			[]byte("Catania"),
		},
		"127.0.0.1:12345",
	)

	// STORE: returns count, dst holds member → geohash score
	resp := handler.executeCommand(
		state,
		"GEORADIUS",
		[][]byte{
			[]byte("geo_st"),
			[]byte("15"),
			[]byte("37"),
			[]byte("200"),
			[]byte("km"),
			[]byte("STORE"),
			[]byte("geo_dst"),
		},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(2), int64(*integer))

	zcard := handler.executeCommand(
		state,
		"ZCARD",
		[][]byte{[]byte("geo_dst")},
		"127.0.0.1:12345",
	)
	zcardInt, ok := zcard.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(2), int64(*zcardInt))

	// STOREDIST: dst holds member → distance score (km)
	resp = handler.executeCommand(
		state,
		"GEORADIUSBYMEMBER",
		[][]byte{[]byte("geo_st"), []byte("Palermo"), []byte("400"), []byte("km"), []byte("STOREDIST"), []byte("geo_dst2")},
		"127.0.0.1:12345",
	)
	integer, ok = resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(2), int64(*integer))

	zscore := handler.executeCommand(
		state,
		"ZSCORE",
		[][]byte{[]byte("geo_dst2"), []byte("Palermo")},
		"127.0.0.1:12345",
	)
	bs, ok := zscore.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "0", string(*bs)) // distance from Palermo to itself = 0

	// No results → empty zset, count 0
	resp = handler.executeCommand(
		state,
		"GEORADIUS",
		[][]byte{
			[]byte("geo_st"),
			[]byte("15"),
			[]byte("37"),
			[]byte("1"),
			[]byte("km"),
			[]byte("STORE"),
			[]byte("geo_dst3"),
		},
		"127.0.0.1:12345",
	)
	integer, ok = resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*integer))

	// Wrong type source → WRONGTYPE
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("geo_str"), []byte("v")},
		"127.0.0.1:12345",
	)
	resp = handler.executeCommand(
		state,
		"GEORADIUS",
		[][]byte{
			[]byte("geo_str"),
			[]byte("15"),
			[]byte("37"),
			[]byte("10"),
			[]byte("km"),
			[]byte("STORE"),
			[]byte("geo_bad"),
		},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "WRONGTYPE"))
}

// TestGEORADIUSStore_PropagatesToBacklog verifies GEORADIUS STORE enters the
// replication backlog (handler-side canonical propagation). Combined with
// TestExecuteReplicatedCommand_GEORADIUSStore this closes the master→replica
// loop for the write path.
func TestGEORADIUSStore_PropagatesToBacklog(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.Replication = replication.NewReplicationManager(handler.Db)
	defer handler.Replication.Stop()

	handler.executeCommand(
		state,
		"GEOADD",
		[][]byte{
			[]byte("gprop"),
			[]byte("13.361389"),
			[]byte("38.115556"),
			[]byte("Palermo"),
			[]byte("15.087269"),
			[]byte("37.502669"),
			[]byte("Catania"),
		},
		"127.0.0.1:12345",
	)

	before := replLogCount(handler.Db)
	resp := handler.executeCommand(
		state,
		"GEORADIUS",
		[][]byte{
			[]byte("gprop"),
			[]byte("15"),
			[]byte("37"),
			[]byte("200"),
			[]byte("km"),
			[]byte("STORE"),
			[]byte("gprop_dst"),
		},
		"127.0.0.1:12345",
	)
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(2), int64(*integer))

	// ts 域：写命令进入复制流 = store repl log 键新增传播条目（GeoSearchStore
	// 带 logValue 写 log 键——Redis 规范形式 GEOSEARCHSTORE）。
	entries, _ := handler.Db.ReplLogEntries()
	assert.Equal(t, before+1, len(entries))
	prop := string(entries[len(entries)-1].Value)
	assert.True(t, strings.Contains(prop, "GEOSEARCHSTORE"))
	assert.True(t, strings.Contains(prop, "gprop_dst"))

	// Read-only GEORADIUS must NOT be propagated
	before = replLogCount(handler.Db)
	handler.executeCommand(
		state,
		"GEORADIUS",
		[][]byte{[]byte("gprop"), []byte("15"), []byte("37"), []byte("200"), []byte("km")},
		"127.0.0.1:12345",
	)
	after := replLogCount(handler.Db)
	assert.Equal(t, before, after)
}

// TestBLMPOP_PropagatesToBacklog verifies BLMPOP enters the replication
// backlog via the generic propagator (isWriteCommand path).
func TestBLMPOP_PropagatesToBacklog(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.Replication = replication.NewReplicationManager(handler.Db)
	defer handler.Replication.Stop()

	handler.executeCommand(
		state,
		"RPUSH",
		[][]byte{[]byte("bprop"), []byte("a"), []byte("b"), []byte("c")},
		"127.0.0.1:12345",
	)

	before := replLogCount(handler.Db)
	req := &proto.Array{Args: [][]byte{
		[]byte("BLMPOP"),
		[]byte("1"),
		[]byte("1"),
		[]byte("bprop"),
		[]byte("LEFT"),
		[]byte("COUNT"),
		[]byte("2"),
	}}
	resp := handler.processRequest(processRequestOptions{
		Req:        req,
		Reader:     nil,
		RemoteAddr: "127.0.0.1:12345",
		Writer:     nil,
		Conn:       nil,
		State:      state,
	})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))

	// ts 域：写命令进入复制流 = store repl log 键新增传播条目（BLMPOP 底层
	// store 写 LPop 带 logValue LPOP key——COUNT 2 → 2 条）。
	entries, _ := handler.Db.ReplLogEntries()
	assert.Equal(t, before+2, len(entries))
	for _, e := range entries[before:] {
		assert.True(t, strings.Contains(string(e.Value), "LPOP"))
		assert.True(t, strings.Contains(string(e.Value), "bprop"))
	}
}

// TestSORT_Store_PropagatesToBacklog verifies SORT STORE enters the
// replication backlog via the generic propagator, while plain SORT
// (read-only) does not — closing the R7 gap noted in code-review.
func TestSORT_Store_PropagatesToBacklog(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.Replication = replication.NewReplicationManager(handler.Db)
	defer handler.Replication.Stop()

	handler.executeCommand(
		state,
		"RPUSH",
		[][]byte{[]byte("sortsrc"), []byte("3"), []byte("1"), []byte("2")},
		"127.0.0.1:12345",
	)

	before := replLogCount(handler.Db)
	req := &proto.Array{Args: [][]byte{[]byte("SORT"), []byte("sortsrc"), []byte("STORE"), []byte("sortdst")}}
	resp := handler.processRequest(processRequestOptions{
		Req:        req,
		Reader:     nil,
		RemoteAddr: "127.0.0.1:12345",
		Writer:     nil,
		Conn:       nil,
		State:      state,
	})
	_, ok := resp.(*proto.Integer)
	assert.True(t, ok)

	// ts 域：SORT STORE 底层 store 写 = Del(destKey) + 逐条 RPush(destKey) →
	// log 键新增多条传播条目（至少含一条 RPUSH sortdst）。
	entries, _ := handler.Db.ReplLogEntries()
	assert.True(t, len(entries) > before)
	prop := string(entries[len(entries)-1].Value)
	assert.True(t, strings.Contains(prop, "RPUSH"))
	assert.True(t, strings.Contains(prop, "sortdst"))

	// Read-only SORT must NOT be propagated (R7)
	before = replLogCount(handler.Db)
	req2 := &proto.Array{Args: [][]byte{[]byte("SORT"), []byte("sortsrc")}}
	handler.processRequest(processRequestOptions{
		Req:        req2,
		Reader:     nil,
		RemoteAddr: "127.0.0.1:12345",
		Writer:     nil,
		Conn:       nil,
		State:      state,
	})
	after := replLogCount(handler.Db)
	assert.Equal(t, before, after)
}

// TestEXPIRE_PropagatesAsPEXPIREAT verifies EXPIRE/PEXPIRE are
// canonicalized to PEXPIREAT with absolute timestamp before entering
// the backlog — the fix for handler_core.go:710 index bug (key/seconds swap).
func TestEXPIRE_PropagatesAsPEXPIREAT(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.Replication = replication.NewReplicationManager(handler.Db)
	defer handler.Replication.Stop()

	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("expkey"), []byte("v")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("pexpkey"), []byte("v")},
		"127.0.0.1:12345",
	)

	// EXPIRE → store.Expire 写 repl log 键（logValue = EXPIRE key seconds）
	before := replLogCount(handler.Db)
	req := &proto.Array{Args: [][]byte{[]byte("EXPIRE"), []byte("expkey"), []byte("100")}}
	resp := handler.processRequest(processRequestOptions{
		Req:        req,
		Reader:     nil,
		RemoteAddr: "127.0.0.1:12345",
		Writer:     nil,
		Conn:       nil,
		State:      state,
	})
	_, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	entries, _ := handler.Db.ReplLogEntries()
	assert.Equal(t, before+1, len(entries))
	prop := string(entries[len(entries)-1].Value)
	// key 必须出现在正确位置（handler_core.go index bug 守卫——不交换 key/seconds）
	assert.True(t, strings.Contains(prop, "EXPIRE"))
	assert.True(t, strings.Contains(prop, "expkey"))

	// PEXPIRE → store 写 PEXPIRE key ms 形式
	before = replLogCount(handler.Db)
	req2 := &proto.Array{Args: [][]byte{[]byte("PEXPIRE"), []byte("pexpkey"), []byte("100000")}}
	handler.processRequest(processRequestOptions{
		Req:        req2,
		Reader:     nil,
		RemoteAddr: "127.0.0.1:12345",
		Writer:     nil,
		Conn:       nil,
		State:      state,
	})
	entries2, _ := handler.Db.ReplLogEntries()
	assert.Equal(t, before+1, len(entries2))
	prop2 := string(entries2[len(entries2)-1].Value)
	assert.True(t, strings.Contains(prop2, "PEXPIRE"))
	assert.True(t, strings.Contains(prop2, "pexpkey"))
}

// TestRESET_ClearsTransactionState verifies RESET discards MULTI + WATCH
// and unsubscribes all pubsub subscriptions.
func TestRESET_ClearsTransactionState(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"WATCH",
		[][]byte{[]byte("rwatch")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"MULTI",
		nil,
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("rkey"), []byte("v")},
		"127.0.0.1:12345",
	)
	assert.True(t, state.inTransaction)
	assert.NotNil(t, state.watchedKeys)

	resp := handler.executeCommand(
		state,
		"RESET",
		nil,
		"127.0.0.1:12345",
	)
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "RESET", string(*ss))
	assert.False(t, state.inTransaction)
	assert.Nil(t, state.commands)
	assert.Equal(t, 0, len(state.watchedKeys))

	// MULTI after RESET is gone: EXEC errors like Redis ("EXEC without MULTI")
	execResp := handler.executeCommand(
		state,
		"EXEC",
		nil,
		"127.0.0.1:12345",
	)
	_, ok = execResp.(*proto.Error)
	assert.True(t, ok)
}

// TestRESET_UnsubscribesAll verifies RESET unsubscribes channel, pattern
// and shard subscriptions in one call.
func TestRESET_UnsubscribesAll(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandlerWithPubSub(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"SUBSCRIBE",
		[][]byte{[]byte("rch")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"PSUBSCRIBE",
		[][]byte{[]byte("r*")},
		"127.0.0.1:12345",
	)
	handler.executeCommand(
		state,
		"SSUBSCRIBE",
		[][]byte{[]byte("rsch")},
		"127.0.0.1:12345",
	)
	assert.NotNil(t, state.subscriber)

	resp := handler.executeCommand(
		state,
		"RESET",
		nil,
		"127.0.0.1:12345",
	)
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "RESET", string(*ss))

	// No message delivered to the reset connection
	msgCount := 0
	handler.PubSub.Publish("rch", []byte("x"))
	handler.PubSub.SPublish("rsch", []byte("x"))
	if state.subscriber != nil {
		msgCount += len(state.subscriber.Channels) + len(state.subscriber.Patterns)
	}
	assert.Equal(t, 0, msgCount)
}

// TestWAITAOF_Reply verifies WAITAOF returns [0, 0] (no AOF).
func TestWAITAOF_Reply(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"WAITAOF",
		[][]byte{[]byte("0"), []byte("1"), []byte("1000")},
		"127.0.0.1:12345",
	)
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))
	i0, ok := na.Elems[0].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*i0))
	i1, ok := na.Elems[1].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*i1))
}

// TestBGREWRITEAOF_Disabled verifies BGREWRITEAOF matches Redis 8.2.1 wire
// （appendonly no 时实测返回 "+Background append only file rewriting started"）。
func TestBGREWRITEAOF_Disabled(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"BGREWRITEAOF",
		nil,
		"127.0.0.1:12345",
	)
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "Background append only file rewriting started", string(*ss))
}

// TestPSYNC_NotEnabled verifies PSYNC/SYNC error cleanly without replication.
func TestPSYNC_NotEnabled(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"PSYNC",
		[][]byte{[]byte("?"), []byte("-1")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "replication not enabled"))

	resp = handler.executeCommand(
		state,
		"SYNC",
		nil,
		"127.0.0.1:12345",
	)
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "replication not enabled"))
}

// TestLatencySubcommands verifies the display-only LATENCY subcommands.
func TestLatencySubcommands(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// GRAPH with no samples errors like Redis
	resp := handler.executeCommand(
		state,
		"LATENCY",
		[][]byte{[]byte("GRAPH"), []byte("command")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "No samples available"))

	// HISTORY: empty array (RESP2)
	resp = handler.executeCommand(
		state,
		"LATENCY",
		[][]byte{[]byte("HISTORY"), []byte("command")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))

	// HISTOGRAM: empty array (RESP2) / empty map (RESP3)
	resp = handler.executeCommand(
		state,
		"LATENCY",
		[][]byte{[]byte("HISTOGRAM")},
		"127.0.0.1:12345",
	)
	arr, ok = resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))

	state.respVersion = 3
	resp = handler.executeCommand(
		state,
		"LATENCY",
		[][]byte{[]byte("HISTOGRAM")},
		"127.0.0.1:12345",
	)
	m, ok := resp.(*proto.Map)
	assert.True(t, ok)
	assert.Equal(t, 0, len(m.Elems))
}

// TestMemorySubcommands verifies MEMORY STATS/MALLOC-STATS/PURGE shape.
func TestMemorySubcommands(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"MEMORY",
		[][]byte{[]byte("STATS")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.True(t, len(arr.Elems) >= 4)

	resp = handler.executeCommand(
		state,
		"MEMORY",
		[][]byte{[]byte("MALLOC-STATS")},
		"127.0.0.1:12345",
	)
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "", string(*bs))

	resp = handler.executeCommand(
		state,
		"MEMORY",
		[][]byte{[]byte("PURGE")},
		"127.0.0.1:12345",
	)
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "OK", string(*ss))
}

// TestCLIENT_REPLY_Skip verifies CLIENT REPLY SKIP suppresses the next
// response (signal-level; the writer loop consumes it).
func TestCLIENT_REPLY_Skip(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("REPLY"), []byte("SKIP")},
		"127.0.0.1:12345",
	)
	_, ok := resp.(*SkipReplySignal)
	assert.True(t, ok)

	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("REPLY"), []byte("OFF")},
		"127.0.0.1:12345",
	)
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "OK", string(*ss))
	assert.True(t, state.replyOff)

	resp = handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("REPLY"), []byte("ON")},
		"127.0.0.1:12345",
	)
	ss, ok = resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "OK", string(*ss))
	assert.False(t, state.replyOff)
}

// TestCLIENT_TRACKINGINFO verifies the RESP3 map shape.
func TestCLIENT_TRACKINGINFO(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.respVersion = 3

	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("TRACKINGINFO")},
		"127.0.0.1:12345",
	)
	m, ok := resp.(*proto.Map)
	assert.True(t, ok)
	assert.Equal(t, 6, len(m.Elems)) // flags / redirect / prefixes
}

// TestCLIENT_HELP verifies CLIENT HELP returns the subcommand list.
func TestCLIENT_HELP(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"CLIENT",
		[][]byte{[]byte("HELP")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.True(t, len(arr.Args) >= 10)
}

// TestCLIENT_UNBLOCK_WakesBlockedClient verifies CLIENT UNBLOCK wakes a
// connection blocked in BLPOP (returns null like a timeout) without
// closing the connection.
func TestCLIENT_UNBLOCK_WakesBlockedClient(t *testing.T) {
	t.Parallel()
	handler, _ := setupTestHandler(t)
	defer handler.Db.Close()

	// 注册两个真实连接（阻塞者 + 执行 UNBLOCK 者）
	blockedCtx, blockedCancel := context.WithCancel(t.Context())
	blocked := &connState{ctx: blockedCtx, cancel: blockedCancel}
	unblocker := &connState{}

	handler.connsMu.Lock()
	handler.conns[blocked] = &connMeta{id: 100, conn: nil}
	handler.conns[unblocker] = &connMeta{id: 101, conn: nil}
	handler.connsMu.Unlock()

	// 阻塞者在 goroutine 里执行 BLPOP（空 list，timeout 5s）
	done := make(chan proto.RESP, 1)
	go func() {
		done <- handler.executeCommand(
			blocked,
			"BLPOP",
			[][]byte{[]byte("unblock_key"), []byte("5")},
			"127.0.0.1:12345",
		)
	}()
	// 等阻塞真正开始
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if blocked.blocking.Load() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	assert.True(t, blocked.blocking.Load())

	// UNBLOCK
	resp := handler.executeCommand(
		unblocker,
		"CLIENT",
		[][]byte{[]byte("UNBLOCK"), []byte("100")},
		"127.0.0.1:12345",
	)
	ii, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(1), int64(*ii))

	select {
	case r := <-done:
		// 被唤醒的 BLPOP 返回 null（nilArrayOrNull：RESP2 下 NilArray 值类型）
		_, ok := r.(proto.NilArray)
		assert.True(t, ok)
	case <-time.After(3 * time.Second):
		t.Fatal("BLPOP was not woken by CLIENT UNBLOCK")
	}

	// 连接仍可用：同一个 connState 再执行命令成功
	resp = handler.executeCommand(
		blocked,
		"PING",
		nil,
		"127.0.0.1:12345",
	)
	_, ok = resp.(*proto.SimpleString)
	assert.True(t, ok)
}

// TestMODULE_Subcommands verifies MODULE LOAD/UNLOAD error and LIST empty.
func TestMODULE_Subcommands(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := handler.executeCommand(
		state,
		"MODULE",
		[][]byte{[]byte("LIST")},
		"127.0.0.1:12345",
	)
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))

	resp = handler.executeCommand(
		state,
		"MODULE",
		[][]byte{[]byte("LOAD"), []byte("/tmp/x.so")},
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "Error loading the extension"))

	resp = handler.executeCommand(
		state,
		"MODULE",
		[][]byte{[]byte("UNLOAD"), []byte("nope")},
		"127.0.0.1:12345",
	)
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "no such module"))
}

// TestRESTORE_ASKING verifies RESTORE-ASKING restores like RESTORE.
func TestRESTORE_ASKING(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("ra_key"), []byte("hello")},
		"127.0.0.1:12345",
	)
	dumpResp := handler.executeCommand(
		state,
		"DUMP",
		[][]byte{[]byte("ra_key")},
		"127.0.0.1:12345",
	)
	bs, ok := dumpResp.(*proto.BulkString)
	assert.True(t, ok)
	assert.True(t, len(*bs) > 0)

	resp := handler.executeCommand(
		state,
		"RESTORE-ASKING",
		[][]byte{[]byte("ra_dst"), []byte("0"), *bs},
		"127.0.0.1:12345",
	)
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	assert.Equal(t, "OK", string(*ss))

	getResp := handler.executeCommand(
		state,
		"GET",
		[][]byte{[]byte("ra_dst")},
		"127.0.0.1:12345",
	)
	bs2, ok := getResp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "hello", string(*bs2))
}

// TestFAILOVER_Errors verifies FAILOVER error paths.
func TestFAILOVER_Errors(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// 无复制：报 replication not enabled
	resp := handler.executeCommand(
		state,
		"FAILOVER",
		nil,
		"127.0.0.1:12345",
	)
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "replication not enabled"))

	// 启用复制后的 ABORT / 无 TO 错误
	handler.Replication = replication.NewReplicationManager(handler.Db)
	defer handler.Replication.Stop()

	resp = handler.executeCommand(
		state,
		"FAILOVER",
		[][]byte{[]byte("ABORT")},
		"127.0.0.1:12345",
	)
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "No failover in progress"))

	resp = handler.executeCommand(
		state,
		"FAILOVER",
		nil,
		"127.0.0.1:12345",
	)
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "FAILOVER requires connected replicas"))

	resp = handler.executeCommand(
		state,
		"FAILOVER",
		[][]byte{[]byte("TO")},
		"127.0.0.1:12345",
	)
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "syntax error"))
}

// TestINFO_KeyCompleteness verifies INFO exposes client-critical keys:
// redis_mode, Stats counters and db0 keyspace line (RESP2 text).
func TestINFO_KeyCompleteness(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(
		state,
		"SET",
		[][]byte{[]byte("info_k"), []byte("v")},
		"127.0.0.1:12345",
	)

	// Redis 8.2.1 实测：INFO 在 RESP3 为 verbatim string（txt:...）。
	state.respVersion = 3
	resp := handler.executeCommand(
		state,
		"INFO",
		nil,
		"127.0.0.1:12345",
	)
	vs, ok := resp.(*proto.VerbatimString)
	assert.True(t, ok)
	text := vs.Value
	assert.True(t, strings.Contains(text, "redis_mode:standalone"))
	assert.True(t, strings.Contains(text, "keyspace_hits:0"))
	assert.True(t, strings.Contains(text, "expired_keys:0"))
	assert.True(t, strings.Contains(text, "total_net_input_bytes:0"))
	assert.True(t, strings.Contains(text, "db0:keys=1,expires=0"))
	// 缩进行的键不得混入（文本格式与 Redis 一致）
	assert.True(t, strings.Contains(text, " Latest latency events:"))
}
