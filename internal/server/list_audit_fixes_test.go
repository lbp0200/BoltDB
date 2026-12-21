package server

// list_audit_fixes_test.go — list 审核修复的 server 层回归（dispatch/RESP
// 形状/错误文案），与 store 层 list_audit_fixes_test.go 配套。

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func listAuditSimple(t *testing.T, resp proto.RESP) string {
	t.Helper()
	ss, ok := resp.(*proto.SimpleString)
	assert.True(t, ok)
	return string(*ss)
}

func listAuditExec(t *testing.T, handler *Handler, state *connState, cmd string, args ...string) proto.RESP {
	t.Helper()
	raw := make([][]byte, len(args))
	for i, a := range args {
		raw[i] = []byte(a)
	}
	return handler.executeCommand(state, cmd, raw, "127.0.0.1:12345")
}

// TestListAudit_Server_LPopRPopCountShapes 守卫 LS-09/LS-03/LS-17：
// LPOP/RPOP count → 数组；空串元素回空 bulk；缺失回 nil；参数校验文案。
func TestListAudit_Server_LPopRPopCountShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(state, "RPUSH", [][]byte{[]byte("k"), []byte("a"), []byte("b"), []byte("c")}, "127.0.0.1:12345")

	// LPOP k 2 → 数组
	resp := listAuditExec(t, handler, state, "LPOP", "k", "2")
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))
	assert.Equal(t, "a", string(arr.Args[0]))
	assert.Equal(t, "b", string(arr.Args[1]))

	// RPOP k 5 超量 → 剩余全给（单元素仍是数组）
	resp = listAuditExec(t, handler, state, "RPOP", "k", "5")
	arr, ok = resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Args))
	assert.Equal(t, "c", string(arr.Args[0]))

	// 缺失键 + count → RESP2 nil array
	resp = listAuditExec(t, handler, state, "LPOP", "missing", "2")
	_, ok = resp.(proto.NilArray)
	assert.True(t, ok)

	// 存在的 list + count 0 → 空数组；缺失键仍为 nil array。
	listAuditExec(t, handler, state, "RPUSH", "k2", "x")
	resp = listAuditExec(t, handler, state, "LPOP", "k2", "0")
	arr, ok = resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))
	resp = listAuditExec(t, handler, state, "RPOP", "k2", "0")
	arr, ok = resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(arr.Args))
	resp = listAuditExec(t, handler, state, "LPOP", "missing-zero", "0")
	_, ok = resp.(proto.NilArray)
	assert.True(t, ok)
	resp = listAuditExec(t, handler, state, "LLEN", "k2")
	assert.Equal(t, int64(1), shapeInteger(t, resp))

	// 负数 / 非数字 → 文案对齐 Redis 8.2.1
	resp = listAuditExec(t, handler, state, "LPOP", "k2", "-1")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR value is out of range, must be positive", string(*errResp))

	resp = listAuditExec(t, handler, state, "RPOP", "k2", "abc")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR value is out of range, must be positive", string(*errResp))

	// 无 count 返回单 bulk；空串元素返回空 bulk 而非 nil
	listAuditExec(t, handler, state, "RPUSH", "k3", "", "y")
	resp = listAuditExec(t, handler, state, "LPOP", "k3")
	bs, ok := resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, 0, len(*bs))

	resp = listAuditExec(t, handler, state, "LINDEX", "k3", "0")
	bs, ok = resp.(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "y", string(*bs))

	// 缺失键无 count → nil bulk
	resp = listAuditExec(t, handler, state, "RPOP", "missing2")
	shapeIsNilBulk(t, resp)
}

// TestListAudit_Server_LPosShapes 守卫 LS-10：LPOS 单值整数 / COUNT 整数数组 /
// 缺失键 COUNT 空数组 / 参数错误文案。
func TestListAudit_Server_LPosShapes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	handler.executeCommand(state, "RPUSH", [][]byte{
		[]byte("k"), []byte("a"), []byte("b"), []byte("a"), []byte("c"), []byte("a"),
	}, "127.0.0.1:12345")

	// 单值：整数
	resp := listAuditExec(t, handler, state, "LPOS", "k", "a", "RANK", "2")
	assert.Equal(t, int64(2), shapeInteger(t, resp))

	// COUNT 0：整数数组（不是 bulk string）
	resp = listAuditExec(t, handler, state, "LPOS", "k", "a", "COUNT", "0")
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(na.Elems))
	for i, want := range []int64{0, 2, 4} {
		intVal, isInt := na.Elems[i].(*proto.Integer)
		assert.True(t, isInt)
		assert.Equal(t, want, int64(*intVal))
	}

	// 负 rank + COUNT：按扫描方向（尾到前）
	resp = listAuditExec(t, handler, state, "LPOS", "k", "a", "RANK", "-1", "COUNT", "2")
	na, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))
	assert.Equal(t, int64(4), int64(*na.Elems[0].(*proto.Integer)))
	assert.Equal(t, int64(2), int64(*na.Elems[1].(*proto.Integer)))

	// 负 rank + MAXLEN（从尾起算）
	resp = listAuditExec(t, handler, state, "LPOS", "k", "a", "RANK", "-2", "MAXLEN", "3")
	assert.Equal(t, int64(2), shapeInteger(t, resp))

	// 缺失键：单值 → nil bulk；COUNT → 空数组
	resp = listAuditExec(t, handler, state, "LPOS", "missing", "a")
	shapeIsNilBulk(t, resp)
	resp = listAuditExec(t, handler, state, "LPOS", "missing", "a", "COUNT", "0")
	na, ok = resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 0, len(na.Elems))

	// 无匹配 + 单值 → nil
	resp = listAuditExec(t, handler, state, "LPOS", "k", "zzz")
	shapeIsNilBulk(t, resp)

	// 参数校验文案
	resp = listAuditExec(t, handler, state, "LPOS", "k", "a", "RANK", "0")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list", string(*errResp))

	resp = listAuditExec(t, handler, state, "LPOS", "k", "a", "COUNT", "-1")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR COUNT can't be negative", string(*errResp))

	resp = listAuditExec(t, handler, state, "LPOS", "k", "a", "MAXLEN", "-1")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR MAXLEN can't be negative", string(*errResp))

	resp = listAuditExec(t, handler, state, "LPOS", "k", "a", "RANK", "abc")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR value is not an integer or out of range", string(*errResp))
}

// TestListAudit_Server_LInsertRPopLPushWrongType 守卫 LS-08：
// LINSERT / RPOPLPUSH / LMOVE 对非 list 键报 WRONGTYPE。
func TestListAudit_Server_LInsertRPopLPushWrongType(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	listAuditExec(t, handler, state, "SET", "str", "v")
	listAuditExec(t, handler, state, "HSET", "h", "f", "v")

	for _, key := range []string{"str", "h"} {
		resp := listAuditExec(t, handler, state, "LINSERT", key, "BEFORE", "p", "v")
		errResp, ok := resp.(*proto.Error)
		assert.True(t, ok)
		assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value", string(*errResp))

		resp = listAuditExec(t, handler, state, "RPOPLPUSH", key, "dst")
		errResp, ok = resp.(*proto.Error)
		assert.True(t, ok)
		assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value", string(*errResp))

		resp = listAuditExec(t, handler, state, "LMOVE", key, "dst", "LEFT", "RIGHT")
		errResp, ok = resp.(*proto.Error)
		assert.True(t, ok)
		assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value", string(*errResp))
	}
}

// TestListAudit_Server_LSetErrors 守卫 LS-15：LSET 缺失键 / 越界错误文案。
func TestListAudit_Server_LSetErrors(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	resp := listAuditExec(t, handler, state, "LSET", "missing", "0", "v")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR no such key", string(*errResp))

	listAuditExec(t, handler, state, "RPUSH", "k", "a")
	resp = listAuditExec(t, handler, state, "LSET", "k", "3", "v")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR index out of range", string(*errResp))
}

// TestListAudit_Server_LMPopErrors 守卫 LS-12：LMPOP/BLMPOP 文案与尾随垃圾校验。
func TestListAudit_Server_LMPopErrors(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	listAuditExec(t, handler, state, "RPUSH", "k", "a")

	resp := listAuditExec(t, handler, state, "LMPOP", "1", "k", "LEFT", "COUNT", "0")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR count should be greater than 0", string(*errResp))

	resp = listAuditExec(t, handler, state, "LMPOP", "1", "k", "LEFT", "XTRA")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR syntax error", string(*errResp))

	resp = listAuditExec(t, handler, state, "LMPOP", "1", "k", "LEFT", "COUNT", "-1")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR count should be greater than 0", string(*errResp))

	// BLMPOP 同文案
	resp = listAuditExec(t, handler, state, "BLMPOP", "0", "1", "k", "LEFT", "COUNT", "0")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR count should be greater than 0", string(*errResp))

	resp = listAuditExec(t, handler, state, "BLMPOP", "0", "1", "k", "LEFT", "TRAILING")
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "ERR syntax error", string(*errResp))

	// 正常 LMPOP → 嵌套数组 [key, [vals]]
	resp = listAuditExec(t, handler, state, "LMPOP", "1", "k", "LEFT")
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))
	assert.Equal(t, "k", string(*na.Elems[0].(*proto.BulkString)))
}

// TestListAudit_Server_EmptyListVanishes 守卫 LS-07a：弹空即删键，
// EXISTS/TYPE/KEYS/DBSIZE 一致；LPUSHX 不复活。
func TestListAudit_Server_EmptyListVanishes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	listAuditExec(t, handler, state, "RPUSH", "k", "a")
	resp := listAuditExec(t, handler, state, "LPOP", "k")
	assert.Equal(t, "a", shapeBulkString(t, resp, 1))

	assert.Equal(t, int64(0), shapeInteger(t, listAuditExec(t, handler, state, "EXISTS", "k")))
	assert.Equal(t, "none", listAuditSimple(t, listAuditExec(t, handler, state, "TYPE", "k")))
	assert.Equal(t, int64(0), shapeInteger(t, listAuditExec(t, handler, state, "DBSIZE")))
	keysResp := listAuditExec(t, handler, state, "KEYS", "*")
	keysArr, ok := keysResp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 0, len(keysArr.Args))

	// LPUSHX/RPUSHX 不复活
	assert.Equal(t, int64(0), shapeInteger(t, listAuditExec(t, handler, state, "LPUSHX", "k", "x")))
	assert.Equal(t, int64(0), shapeInteger(t, listAuditExec(t, handler, state, "RPUSHX", "k", "y")))
	assert.Equal(t, int64(0), shapeInteger(t, listAuditExec(t, handler, state, "EXISTS", "k")))
}

// TestListAudit_Server_SetOverwritesList 守卫 LS-14：SET 无条件覆盖 list 键。
func TestListAudit_Server_SetOverwritesList(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	listAuditExec(t, handler, state, "RPUSH", "k", "a", "b")
	resp := listAuditExec(t, handler, state, "SET", "k", "v")
	assert.Equal(t, "OK", listAuditSimple(t, resp))
	assert.Equal(t, "string", listAuditSimple(t, listAuditExec(t, handler, state, "TYPE", "k")))
	assert.Equal(t, "v", shapeBulkString(t, listAuditExec(t, handler, state, "GET", "k"), 1))

	resp = listAuditExec(t, handler, state, "LRANGE", "k", "0", "-1")
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value", string(*errResp))
}

// TestListAudit_Server_NestedKeyIsolation 守卫 LS-06：嵌套键 a 与 a:1 互不影响，
// 存储键不泄漏到 SCAN/KEYS。
func TestListAudit_Server_NestedKeyIsolation(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	listAuditExec(t, handler, state, "RPUSH", "a", "1", "2")
	listAuditExec(t, handler, state, "RPUSH", "a:1", "x", "y")

	assert.Equal(t, int64(1), shapeInteger(t, listAuditExec(t, handler, state, "DEL", "a")))
	assert.Equal(t, int64(1), shapeInteger(t, listAuditExec(t, handler, state, "EXISTS", "a:1")))
	// RENAME a -> b 后 a:1 仍在
	listAuditExec(t, handler, state, "RPUSH", "a", "1")
	assert.Equal(t, "OK", listAuditSimple(t, listAuditExec(t, handler, state, "RENAME", "a", "b")))
	assert.Equal(t, int64(1), shapeInteger(t, listAuditExec(t, handler, state, "EXISTS", "a:1")))

	// SCAN 只返回逻辑键（RawString 形态：*2 / $cursor / *N / $key）
	scanResp := listAuditExec(t, handler, state, "SCAN", "0")
	raw, ok := scanResp.(proto.RawString)
	assert.True(t, ok)
	rawStr := string(raw)
	assert.True(t, strings.Contains(rawStr, "a:1"))
	assert.True(t, strings.Contains(rawStr, "b"))
	assert.True(t, !strings.Contains(rawStr, "LIST|"))
	keysResp := listAuditExec(t, handler, state, "KEYS", "*")
	ka, isArr := keysResp.(*proto.Array)
	assert.True(t, isArr)
	assert.Equal(t, 2, len(ka.Args))
	for _, k := range ka.Args {
		ks := string(k)
		assert.True(t, ks == "a:1" || ks == "b")
	}
}

// TestListAudit_Server_ExpiredNonListWritable 守卫 LS-07b：过期键上的写路径
// 不再 WRONGTYPE 拒写（过期 string 上 RPUSH 正常建列表）。
func TestListAudit_Server_ExpiredNonListWritable(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	listAuditExec(t, handler, state, "SET", "s", "v")
	listAuditExec(t, handler, state, "PEXPIREAT", "s", "1")
	// PEXPIREAT 过去时间 → 立即删除
	assert.Equal(t, int64(0), shapeInteger(t, listAuditExec(t, handler, state, "EXISTS", "s")))
	resp := listAuditExec(t, handler, state, "RPUSH", "s", "x")
	assert.Equal(t, int64(1), shapeInteger(t, resp))
	assert.Equal(t, "list", listAuditSimple(t, listAuditExec(t, handler, state, "TYPE", "s")))
}
