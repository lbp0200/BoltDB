package server

// key_audit_fixes_test.go — 通用键命令审核报告
// （docs/audits/key-code-audit-2026-12-21.md）修复项的回归守卫。

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

func keyAuditErr(t *testing.T, resp proto.RESP) string {
	t.Helper()
	e, ok := resp.(*proto.Error)
	assert.True(t, ok)
	return string(*e)
}

func keyAuditExec(t *testing.T, handler *Handler, state *connState, cmd string, args ...string) proto.RESP {
	t.Helper()
	byteArgs := make([][]byte, len(args))
	for i, a := range args {
		byteArgs[i] = []byte(a)
	}
	return handler.executeCommand(state, cmd, byteArgs, "127.0.0.1:12345")
}

// TestKeyAudit_ArityLowercaseAndExtra 守卫 K-01/02：小写命令名 + 精确参数数。
func TestKeyAudit_ArityLowercaseAndExtra(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	cases := []struct {
		cmd  string
		args []string
		want string
	}{
		{"DEL", nil, "ERR wrong number of arguments for 'del' command"},
		{"UNLINK", nil, "ERR wrong number of arguments for 'unlink' command"},
		{"EXISTS", nil, "ERR wrong number of arguments for 'exists' command"},
		{"TOUCH", nil, "ERR wrong number of arguments for 'touch' command"},
		{"TYPE", nil, "ERR wrong number of arguments for 'type' command"},
		{"TYPE", []string{"k", "x"}, "ERR wrong number of arguments for 'type' command"},
		{"DUMP", []string{"k", "x"}, "ERR wrong number of arguments for 'dump' command"},
		{"TTL", []string{"k", "x"}, "ERR wrong number of arguments for 'ttl' command"},
		{"PTTL", []string{"k", "x"}, "ERR wrong number of arguments for 'pttl' command"},
		{"PERSIST", []string{"k", "x"}, "ERR wrong number of arguments for 'persist' command"},
		{"EXPIRETIME", []string{"k", "x"}, "ERR wrong number of arguments for 'expiretime' command"},
		{"PEXPIRETIME", []string{"k", "x"}, "ERR wrong number of arguments for 'pexpiretime' command"},
		{"KEYS", []string{"*", "x"}, "ERR wrong number of arguments for 'keys' command"},
		{"RANDOMKEY", []string{"x"}, "ERR wrong number of arguments for 'randomkey' command"},
		{"RENAME", []string{"a", "b", "c"}, "ERR wrong number of arguments for 'rename' command"},
		{"RENAMENX", []string{"a"}, "ERR wrong number of arguments for 'renamenx' command"},
		{"EXPIRE", []string{"k"}, "ERR wrong number of arguments for 'expire' command"},
		{"EXPIREAT", []string{"k"}, "ERR wrong number of arguments for 'expireat' command"},
		{"PEXPIRE", []string{"k"}, "ERR wrong number of arguments for 'pexpire' command"},
		{"PEXPIREAT", []string{"k"}, "ERR wrong number of arguments for 'pexpireat' command"},
		{"RESTORE", []string{"k", "payload"}, "ERR wrong number of arguments for 'restore' command"},
		{"OBJECT", nil, "ERR wrong number of arguments for 'object' command"},
		{"SORT", nil, "ERR wrong number of arguments for 'sort' command"},
		{"SORT_RO", nil, "ERR wrong number of arguments for 'sort_ro' command"},
		{"SWAPDB", []string{"0"}, "ERR wrong number of arguments for 'swapdb' command"},
		{"COPY", []string{"a"}, "ERR wrong number of arguments for 'copy' command"},
	}
	for _, c := range cases {
		resp := keyAuditExec(t, handler, state, c.cmd, c.args...)
		got := keyAuditErr(t, resp)
		if got != c.want {
			t.Errorf("%s %v: got %q, want %q", c.cmd, c.args, got, c.want)
		}
	}
}

// TestKeyAudit_ExpireOptionsAllCommands 守卫 K-04：四命令统一支持 NX/XX/GT/LT。
func TestKeyAudit_ExpireOptionsAllCommands(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// PEXPIRE NX/XX/GT/LT（原实现完全忽略选项）
	keyAuditExec(t, handler, state, "SET", "k", "v")
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIRE", "k", "100000", "NX")))
	// 已有 TTL：NX → 0
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIRE", "k", "100000", "NX")))
	// XX → 1
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIRE", "k", "100000", "XX")))
	// GT 更小 → 0
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIRE", "k", "1000", "GT")))
	// LT 更小 → 1
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIRE", "k", "1000", "LT")))
	// EXPIREAT NX（已有 TTL → 0）
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXPIREAT", "k", "2000000000", "NX")))
	// PEXPIREAT XX（有 TTL → 1）
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIREAT", "k", "2000000000000", "XX")))

	// 无 TTL 键：XX → 0；GT → 0；LT → 1
	keyAuditExec(t, handler, state, "SET", "k2", "v")
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIRE", "k2", "1000", "XX")))
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXPIRE", "k2", "100", "GT")))
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "EXPIRE", "k2", "100", "LT")))

	// 不存在键：任何条件 → 0
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXPIRE", "nokey", "100", "NX")))
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIRE", "nokey", "100", "XX")))
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXPIREAT", "nokey", "2000000000", "GT")))

	// 条件冲突与未知选项
	assert.Equal(t, "ERR NX and XX, GT or LT options at the same time are not compatible",
		keyAuditErr(t, keyAuditExec(t, handler, state, "EXPIRE", "k", "100", "NX", "XX")))
	assert.Equal(t, "ERR GT and LT options at the same time are not compatible",
		keyAuditErr(t, keyAuditExec(t, handler, state, "EXPIRE", "k", "100", "GT", "LT")))
	assert.Equal(t, "ERR Unsupported option FOO",
		keyAuditErr(t, keyAuditExec(t, handler, state, "EXPIRE", "k", "100", "FOO")))
	assert.Equal(t, "ERR Unsupported option FOO",
		keyAuditErr(t, keyAuditExec(t, handler, state, "PEXPIRE", "k", "100", "FOO")))
	assert.Equal(t, "ERR Unsupported option foo",
		keyAuditErr(t, keyAuditExec(t, handler, state, "EXPIRE", "k", "100", "foo")))

	// 溢出：秒*1000 超出 int64 / 相对 ms 溢出
	assert.Equal(t, "ERR invalid expire time in 'expire' command",
		keyAuditErr(t, keyAuditExec(t, handler, state, "EXPIRE", "k", "10000000000000000")))
	assert.Equal(t, "ERR invalid expire time in 'expireat' command",
		keyAuditErr(t, keyAuditExec(t, handler, state, "EXPIREAT", "k", "10000000000000000")))
	assert.Equal(t, "ERR invalid expire time in 'pexpire' command",
		keyAuditErr(t, keyAuditExec(t, handler, state, "PEXPIRE", "k", "9223372036854775807")))
	// 大但合法：1e11 秒可设置
	keyAuditExec(t, handler, state, "SET", "big", "v")
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "EXPIRE", "big", "100000000000")))
	// PEXPIREAT 最大 int64：合法（绝对时刻）
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "PEXPIREAT", "big", "9223372036854775807")))

	// 条件通过 + 过去时刻 → 删除键回 1（LT 负 TTL）
	keyAuditExec(t, handler, state, "SET", "k3", "v")
	keyAuditExec(t, handler, state, "EXPIRE", "k3", "100")
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "EXPIRE", "k3", "-5", "LT")))
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXISTS", "k3")))
	// GT + 负 TTL → 不设置不删除
	keyAuditExec(t, handler, state, "SET", "k4", "v")
	keyAuditExec(t, handler, state, "EXPIRE", "k4", "100")
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXPIRE", "k4", "-5", "GT")))
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "EXISTS", "k4")))
}

// TestKeyAudit_RenameSameKey 守卫 K-05：同键/过期键语义。
func TestKeyAudit_RenameSameKey(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	keyAuditExec(t, handler, state, "SET", "a", "1")
	// 同键存在 → OK（no-op）
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "RENAME", "a", "a"))
	// 同键不存在 → no such key
	assert.Equal(t, "ERR no such key", keyAuditErr(t, keyAuditExec(t, handler, state, "RENAME", "nokey", "nokey")))
	assert.Equal(t, "ERR no such key", keyAuditErr(t, keyAuditExec(t, handler, state, "RENAMENX", "nokey", "nokey")))
	// 同键存在 RENAMENX → 0
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "RENAMENX", "a", "a")))

	// 过期源键：EXPIREAT 过去 → 已删 → no such key
	keyAuditExec(t, handler, state, "SET", "b", "1")
	keyAuditExec(t, handler, state, "EXPIREAT", "b", "1")
	assert.Equal(t, "ERR no such key", keyAuditErr(t, keyAuditExec(t, handler, state, "RENAME", "b", "c")))

	// 过期目标不阻塞 RENAMENX
	keyAuditExec(t, handler, state, "SET", "src", "1")
	keyAuditExec(t, handler, state, "SET", "dst", "2")
	keyAuditExec(t, handler, state, "EXPIREAT", "dst", "1")
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "RENAMENX", "src", "dst")))
	assert.Equal(t, "1", shapeBulkString(t, keyAuditExec(t, handler, state, "GET", "dst"), 1))
}

// TestKeyAudit_Copy 守卫 K-06：同键/DB 参数/未知选项。
func TestKeyAudit_Copy(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	keyAuditExec(t, handler, state, "SET", "a", "1")
	// 同键（存在或不存在）→ 报错
	assert.Equal(t, "ERR source and destination objects are the same",
		keyAuditErr(t, keyAuditExec(t, handler, state, "COPY", "a", "a")))
	assert.Equal(t, "ERR source and destination objects are the same",
		keyAuditErr(t, keyAuditExec(t, handler, state, "COPY", "nokey", "nokey")))
	assert.Equal(t, "ERR source and destination objects are the same",
		keyAuditErr(t, keyAuditExec(t, handler, state, "COPY", "a", "a", "REPLACE")))

	// DB 索引校验
	assert.Equal(t, "ERR DB index is out of range",
		keyAuditErr(t, keyAuditExec(t, handler, state, "COPY", "a", "b", "DB", "-1")))
	assert.Equal(t, "ERR DB index is out of range",
		keyAuditErr(t, keyAuditExec(t, handler, state, "COPY", "a", "b", "DB", "16")))
	assert.Equal(t, "ERR value is not an integer or out of range",
		keyAuditErr(t, keyAuditExec(t, handler, state, "COPY", "a", "b", "DB", "x")))
	assert.Equal(t, "ERR syntax error",
		keyAuditErr(t, keyAuditExec(t, handler, state, "COPY", "a", "b", "FOO")))
	// DB 0 / 15 合法
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "COPY", "a", "b", "DB", "0")))
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "COPY", "a", "b2", "DB", "15")))
	// 源不存在 → 0
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "COPY", "nokey", "b")))
	// 目标存在不 REPLACE → 0；REPLACE → 1
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "COPY", "a", "b")))
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "COPY", "a", "b", "REPLACE")))
}

// TestKeyAudit_Swapdb 守卫 K-07。
func TestKeyAudit_Swapdb(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, "ERR invalid first DB index", keyAuditErr(t, keyAuditExec(t, handler, state, "SWAPDB", "a", "b")))
	assert.Equal(t, "ERR invalid second DB index", keyAuditErr(t, keyAuditExec(t, handler, state, "SWAPDB", "0", "x")))
	assert.Equal(t, "ERR DB index is out of range", keyAuditErr(t, keyAuditExec(t, handler, state, "SWAPDB", "-1", "0")))
	assert.Equal(t, "ERR DB index is out of range", keyAuditErr(t, keyAuditExec(t, handler, state, "SWAPDB", "0", "16")))
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "SWAPDB", "0", "0"))
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "SWAPDB", "0", "15"))
}

// TestKeyAudit_Object 守卫 K-08：子命令 arity/未知子命令/FREQ/HELP。
func TestKeyAudit_Object(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	keyAuditExec(t, handler, state, "SET", "k", "v")
	assert.Equal(t, "ERR wrong number of arguments for 'object|encoding' command",
		keyAuditErr(t, keyAuditExec(t, handler, state, "OBJECT", "ENCODING", "k", "x")))
	assert.Equal(t, "ERR wrong number of arguments for 'object|encoding' command",
		keyAuditErr(t, keyAuditExec(t, handler, state, "OBJECT", "ENCODING")))
	assert.Equal(t, "ERR wrong number of arguments for 'object|refcount' command",
		keyAuditErr(t, keyAuditExec(t, handler, state, "OBJECT", "REFCOUNT", "k", "x")))
	assert.Equal(t, "ERR unknown subcommand 'FOO'. Try OBJECT HELP.",
		keyAuditErr(t, keyAuditExec(t, handler, state, "OBJECT", "FOO", "k")))
	assert.Equal(t, "ERR unknown subcommand 'FOO'. Try OBJECT HELP.",
		keyAuditErr(t, keyAuditExec(t, handler, state, "OBJECT", "FOO")))

	// FREQ：键存在 → LFU 错误；键不存在 → nil
	assert.True(t, strings.HasPrefix(keyAuditErr(t, keyAuditExec(t, handler, state, "OBJECT", "FREQ", "k")),
		"ERR An LFU maxmemory policy is not selected"))
	shapeIsNilBulk(t, keyAuditExec(t, handler, state, "OBJECT", "FREQ", "nokey"))
	// 其他子命令缺失键 → nil
	shapeIsNilBulk(t, keyAuditExec(t, handler, state, "OBJECT", "ENCODING", "nokey"))
	shapeIsNilBulk(t, keyAuditExec(t, handler, state, "OBJECT", "REFCOUNT", "nokey"))
	shapeIsNilBulk(t, keyAuditExec(t, handler, state, "OBJECT", "IDLETIME", "nokey"))

	// HELP：SimpleString 数组且含 ENCODING 行
	help, ok := keyAuditExec(t, handler, state, "OBJECT", "HELP").(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 15, len(help.Elems))
	first, ok := help.Elems[0].(*proto.SimpleString)
	assert.True(t, ok)
	assert.True(t, strings.HasPrefix(string(*first), "OBJECT <subcommand>"))
}

// TestKeyAudit_RestoreArgs 守卫 K-09：参数校验/ABSTTL 过去/CRC 错误。
func TestKeyAudit_RestoreArgs(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	assert.Equal(t, "ERR Invalid TTL value, must be >= 0",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "k", "-1", "payload")))
	assert.Equal(t, "ERR value is not an integer or out of range",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "k", "abc", "payload")))
	assert.Equal(t, "ERR syntax error",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "k", "0", "payload", "FOO")))
	assert.Equal(t, "ERR Invalid IDLETIME value, must be >= 0",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "k", "0", "payload", "IDLETIME", "-1")))
	assert.Equal(t, "ERR value is not an integer or out of range",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "k", "0", "payload", "IDLETIME", "x")))
	assert.Equal(t, "ERR Invalid FREQ value, must be >= 0 and <= 255",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "k", "0", "payload", "FREQ", "300")))
	assert.Equal(t, "ERR DUMP payload version or checksum are wrong",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "k", "0", "not-a-payload")))

	// 正常回环 + REPLACE/BUSYKEY + TTL
	keyAuditExec(t, handler, state, "SET", "src", "hello")
	payload := shapeBulkString(t, keyAuditExec(t, handler, state, "DUMP", "src"), 1)
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "RESTORE", "dst", "0", payload))
	assert.Equal(t, "hello", shapeBulkString(t, keyAuditExec(t, handler, state, "GET", "dst"), 1))
	assert.Equal(t, "BUSYKEY Target key name already exists.",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "dst", "0", payload)))
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "RESTORE", "dst", "0", payload, "REPLACE"))
	beforeRestore := time.Now().UnixMilli()
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "RESTORE", "dst2", "100", payload, "IDLETIME", "5", "FREQ", "3"))
	afterRestore := time.Now().UnixMilli()
	pttl := shapeInteger(t, keyAuditExec(t, handler, state, "PTTL", "dst2"))
	afterPTTL := time.Now().UnixMilli()
	assertRestorePTTLInWindow(t, beforeRestore, afterRestore, afterPTTL, 100, pttl)

	// 篡改 payload → CRC 错误
	corrupt := []byte(payload)
	corrupt[len(corrupt)-1] ^= 0xFF
	assert.Equal(t, "ERR DUMP payload version or checksum are wrong",
		keyAuditErr(t, keyAuditExec(t, handler, state, "RESTORE", "dst3", "0", string(corrupt))))

	// ABSTTL 过去：返回 OK 但键不存在
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "RESTORE", "dst4", "1", payload, "ABSTTL"))
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXISTS", "dst4")))
	// ABSTTL 未来：键存在且有 TTL
	future := time.Now().Add(time.Hour).UnixMilli()
	assert.Equal(t, proto.OK, keyAuditExec(t, handler, state, "RESTORE", "dst5",
		strconv.FormatInt(future, 10), payload, "ABSTTL"))
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "EXISTS", "dst5")))
}

// assertRestorePTTLInWindow 用 RESTORE 与 PTTL 的实际调用时间窗口计算合法结果。
// 例如 RESTORE 100ms 发生在当前秒的最后 100ms 内时，秒级向上取整会产生
// 2000ms，而不是固定 1000ms；读取跨过整秒后还可能合法减少 1000ms。
func assertRestorePTTLInWindow(
	t *testing.T,
	beforeRestore int64,
	afterRestore int64,
	afterPTTL int64,
	ttlMS int64,
	got int64,
) {
	t.Helper()
	minExpireSec := (beforeRestore + ttlMS + 999) / 1000
	maxExpireSec := (afterRestore + ttlMS + 999) / 1000
	minReadSec := beforeRestore / 1000
	maxReadSec := afterPTTL / 1000
	for readSec := minReadSec; readSec <= maxReadSec; readSec++ {
		for expireSec := minExpireSec; expireSec <= maxExpireSec; expireSec++ {
			if got == (expireSec-readSec)*1000 {
				return
			}
		}
	}
	t.Fatalf(
		"PTTL=%d outside RESTORE window: restore=[%d,%d] read<=%d ttl=%dms",
		got,
		beforeRestore,
		afterRestore,
		afterPTTL,
		ttlMS,
	)
}

// TestKeyAudit_SortSemantics 守卫 K-10：类型/数值校验/LIMIT/GET/dontsort/STORE。
func TestKeyAudit_SortSemantics(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	// 类型限制：string/hash → WRONGTYPE
	keyAuditExec(t, handler, state, "SET", "str", "5")
	assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value",
		keyAuditErr(t, keyAuditExec(t, handler, state, "SORT", "str")))
	keyAuditExec(t, handler, state, "HSET", "h", "f", "v")
	assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value",
		keyAuditErr(t, keyAuditExec(t, handler, state, "SORT", "h")))

	// 非数值（无 ALPHA）→ 报错，即使落在 LIMIT 窗口外
	keyAuditExec(t, handler, state, "RPUSH", "l", "3", "1", "bad", "2")
	assert.Equal(t, "ERR One or more scores can't be converted into double",
		keyAuditErr(t, keyAuditExec(t, handler, state, "SORT", "l")))
	assert.Equal(t, "ERR One or more scores can't be converted into double",
		keyAuditErr(t, keyAuditExec(t, handler, state, "SORT", "l", "LIMIT", "0", "1")))

	// LIMIT 在排序之后应用
	keyAuditExec(t, handler, state, "DEL", "l")
	keyAuditExec(t, handler, state, "RPUSH", "l", "3", "1", "2")
	assert.Equal(t, []string{"2"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l", "LIMIT", "1", "1")))
	assert.Equal(t, []string{"2", "3"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l", "LIMIT", "1", "-1")))
	assert.Equal(t, []string{"1", "2"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l", "LIMIT", "-1", "2")))
	assert.Equal(t, 0, len(sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l", "LIMIT", "0", "0"))))

	// 未知选项 / LIMIT 非整数
	assert.Equal(t, "ERR syntax error", keyAuditErr(t, keyAuditExec(t, handler, state, "SORT", "l", "FOO")))
	assert.Equal(t, "ERR value is not an integer or out of range",
		keyAuditErr(t, keyAuditExec(t, handler, state, "SORT", "l", "LIMIT", "x", "1")))

	// zset：按成员值排序（非 score）
	keyAuditExec(t, handler, state, "ZADD", "z", "1", "30", "2", "10", "3", "20")
	assert.Equal(t, []string{"10", "20", "30"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "z")))
	assert.Equal(t, []string{"30", "20", "10"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "z", "DESC")))
	// zset 非数值成员 → 报错；ALPHA → 字典序
	keyAuditExec(t, handler, state, "ZADD", "z2", "3", "c", "1", "a", "2", "b")
	assert.Equal(t, "ERR One or more scores can't be converted into double",
		keyAuditErr(t, keyAuditExec(t, handler, state, "SORT", "z2")))
	assert.Equal(t, []string{"a", "b", "c"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "z2", "ALPHA")))

	// GET "#" / hash 字段 / 缺失 nil / 多 GET 交错
	keyAuditExec(t, handler, state, "DEL", "l")
	keyAuditExec(t, handler, state, "RPUSH", "l", "2", "1")
	keyAuditExec(t, handler, state, "HSET", "obj_1", "name", "alice")
	keyAuditExec(t, handler, state, "HSET", "obj_2", "name", "bob")
	keyAuditExec(t, handler, state, "SET", "w_1", "one")
	keyAuditExec(t, handler, state, "SET", "w_2", "two")
	assert.Equal(t, []string{"alice", "bob"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l", "GET", "obj_*->name")))
	assert.Equal(t, []string{"1", "2"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l", "GET", "#")))
	assert.Equal(t, []string{"1", "one", "2", "two"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l", "GET", "#", "GET", "w_*")))
	arr, ok := keyAuditExec(t, handler, state, "SORT", "l", "GET", "nokey_*").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr.Args))
	for _, a := range arr.Args {
		assert.True(t, a == nil) // nil bulk（非空串）
	}
	// GET 指向 hash 但无 "->" → 返回 nil（Redis lookupKeyByPattern 类型不符回 NULL）
	arr2, ok := keyAuditExec(t, handler, state, "SORT", "l", "GET", "obj_*").(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 2, len(arr2.Args))
	for _, a := range arr2.Args {
		assert.True(t, a == nil)
	}

	// BY 权重数值错误（窗口外同样报错）
	keyAuditExec(t, handler, state, "SET", "w_bad", "xyz")
	keyAuditExec(t, handler, state, "RPUSH", "l2", "bad")
	assert.Equal(t, "ERR One or more scores can't be converted into double",
		keyAuditErr(t, keyAuditExec(t, handler, state, "SORT", "l2", "BY", "w_*")))

	// dontsort：BY 无 "*" → 保持源序；DESC 反转源序
	keyAuditExec(t, handler, state, "DEL", "l3")
	keyAuditExec(t, handler, state, "RPUSH", "l3", "c", "a", "b")
	assert.Equal(t, []string{"c", "a", "b"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l3", "BY", "nosort")))
	assert.Equal(t, []string{"b", "a", "c"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l3", "BY", "nosort", "DESC")))

	// BY 平手 → 元素字典序（10,9,8 → 10,8,9）
	keyAuditExec(t, handler, state, "DEL", "l4")
	keyAuditExec(t, handler, state, "RPUSH", "l4", "10", "9", "8")
	assert.Equal(t, []string{"10", "8", "9"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l4", "BY", "nokey_*")))

	// BY+ALPHA：字符串权重（10 < 2 字典序）
	keyAuditExec(t, handler, state, "DEL", "l5")
	keyAuditExec(t, handler, state, "RPUSH", "l5", "b", "a")
	keyAuditExec(t, handler, state, "SET", "w_a", "10")
	keyAuditExec(t, handler, state, "SET", "w_b", "2")
	assert.Equal(t, []string{"a", "b"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l5", "BY", "w_*", "ALPHA")))
	assert.Equal(t, []string{"b", "a"}, sortStrings(t, keyAuditExec(t, handler, state, "SORT", "l5", "BY", "w_*")))

	// STORE：空结果删除目标；不存在源同样删除
	keyAuditExec(t, handler, state, "SET", "dst", "old")
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "SORT", "l4", "LIMIT", "0", "0", "STORE", "dst")))
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXISTS", "dst")))
	keyAuditExec(t, handler, state, "SET", "dst", "old")
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "SORT", "nokey", "STORE", "dst")))
	assert.Equal(t, int64(0), shapeInteger(t, keyAuditExec(t, handler, state, "EXISTS", "dst")))

	// STORE 正常 + GET 缺失存空串
	keyAuditExec(t, handler, state, "RPUSH", "l6", "1")
	assert.Equal(t, int64(1), shapeInteger(t, keyAuditExec(t, handler, state, "SORT", "l6", "GET", "nokey", "STORE", "dst6")))
	stored := sortStrings(t, keyAuditExec(t, handler, state, "LRANGE", "dst6", "0", "-1"))
	assert.Equal(t, []string{""}, stored)

	// SORT_RO 禁 STORE
	assert.Equal(t, "ERR syntax error", keyAuditErr(t, keyAuditExec(t, handler, state, "SORT_RO", "l4", "STORE", "d")))
}

// TestKeyAudit_SortRESP3Null 守卫 K-11：RESP3 下 SORT GET 缺失为 Null。
func TestKeyAudit_SortRESP3Null(t *testing.T) {
	t.Parallel()
	handler, state := setupRESP3(t)
	defer handler.Db.Close()

	keyAuditExec(t, handler, state, "RPUSH", "l", "1")
	resp := keyAuditExec(t, handler, state, "SORT", "l", "GET", "nokey_*")
	arr, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Elems))
	_, isNull := arr.Elems[0].(*proto.Null)
	assert.True(t, isNull)
}

func sortStrings(t *testing.T, resp proto.RESP) []string {
	t.Helper()
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	out := make([]string, len(arr.Args))
	for i, a := range arr.Args {
		out[i] = string(a)
	}
	return out
}
