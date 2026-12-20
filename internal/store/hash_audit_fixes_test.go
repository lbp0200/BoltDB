package store

// hash_audit_fixes_test.go — hash 审核报告（docs/audits/hash-code-audit-2026-12-20.md）
// 全部修复项的回归守卫。每条测试对应一项或一组审核发现，防止回归。

import (
	"strings"
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// TestHashAudit_KeyFormatIsolation 守卫 HA-05/HA-25：长度定界键空间
// （HASH|<len>|<key>|f|<field>）下字段名可含冒号、嵌套键互不污染、
// "__count__" 是合法字段名。
func TestHashAudit_KeyFormatIsolation(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 冒号字段名：HGETALL/HKEYS/HSCAN 原样返回（不截断、不覆盖）
	assert.NoError(t, s.HSet("h", "a:b", "1"))
	assert.NoError(t, s.HSet("h", "x:a", "2"))
	assert.NoError(t, s.HSet("h", "a", "3"))
	hlen, err := s.HLen("h")
	assert.NoError(t, err)
	assert.Equal(t, uint64(3), hlen)

	all, err := s.HGetAll("h")
	assert.NoError(t, err)
	assert.Equal(t, 3, len(all))
	assert.Equal(t, []byte("1"), all["a:b"])
	assert.Equal(t, []byte("2"), all["x:a"])
	assert.Equal(t, []byte("3"), all["a"])

	keys, err := s.HKeys("h")
	assert.NoError(t, err)
	assert.Equal(t, 3, len(keys))

	val, err := s.HGet("h", "a:b")
	assert.NoError(t, err)
	assert.Equal(t, []byte("1"), val)

	scan, err := s.HScan("h", 0, "*", 100)
	assert.NoError(t, err)
	assert.Equal(t, 3, len(scan.Fields))

	// 嵌套键完全隔离：user 与 user:1 互不可见（跨键泄漏/覆盖）
	assert.NoError(t, s.HSet("user", "f1", "v1"))
	assert.NoError(t, s.HSet("user:1", "f2", "v2"))
	u, err := s.HGetAll("user")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(u))
	assert.Equal(t, []byte("v1"), u["f1"])
	u1, err := s.HGetAll("user:1")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(u1))

	// DEL user 不得摧毁 user:1（前缀误删）
	del, err := s.Del("user")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), del)
	v2, err := s.HGet("user:1", "f2")
	assert.NoError(t, err)
	assert.Equal(t, []byte("v2"), v2)

	// "__count__" 是合法字段名（HA-25：字段键与计数键物理冲突已消除）
	assert.NoError(t, s.HSet("hc", "__count__", "5"))
	assert.NoError(t, s.HSet("hc", "f", "v"))
	hc, err := s.HGetAll("hc")
	assert.NoError(t, err)
	assert.Equal(t, 2, len(hc))
	assert.Equal(t, []byte("5"), hc["__count__"])
	l, err := s.HLen("hc")
	assert.NoError(t, err)
	assert.Equal(t, uint64(2), l)

	// RENAME 到嵌套名不再自毁（copy 后 delete 前缀长度定界不重叠）
	assert.NoError(t, s.HSet("src", "a", "1"))
	assert.NoError(t, s.HSet("src:sub", "b", "2"))
	err = s.Rename("src", "src:sub")
	assert.NoError(t, err)
	moved, err := s.HGetAll("src:sub")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(moved))
	assert.Equal(t, []byte("1"), moved["a"])
}

// TestHashAudit_ExpiredNoResurrection 守卫 HA-01/HA-11：过期 hash 的
// 任何写操作（HSET/HSETNX/HINCRBY/HINCRBYFLOAT）都不得复活幽灵字段。
func TestHashAudit_ExpiredNoResurrection(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "a", "1"))
	assert.NoError(t, s.HSet("h", "b", "2"))
	_, err := s.Expire("h", 1)
	assert.NoError(t, err)
	waitUntilExpired(t, s, "h")

	// HSET 重写：只有新字段
	assert.NoError(t, s.HSet("h", "c", "3"))
	all, err := s.HGetAll("h")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(all))
	assert.Equal(t, []byte("3"), all["c"])
	l, err := s.HLen("h")
	assert.NoError(t, err)
	assert.Equal(t, uint64(1), l)

	// HSETNX 复活路径
	assert.NoError(t, s.HSet("h2", "a", "1"))
	_, err = s.Expire("h2", 1)
	assert.NoError(t, err)
	waitUntilExpired(t, s, "h2")
	set, err := s.HSetNX("h2", "c", "3")
	assert.NoError(t, err)
	assert.True(t, set)
	all2, err := s.HGetAll("h2")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(all2))

	// HINCRBY 以 0 为基数（不以幽灵值为基数）
	assert.NoError(t, s.HSet("h3", "a", "10"))
	_, err = s.Expire("h3", 1)
	assert.NoError(t, err)
	waitUntilExpired(t, s, "h3")
	n, err := s.HIncrBy("h3", "a", 1)
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)

	// HDEL 过期键返回 0
	assert.NoError(t, s.HSet("h4", "a", "1"))
	_, err = s.Expire("h4", 1)
	assert.NoError(t, err)
	waitUntilExpired(t, s, "h4")
	d, err := s.HDel("h4", "a")
	assert.NoError(t, err)
	assert.Equal(t, 0, d)
}

// TestHashAudit_HDelLastFieldRemovesKey 守卫 HA-08：删除最后一个字段后
// 键消失（EXISTS=0、TYPE=none），后续 LPUSH 等可用该键名。
func TestHashAudit_HDelLastFieldRemovesKey(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "f", "v"))
	d, err := s.HDel("h", "f")
	assert.NoError(t, err)
	assert.Equal(t, 1, d)

	exists, err := s.Exists("h")
	assert.NoError(t, err)
	assert.False(t, exists)
	typ, err := s.Type("h")
	assert.NoError(t, err)
	assert.Equal(t, "none", typ)

	// 键名可被其他类型复用（不残留 WRONGTYPE）
	n, err := s.LPush("h", "x")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
}

// TestHashAudit_WritePathWrongType 守卫 HA-02/HA-22：HSetNX/HMSet 对
// 其他存活类型返回 WRONGTYPE，不改写键类型。
func TestHashAudit_WritePathWrongType(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.Set("str", "v"))

	_, err := s.HSetNX("str", "f", "x")
	assert.Equal(t, ErrWrongType, err)
	typ, _ := s.Type("str")
	assert.Equal(t, "string", typ)
	v, err := s.Get("str")
	assert.NoError(t, err)
	assert.Equal(t, "v", v)

	err = s.HMSet("str", map[string]any{"f": "x"})
	assert.Equal(t, ErrWrongType, err)
	typ, _ = s.Type("str")
	assert.Equal(t, "string", typ)
}

// TestHashAudit_HIncrByOverflow 守卫 HA-14：HINCRBY 溢出报错而非回绕。
func TestHashAudit_HIncrByOverflow(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "f", "9223372036854775807"))
	_, err := s.HIncrBy("h", "f", 1)
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "overflow"))
	// 值未被破坏
	v, _ := s.HGet("h", "f")
	assert.Equal(t, []byte("9223372036854775807"), v)
}

// TestHashAudit_HIncrByFloatLongDouble 守卫 HA-10 与 long double 算术：
// 0.1+0.2 → "0.3"（float64 会得到 0.30000000000000004）；大数和可表示。
func TestHashAudit_HIncrByFloatLongDouble(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.HIncrByFloat("h", "f", "0.1")
	assert.NoError(t, err)
	r, err := s.HIncrByFloat("h", "f", "0.2")
	assert.NoError(t, err)
	assert.Equal(t, "0.3", r)
	// 存储 = 响应
	v, _ := s.HGet("h", "f")
	assert.Equal(t, []byte("0.3"), v)

	// 大数（超出 float64 但 long double 可表）——不报错
	_, err = s.HIncrByFloat("big", "f", "1e308")
	assert.NoError(t, err)
	r, err = s.HIncrByFloat("big", "f", "1e308")
	assert.NoError(t, err)
	assert.True(t, len(r) > 300) // 定点长串（与 Redis %.17Lf 输出一致）
	// 与 Redis 8.2.1 实测前缀逐位一致（F11 探针：x87 long double 算术）
	assert.True(t, strings.HasPrefix(r, "199999999999999999993371759311"))
}

// TestHashAudit_HSetMultiAtomicAndAdded 守卫 HA-07/HA-23：
// HSetMulti 单事务原子，返回新增字段数；同命令重复字段只计一次。
func TestHashAudit_HSetMultiAtomicAndAdded(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	added, err := s.HSetMulti("h", []HashPair{
		{Field: "a", Value: "1"},
		{Field: "b", Value: "2"},
		{Field: "c", Value: "3"},
	})
	assert.NoError(t, err)
	assert.Equal(t, 3, added)

	// 覆盖 + 新增混合
	added, err = s.HSetMulti("h", []HashPair{
		{Field: "a", Value: "9"}, // 覆盖
		{Field: "d", Value: "4"}, // 新增
	})
	assert.NoError(t, err)
	assert.Equal(t, 1, added)
	l, _ := s.HLen("h")
	assert.Equal(t, uint64(4), l)
	v, _ := s.HGet("h", "a")
	assert.Equal(t, []byte("9"), v)

	// 同一命令内重复字段：后值覆盖、只计一次新增
	added, err = s.HSetMulti("dup", []HashPair{
		{Field: "f", Value: "1"},
		{Field: "f", Value: "2"},
	})
	assert.NoError(t, err)
	assert.Equal(t, 1, added)
	v, _ = s.HGet("dup", "f")
	assert.Equal(t, []byte("2"), v)
	l, _ = s.HLen("dup")
	assert.Equal(t, uint64(1), l)
}

// TestHashAudit_HScanBookmarkNoSkip 守卫 HA-09：bookmark 指向的字段被删除后，
// 后继字段不被跳过（完整迭代收集全部剩余字段）。
func TestHashAudit_HScanBookmarkNoSkip(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	for i := range 8 {
		assert.NoError(t, s.HSet("hk", "g"+string(rune('0'+i)), "v"))
	}

	// 第一页取 1 个字段，删除它，继续扫描必须覆盖全部剩余字段
	res, err := s.HScan("hk", 0, "*", 1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(res.Fields))
	var firstField string
	for f := range res.Fields {
		firstField = f
	}
	_, err = s.HDel("hk", firstField)
	assert.NoError(t, err)

	seen := map[string]bool{}
	cursor := res.Cursor
	for cursor != 0 {
		res, err = s.HScan("hk", cursor, "*", 2)
		assert.NoError(t, err)
		for f := range res.Fields {
			seen[f] = true
		}
		cursor = res.Cursor
	}
	// 剩余 7 个字段全部出现（被删的后继键不跳过）
	assert.Equal(t, 7, len(seen))
	assert.False(t, seen[firstField])
}

// TestHashAudit_DecompressedReads 守卫 HA-06：≥64B 值（触发 snappy 压缩）在
// HSTRLEN / HRANDFIELD WITHVALUES / HSCAN / HGETALL 全部返回解压后数据。
func TestHashAudit_DecompressedReads(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	longVal := strings.Repeat("L", 200)
	assert.NoError(t, s.HSet("h", "f", longVal))
	assert.NoError(t, s.HSet("h", "g", strings.Repeat("M", 150)))

	// HSTRLEN：解压后长度
	n, err := s.HStrLen("h", "f")
	assert.NoError(t, err)
	assert.Equal(t, 200, n)

	// HGETALL
	all, err := s.HGetAll("h")
	assert.NoError(t, err)
	assert.Equal(t, 200, len(all["f"]))
	assert.Equal(t, 150, len(all["g"]))

	// HSCAN 值
	res, err := s.HScan("h", 0, "*", 10)
	assert.NoError(t, err)
	assert.Equal(t, 200, len(res.Fields["f"]))
	assert.Equal(t, 150, len(res.Fields["g"]))

	// HRANDFIELD WITHVALUES（正/负 count 路径）
	fields, values, err := s.HRandField("h", 2, true)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(fields))
	total := len(values[0]) + len(values[1])
	assert.Equal(t, 350, total)

	fields, values, err = s.HRandField("h", -3, true)
	assert.NoError(t, err)
	assert.Equal(t, 3, len(fields))
	for _, v := range values {
		assert.True(t, len(v) == 200 || len(v) == 150)
	}
}

// TestHashAudit_FieldTTLFamily 守卫 HA-15：字段级 TTL 家族核心语义
// （差分基线见 docs/audits/hash-code-audit-2026-12-20.md 的 Redis 8.2.1 实测）。
func TestHashAudit_FieldTTLFamily(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "a", "1"))
	assert.NoError(t, s.HSet("h", "b", "2"))

	// HEXPIRE：每字段回复 1
	replies, err := s.HExpire("h", 100, HashExpireCondNone, []string{"a", "b", "zzz"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{1, 1, -2}, replies)

	// HTTL 家族
	exp, err := s.HFieldExpiresAt("h", []string{"a", "zzz"})
	assert.NoError(t, err)
	assert.True(t, exp[0] > 0)
	assert.Equal(t, int64(-2), exp[1])

	// 条件：XX 对无 TTL 字段 → 0
	assert.NoError(t, s.HSet("nx", "f", "v"))
	replies, err = s.HExpire("nx", 50, HashExpireCondXX, []string{"f"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{0}, replies)
	// NX 对无 TTL → 1
	replies, err = s.HExpire("nx", 50, HashExpireCondNX, []string{"f"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{1}, replies)
	// GT 对无 TTL（视为无限）→ 0；LT → 1
	assert.NoError(t, s.HSet("gt", "f", "v"))
	replies, err = s.HExpire("gt", 50, HashExpireCondGT, []string{"f"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{0}, replies)
	assert.NoError(t, s.HSet("lt", "f", "v"))
	replies, err = s.HExpire("lt", 50, HashExpireCondLT, []string{"f"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{1}, replies)

	// HEXPIRE 0 → 删除字段（回复 2）
	replies, err = s.HExpire("h", 0, HashExpireCondNone, []string{"a"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{2}, replies)
	exists, _ := s.HExists("h", "a")
	assert.False(t, exists)
	l, _ := s.HLen("h")
	assert.Equal(t, uint64(1), l)

	// HPERSIST：1 / -1 / -2
	assert.NoError(t, s.HSet("p", "f1", "v"))
	replies, err = s.HExpire("p", 100, HashExpireCondNone, []string{"f1"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{1}, replies)
	replies, err = s.HPersist("p", []string{"f1", "zzz"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{1, -2}, replies)
	assert.NoError(t, s.HSet("p", "f2", "v"))
	replies, err = s.HPersist("p", []string{"f2"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{-1}, replies)

	// HGETDEL：值 + 删除 + 归零删键
	assert.NoError(t, s.HSet("gd", "f1", "v1"))
	assert.NoError(t, s.HSet("gd", "f2", "v2"))
	vals, err := s.HGetDel("gd", []string{"f1", "zzz", "f2"})
	assert.NoError(t, err)
	assert.Equal(t, []byte("v1"), vals[0])
	assert.Nil(t, vals[1])
	assert.Equal(t, []byte("v2"), vals[2])
	exists, _ = s.Exists("gd")
	assert.False(t, exists)

	// HSETEX：设值 + TTL；KEEPTTL 保留；覆盖清除
	_, err = s.HSetEx("sx", HSetExOptions{ExpirySet: true, WhenUnixSec: 4102444800}, []HashPair{{Field: "f", Value: "v"}})
	assert.NoError(t, err)
	v, _ := s.HGet("sx", "f")
	assert.Equal(t, []byte("v"), v)
	_, err = s.HSetEx("sx", HSetExOptions{KeepTTL: true}, []HashPair{{Field: "f", Value: "v2"}})
	assert.NoError(t, err)
	exp, _ = s.HFieldExpiresAt("sx", []string{"f"})
	assert.Equal(t, int64(4102444800), exp[0])
	_, err = s.HSetEx("sx", HSetExOptions{}, []HashPair{{Field: "f", Value: "v3"}})
	assert.NoError(t, err)
	exp, _ = s.HFieldExpiresAt("sx", []string{"f"})
	assert.Equal(t, int64(-1), exp[0])

	// HGETEX：EX 设 TTL / PERSIST 清除
	_, err = s.HGetEx("gx", HGetExOptions{ExpirySet: true, WhenUnixSec: 4102444800}, []string{"f"})
	assert.NoError(t, err)
	vals, err = s.HGetEx("gx", HGetExOptions{}, []string{"f"})
	assert.NoError(t, err)
	assert.Nil(t, vals[0]) // 不存在的字段（上面 ExpirySet 只对存在字段生效）
	assert.NoError(t, s.HSet("gx", "f", "v"))
	_, err = s.HGetEx("gx", HGetExOptions{ExpirySet: true, WhenUnixSec: 4102444800}, []string{"f"})
	assert.NoError(t, err)
	vals, err = s.HGetEx("gx", HGetExOptions{}, []string{"f"})
	assert.NoError(t, err)
	assert.Equal(t, []byte("v"), vals[0])
	_, err = s.HGetEx("gx", HGetExOptions{Persist: true}, []string{"f"})
	assert.NoError(t, err)
	exp, _ = s.HFieldExpiresAt("gx", []string{"f"})
	assert.Equal(t, int64(-1), exp[0])
}

// TestHashAudit_FieldTTLVisibility 守卫 HA-15：字段过期后 HLEN/HGETALL/
// HGET 不可见；全部字段过期后键消失（惰性清除）。
func TestHashAudit_FieldTTLVisibility(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "a", "1"))
	assert.NoError(t, s.HSet("h", "b", "2"))
	replies, err := s.HExpire("h", 1, HashExpireCondNone, []string{"a"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{1}, replies)

	// 等待字段 a 过期
	deadline := waitForCondition(2, func() bool {
		exists, _ := s.HExists("h", "a")
		return !exists
	})
	assert.True(t, deadline)

	// b 仍可见，HLEN 只算存活字段
	l, err := s.HLen("h")
	assert.NoError(t, err)
	assert.Equal(t, uint64(1), l)
	all, err := s.HGetAll("h")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(all))
	assert.Equal(t, []byte("2"), all["b"])

	// 全部字段过期 → 键消失（EXISTS/TYPE）
	replies, err = s.HExpire("h", 1, HashExpireCondNone, []string{"b"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{1}, replies)
	deadline = waitForCondition(2, func() bool {
		exists, _ := s.Exists("h")
		return !exists
	})
	assert.True(t, deadline)
	typ, _ := s.Type("h")
	assert.Equal(t, "none", typ)
}

// TestHashAudit_IncrKeepsFieldTTL 守卫：HINCRBY/HINCRBYFLOAT 保留字段 TTL
// （Redis 实测 F3），HSET 覆盖清除（F2/G19）。
func TestHashAudit_IncrKeepsFieldTTL(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "f", "1"))
	_, err := s.HExpire("h", 100, HashExpireCondNone, []string{"f"})
	assert.NoError(t, err)

	_, err = s.HIncrBy("h", "f", 5)
	assert.NoError(t, err)
	exp, err := s.HFieldExpiresAt("h", []string{"f"})
	assert.NoError(t, err)
	assert.True(t, exp[0] > 0)

	_, err = s.HIncrByFloat("h", "g", "1")
	assert.NoError(t, err)
	_, err = s.HExpire("h", 100, HashExpireCondNone, []string{"g"})
	assert.NoError(t, err)
	_, err = s.HIncrByFloat("h", "g", "1")
	assert.NoError(t, err)
	exp, err = s.HFieldExpiresAt("h", []string{"g"})
	assert.NoError(t, err)
	assert.True(t, exp[0] > 0)

	// HSET 覆盖清除 TTL
	assert.NoError(t, s.HSet("h", "f", "9"))
	exp, err = s.HFieldExpiresAt("h", []string{"f"})
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), exp[0])
}

// TestHashAudit_TTLKeepsFieldValue 守卫：HEXPIRE 重设 TTL 不破坏字段值
// （原字节搬运，含压缩值）。
func TestHashAudit_TTLKeepsFieldValue(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	longVal := strings.Repeat("L", 200)
	assert.NoError(t, s.HSet("h", "f", longVal))
	_, err := s.HExpire("h", 100, HashExpireCondNone, []string{"f"})
	assert.NoError(t, err)
	v, err := s.HGet("h", "f")
	assert.NoError(t, err)
	assert.Equal(t, 200, len(v))
	assert.Equal(t, longVal, string(v))
}

// TestHashAudit_DumpRestoreRoundtrip 守卫 readRDBLength 修复：
// 64..16383 字节长度的值在 DUMP→RESTORE 回环不截断（含 hash/string）。
func TestHashAudit_DumpRestoreRoundtrip(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// hash：一个 200B（14bit 编码长度）值 + 短值
	longVal := strings.Repeat("L", 200)
	assert.NoError(t, s.HSet("h", "f", longVal))
	assert.NoError(t, s.HSet("h", "g", "short"))
	d, err := s.Dump("h")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("h2", d, 0, false))
	v, err := s.HGet("h2", "f")
	assert.NoError(t, err)
	assert.Equal(t, longVal, string(v))
	v, err = s.HGet("h2", "g")
	assert.NoError(t, err)
	assert.Equal(t, "short", string(v))

	// string：200B
	assert.NoError(t, s.Set("str", longVal))
	ds, err := s.Dump("str")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("str2", ds, 0, false))
	v2, err := s.Get("str2")
	assert.NoError(t, err)
	assert.Equal(t, longVal, v2)
}

// TestHashAudit_DumpExpiredHash 守卫 HA-04：DUMP 对已过期 hash 返回
// "no such key"。
func TestHashAudit_DumpExpiredHash(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "f", "v"))
	_, err := s.Expire("h", 1)
	assert.NoError(t, err)
	waitUntilExpired(t, s, "h")
	_, err = s.Dump("h")
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "no such key"))
}

// TestHashAudit_DelExpiredHashPurgesGhosts 守卫 HA-12：DEL 过期 hash
// 物理清扫字段，重写后无幽灵。
func TestHashAudit_DelExpiredHashPurgesGhosts(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "a", "1"))
	_, err := s.Expire("h", 1)
	assert.NoError(t, err)
	waitUntilExpired(t, s, "h")
	_, err = s.Del("h")
	assert.NoError(t, err)

	assert.NoError(t, s.HSet("h", "", "v"))
	all, err := s.HGetAll("h")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(all))
	assert.Equal(t, []byte("v"), all[""])
}

// waitForCondition 轮询等待条件（deadline 秒）。
func waitForCondition(deadlineSec int, cond func() bool) bool {
	for i := 0; i < deadlineSec*100; i++ {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}
