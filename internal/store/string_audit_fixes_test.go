package store

// string_audit_fixes_test.go — string 审核报告（docs/audits/string-code-audit-2026-12-20.md）
// 修复项的 store 层回归守卫（ST-01 ~ ST-19）。

import (
	"errors"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// randomIncompressible 生成指定长度的不可压缩伪随机串（固定种子，可复现）。
func randomIncompressible(n int) string {
	rng := rand.New(rand.NewPCG(0x5eed, 0xbeef))
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	var sb strings.Builder
	for range n {
		sb.WriteByte(alphabet[rng.IntN(len(alphabet))])
	}
	return sb.String()
}

// TestStringAudit_MagicPrefixCollision 守卫 ST-01：以压缩魔数开头的
// 不可压缩值（≥64B）不再被误当压缩载荷。
func TestStringAudit_MagicPrefixCollision(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	body := randomIncompressible(160)
	for _, prefix := range []string{"SNAP", "LZ4\x01", "ZSTD", "\x00\x00\x00\x00"} {
		v := prefix + body
		assert.NoError(t, s.Set("k", v))
		got, err := s.Get("k")
		assert.NoError(t, err)
		assert.Equal(t, v, got)
		n, err := s.StrLen("k")
		assert.NoError(t, err)
		assert.Equal(t, len(v), n)
		_, err = s.APPEND("k", "!")
		assert.NoError(t, err)
		got, err = s.Get("k")
		assert.NoError(t, err)
		assert.Equal(t, v+"!", got)
		vals, found, err := s.MGet("k")
		assert.NoError(t, err)
		assert.True(t, found[0])
		assert.Equal(t, v+"!", vals[0])
		// DUMP/RESTORE 回环保持明文与值
		d, err := s.Dump("k")
		assert.NoError(t, err)
		assert.NoError(t, s.Set("k", "x"))
		assert.NoError(t, s.Restore("k", d, 0, true))
		got, err = s.Get("k")
		assert.NoError(t, err)
		assert.Equal(t, v+"!", got)
	}
}

// TestStringAudit_WrongTypeWritesRejected 守卫 ST-02：string 写命令对存活
// 异类型键报 ErrWrongType 且不改类型/不丢数据。
func TestStringAudit_WrongTypeWritesRejected(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	for _, key := range []string{"h", "l", "st", "z"} {
		switch key {
		case "h":
			assert.NoError(t, s.HSet(key, "f", "v"))
		case "l":
			_, err := s.RPush(key, "a")
			assert.NoError(t, err)
		case "st":
			_, err := s.SAdd(key, "m")
			assert.NoError(t, err)
		case "z":
			assert.NoError(t, s.ZAdd(key, []ZSetMember{{Member: "m", Score: 1}}))
		}
		_, err := s.SetRange(key, 0, "x")
		assert.Equal(t, ErrWrongType, err)
		_, err = s.SetBit(key, 0, 1)
		assert.Equal(t, ErrWrongType, err)
		_, err = s.BitField(key, []string{"SET", "u8", "0", "1"})
		assert.Equal(t, ErrWrongType, err)
		_, err = s.BitField(key, []string{"GET", "u8", "0"})
		assert.Equal(t, ErrWrongType, err)
		_, err = s.INCRBYFLOAT(key, "1")
		assert.Equal(t, ErrWrongType, err)
		_, _, err = s.GetSet(key, "x")
		assert.Equal(t, ErrWrongType, err)
		_, err = s.INCRBY(key, 1)
		assert.Equal(t, ErrWrongType, err)
		ok, err := s.SetNX(key, "x")
		assert.NoError(t, err)
		assert.False(t, ok)
		ok, err = s.MSetNX(key, "x")
		assert.NoError(t, err)
		assert.False(t, ok)
		// 类型未被破坏
		typ, err := s.Type(key)
		assert.NoError(t, err)
		assert.True(t, typ != "string" && typ != "none")
	}
	// 容器数据仍可读
	v, err := s.HGet("h", "f")
	assert.NoError(t, err)
	assert.Equal(t, []byte("v"), v)
}

// TestStringAudit_SetOptionsConditions 守卫 ST-03：SET 条件/GET/KEEPTTL/过期语义。
func TestStringAudit_SetOptionsConditions(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.HSet("h", "f", "v"))

	// NX 异类型：不写（旧键仍 hash）
	out, err := s.SetWithOptions(SetOptions{Key: "h", Value: "x", NX: true})
	assert.NoError(t, err)
	assert.False(t, out.Written)
	assert.True(t, out.OldExists)
	typ, err := s.Type("h")
	assert.NoError(t, err)
	assert.Equal(t, "hash", typ)

	// GET 异类型：ErrWrongType 且不覆盖
	_, err = s.SetWithOptions(SetOptions{Key: "h", Value: "x", Get: true})
	assert.Equal(t, ErrWrongType, err)
	typ, err = s.Type("h")
	assert.NoError(t, err)
	assert.Equal(t, "hash", typ)

	// XX 异类型：覆盖
	out, err = s.SetWithOptions(SetOptions{Key: "h", Value: "x", XX: true})
	assert.NoError(t, err)
	assert.True(t, out.Written)
	typ, err = s.Type("h")
	assert.NoError(t, err)
	assert.Equal(t, "string", typ)

	// NX GET 命中已有 string：不写、返回旧值
	assert.NoError(t, s.Set("k", "old"))
	out, err = s.SetWithOptions(SetOptions{Key: "k", Value: "new", NX: true, Get: true})
	assert.NoError(t, err)
	assert.False(t, out.Written)
	assert.True(t, out.OldExists)
	assert.Equal(t, "old", out.OldValue)
	got, err := s.Get("k")
	assert.NoError(t, err)
	assert.Equal(t, "old", got)

	// XX 缺失：不写
	out, err = s.SetWithOptions(SetOptions{Key: "miss", Value: "v", XX: true})
	assert.NoError(t, err)
	assert.False(t, out.Written)
	assert.False(t, out.OldExists)

	// 选项冲突
	nowSec := uint64(time.Now().Unix())
	_, err = ParseSetOptionsArgs(toArgs("EX", "1", "PX", "1000"))
	assert.Error(t, err)
	_, err = ParseSetOptionsArgs(toArgs("EX", "1", "KEEPTTL"))
	assert.Error(t, err)
	_, err = ParseSetOptionsArgs(toArgs("NX", "XX"))
	assert.Error(t, err)
	_, err = ParseSetOptionsArgs(toArgs("EXAT", "0"))
	assert.Error(t, err)
	// 重复同族允许
	opts, err := ParseSetOptionsArgs(toArgs("EX", "1", "EX", "2"))
	assert.NoError(t, err)
	assert.Equal(t, nowSec+2, opts.ExpireAtSec)

	// 过去 EXAT：键立即不存在（不留 TYPE_）
	out, err = s.SetWithOptions(SetOptions{
		Key: "past", Value: "v", HasExpiry: true, ExpireAtSec: 1,
	})
	assert.NoError(t, err)
	assert.True(t, out.Written)
	exists, err := s.Exists("past")
	assert.NoError(t, err)
	assert.False(t, exists)
	// KEEPTTL 保留旧 TTL
	assert.NoError(t, s.Set("kt", "v"))
	_, err = s.Expire("kt", 100)
	assert.NoError(t, err)
	_, err = s.SetWithOptions(SetOptions{Key: "kt", Value: "v2", KeepTTL: true})
	assert.NoError(t, err)
	ttl, err := s.TTL("kt")
	assert.NoError(t, err)
	assert.True(t, ttl > 50)
	// 普通 SET 清 TTL
	_, err = s.SetWithOptions(SetOptions{Key: "kt", Value: "v3"})
	assert.NoError(t, err)
	ttl, err = s.TTL("kt")
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), ttl)
}

func TestStringAudit_CeilDiv1000Boundaries(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   int64
		want int64
	}{
		{name: "zero", in: 0, want: 0},
		{name: "first millisecond", in: 1, want: 1},
		{name: "before second", in: 999, want: 1},
		{name: "exact second", in: 1000, want: 1},
		{name: "after second", in: 1001, want: 2},
		{name: "relative 100ms near next second", in: 1950, want: 2},
		{name: "last millisecond", in: 1999, want: 2},
		{name: "second exact again", in: 2000, want: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ceilDiv1000(tt.in))
		})
	}
}

func toArgs(ss ...string) [][]byte {
	out := make([][]byte, len(ss))
	for i, s := range ss {
		out[i] = []byte(s)
	}
	return out
}

// TestStringAudit_StringOpsPreserveTTL 守卫 ST-04：原地修改保留键级 TTL。
func TestStringAudit_StringOpsPreserveTTL(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	checkTTL := func(name string) {
		t.Helper()
		ttl, err := s.TTL("k")
		assert.NoError(t, err)
		if ttl <= 50 {
			t.Fatalf("%s dropped TTL: %d", name, ttl)
		}
	}
	assert.NoError(t, s.Set("k", "abc"))
	_, err := s.Expire("k", 100)
	assert.NoError(t, err)
	_, err = s.APPEND("k", "d")
	assert.NoError(t, err)
	checkTTL("APPEND")

	_, err = s.SetRange("k", 0, "Z")
	assert.NoError(t, err)
	checkTTL("SETRANGE")

	_, err = s.SetBit("k", 0, 1)
	assert.NoError(t, err)
	checkTTL("SETBIT")

	assert.NoError(t, s.Set("k", "5"))
	_, _ = s.Expire("k", 100)
	_, err = s.INCRBY("k", 1)
	assert.NoError(t, err)
	checkTTL("INCRBY")

	_, err = s.INCRBYFLOAT("k", "1.5")
	assert.NoError(t, err)
	checkTTL("INCRBYFLOAT")

	checkTTL("pre-bitfield")
	_, err = s.BitField("k", []string{"SET", "u8", "0", "65"})
	assert.NoError(t, err)
	checkTTL("BITFIELD")
}

// TestStringAudit_ExpiredContainerLiveness 守卫 ST-05：过期异类型残留不再报 WRONGTYPE。
func TestStringAudit_ExpiredContainerLiveness(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.HSet("h", "f", "v"))
	_, err := s.Expire("h", 1)
	assert.NoError(t, err)
	_, err = s.RPush("l", "x")
	assert.NoError(t, err)
	_, err = s.Expire("l", 1)
	assert.NoError(t, err)
	time.Sleep(1200 * time.Millisecond)

	_, err = s.Get("h")
	assert.Equal(t, ErrKeyNotFound, err)
	n, err := s.StrLen("h")
	assert.NoError(t, err)
	assert.Equal(t, 0, n)
	r, err := s.GetRange("h", 0, 1)
	assert.NoError(t, err)
	assert.Equal(t, "", r)
	// 过期 hash 上 APPEND/INCR 正常重建
	length, err := s.APPEND("h", "x")
	assert.NoError(t, err)
	assert.Equal(t, 1, length)
	v, err := s.Get("h")
	assert.NoError(t, err)
	assert.Equal(t, "x", v)
	val, err := s.INCR("l")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), val)
}

// TestStringAudit_MGetSemantics 守卫 ST-06：MGET 逐键 nil 与空串区分。
func TestStringAudit_MGetSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.Set("e", ""))
	assert.NoError(t, s.Set("s", "v"))
	assert.NoError(t, s.HSet("h", "f", "v"))
	_, err := s.RPush("l", "x")
	assert.NoError(t, err)

	values, found, err := s.MGet("e", "s", "h", "l", "missing")
	assert.NoError(t, err)
	assert.True(t, found[0])
	assert.Equal(t, "", values[0]) // 空串元素真存在
	assert.True(t, found[1])
	assert.Equal(t, "v", values[1])
	assert.False(t, found[2])
	assert.False(t, found[3])
	assert.False(t, found[4])
}

// TestStringAudit_BitFieldSemantics 守卫 ST-07：BITFIELD MSB 位序 / 只读不扩写 /
// 溢出 FAIL nil 元素 / 负偏移与错误文案。
func TestStringAudit_BitFieldSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.Set("k", "foobar"))
	res, err := s.BitField("k", []string{"GET", "u8", "1"})
	assert.NoError(t, err)
	assert.Equal(t, int64(204), res[0].(int64))
	res, err = s.BitField("k", []string{"GET", "u16", "0"})
	assert.NoError(t, err)
	assert.Equal(t, int64(26223), res[0].(int64))
	res, err = s.BitField("k", []string{"GET", "u8", "5"})
	assert.NoError(t, err)
	assert.Equal(t, int64(205), res[0].(int64))

	// 只读 GET 越界不扩写、缺失键不创建
	res, err = s.BitField("k", []string{"GET", "u8", "100"})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), res[0].(int64))
	n, err := s.StrLen("k")
	assert.NoError(t, err)
	assert.Equal(t, 6, n)
	_, err = s.BitField("missing", []string{"GET", "u8", "0"})
	assert.NoError(t, err)
	ex, err := s.Exists("missing")
	assert.NoError(t, err)
	assert.False(t, ex)

	// 空操作列表返回空
	res, err = s.BitField("k", nil)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(res))

	// OVERFLOW FAIL：nil 元素且字段不变
	_, err = s.BitField("k2", []string{"OVERFLOW", "FAIL", "SET", "u8", "0", "250", "INCRBY", "u8", "0", "10"})
	assert.NoError(t, err)
	res, err = s.BitField("k2", []string{"GET", "u8", "0"})
	assert.NoError(t, err)
	assert.Equal(t, int64(250), res[0].(int64))
	res, err = s.BitField("k3", []string{"OVERFLOW", "FAIL", "SET", "u8", "0", "250", "INCRBY", "u8", "0", "10"})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), res[0].(int64))
	assert.Nil(t, res[1])

	// 负数 offset / 非法类型 / 溢出模式 / 非法操作
	_, err = s.BitField("k", []string{"GET", "u8", "-1"})
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "bit offset is not an integer or out of range"))
	_, err = s.BitField("k", []string{"GET", "x8", "0"})
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "Invalid bitfield type"))
	_, err = s.BitField("k", []string{"GET", "u64", "0"})
	assert.Error(t, err)
	_, err = s.BitField("k", []string{"OVERFLOW", "BOGUS", "GET", "u8", "0"})
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "Invalid OVERFLOW type specified"))
	_, err = s.BitField("k", []string{"BADOP", "u8", "0"})
	assert.Error(t, err)
	// i64 合法；SET/GET 往返
	res, err = s.BitField("k4", []string{"SET", "i64", "0", "-42"})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), res[0].(int64))
	res, err = s.BitField("k4", []string{"GET", "i64", "0"})
	assert.NoError(t, err)
	assert.Equal(t, int64(-42), res[0].(int64))
}

// TestStringAudit_BitEdgeSemantics 守卫 ST-08/ST-09：BITPOS/BITCOUNT/BITOP 边界。
func TestStringAudit_BitEdgeSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// BITPOS all ones bit0 无 end → len*8
	assert.NoError(t, s.Set("k", "\xff\xff"))
	pos, err := s.BitPos("k", 0, 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, 16, pos)
	// 显式 end → -1
	pos, err = s.BitPosWithUnit(BitPosWithUnitOptions{Key: "k", Bit: 0, Start: 0, End: -1, HasEnd: true})
	assert.NoError(t, err)
	assert.Equal(t, -1, pos)
	// 存在的空串：两 bit 都 -1
	assert.NoError(t, s.Set("e", ""))
	pos, err = s.BitPos("e", 0, 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, -1, pos)
	// 缺失键：bit0 → 0，bit1 → -1
	pos, err = s.BitPos("missing", 0, 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, 0, pos)
	pos, err = s.BitPos("missing", 1, 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, -1, pos)

	// BITOP 全空源删除 dest
	assert.NoError(t, s.Set("dest", "keep"))
	length, err := s.BitOp("AND", "dest", "m1", "m2")
	assert.NoError(t, err)
	assert.Equal(t, 0, length)
	ex, err := s.Exists("dest")
	assert.NoError(t, err)
	assert.False(t, ex)
	// BITOP 覆盖异类型 dest
	assert.NoError(t, s.HSet("hdest", "f", "v"))
	length, err = s.BitOp("NOT", "hdest", "k")
	assert.NoError(t, err)
	assert.Equal(t, 2, length)
	typ, err := s.Type("hdest")
	assert.NoError(t, err)
	assert.Equal(t, "string", typ)
	// BITOP 异类型源 → ErrWrongType
	assert.NoError(t, s.HSet("hsrc", "f", "v"))
	_, err = s.BitOp("AND", "d2", "k", "hsrc")
	assert.Equal(t, ErrWrongType, err)
}

// TestStringAudit_LCSSemantics 守卫 ST-10/ST-19。
func TestStringAudit_LCSSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 缺失键当空串
	lcs, err := s.GetLCS("n1", "n2")
	assert.NoError(t, err)
	assert.Equal(t, "", lcs)
	n, err := s.GetLCSLength("n1", "n2")
	assert.NoError(t, err)
	assert.Equal(t, 0, n)

	assert.NoError(t, s.Set("a", "ohmytext"))
	assert.NoError(t, s.Set("b", "mynewtext"))
	lcs, err = s.GetLCS("a", "b")
	assert.NoError(t, err)
	assert.Equal(t, "mytext", lcs)

	// Matches：Redis 顺序（最后一段在前）
	matches := ComputeLCSMatches("ohmytext", "mynewtext", 0)
	assert.Equal(t, 2, len(matches))
	assert.Equal(t, 4, matches[0].StartA)
	assert.Equal(t, 7, matches[0].EndA)
	assert.Equal(t, 5, matches[0].StartB)
	assert.Equal(t, 8, matches[0].EndB)
	assert.Equal(t, 2, matches[1].StartA)
	assert.Equal(t, 0, matches[1].StartB)
	// minMatchLen 过滤
	filtered := ComputeLCSMatches("ohmytext", "mynewtext", 4)
	assert.Equal(t, 1, len(filtered))
	assert.Equal(t, 4, filtered[0].StartA)

	// 异类型 → ErrLCSWrongType
	assert.NoError(t, s.HSet("h", "f", "v"))
	_, err = s.GetLCS("h", "a")
	assert.Equal(t, ErrLCSWrongType, err)
	_, _, err = s.GetLCSWithValues("a", "h")
	assert.Equal(t, ErrLCSWrongType, err)

	// 超限输入 → 显式错误（不再静默空结果）
	big := strings.Repeat("x", MaxLCSInputSize+1)
	assert.NoError(t, s.Set("big", big))
	_, err = s.GetLCS("big", "a")
	assert.Equal(t, ErrLCSInputTooLarge, err)
	_, err = s.GetLCSLength("big", "a")
	assert.Equal(t, ErrLCSInputTooLarge, err)
}

// TestStringAudit_IncrStrictAndOverflow 守卫 ST-11/ST-17。
func TestStringAudit_IncrStrictAndOverflow(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	for _, bad := range []string{"007", "-0", "+1", " 1", "1 ", "abc"} {
		assert.NoError(t, s.Set("k", bad))
		_, err := s.INCR("k")
		assert.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), "value is not an integer or out of range"))
	}

	assert.NoError(t, s.Set("k", "9223372036854775807"))
	_, err := s.INCR("k")
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "increment or decrement would overflow"))
	assert.NoError(t, s.Set("k", "-9223372036854775808"))
	_, err = s.DECR("k")
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "increment or decrement would overflow"))
	_, err = s.DECRBY("k", math.MinInt64)
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "decrement would overflow"))

	// INCRBYFLOAT 精度（long double 等价）
	assert.NoError(t, s.Set("f", "12345678901234"))
	v, err := s.INCRBYFLOAT("f", "1")
	assert.NoError(t, err)
	assert.Equal(t, "12345678901235", v)
	assert.NoError(t, s.Set("f2", "0.1"))
	v, err = s.INCRBYFLOAT("f2", "0.2")
	assert.NoError(t, err)
	assert.Equal(t, "0.3", v)
	_, err = s.INCRBYFLOAT("f2", "nan")
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "value is not a valid float"))
	_, err = s.INCRBYFLOAT("f2", "inf")
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "increment would produce NaN or Infinity"))
}

// TestStringAudit_SetRangeEdges 守卫 ST-12。
func TestStringAudit_SetRangeEdges(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 空 value 不创建/不补零
	n, err := s.SetRange("newk", 10, "")
	assert.NoError(t, err)
	assert.Equal(t, 0, n)
	ex, err := s.Exists("newk")
	assert.NoError(t, err)
	assert.False(t, ex)

	assert.NoError(t, s.Set("k", "abc"))
	n, err = s.SetRange("k", 10, "")
	assert.NoError(t, err)
	assert.Equal(t, 3, n)
	got, err := s.Get("k")
	assert.NoError(t, err)
	assert.Equal(t, "abc", got)

	// 负偏移
	_, err = s.SetRange("k", -1, "x")
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "offset is out of range"))
	// 超限
	_, err = s.SetRange("k", 512*1024*1024, "x")
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "string exceeds maximum allowed size"))
}

// TestStringAudit_GetDelGetExAndRestore 守卫 ST-13。
func TestStringAudit_GetDelGetExAndRestore(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.Set("k", "v"))
	val, found, err := s.GetDel("k")
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "v", val)
	ex, err := s.Exists("k")
	assert.NoError(t, err)
	assert.False(t, ex)
	_, found, err = s.GetDel("k")
	assert.NoError(t, err)
	assert.False(t, found)

	// GetEx：设置过期 / PERSIST / 过去时间删除但返回值
	assert.NoError(t, s.Set("g", "v"))
	val, found, err = s.GetEx("g", false, true, uint64(time.Now().Unix()+100))
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "v", val)
	ttl, err := s.TTL("g")
	assert.NoError(t, err)
	assert.True(t, ttl > 50)
	val, found, err = s.GetEx("g", true, false, 0)
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "v", val)
	ttl, err = s.TTL("g")
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), ttl)
	val, found, err = s.GetEx("g", false, true, 1)
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "v", val)
	ex, err = s.Exists("g")
	assert.NoError(t, err)
	assert.False(t, ex)

	// DUMP 后可 RESTORE ttl=0 无过期（忽略 DUMP 内嵌 TTL）
	assert.NoError(t, s.Set("d", "hello"))
	_, err = s.Expire("d", 100)
	assert.NoError(t, err)
	data, err := s.Dump("d")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("d2", data, 0, false))
	ttl, err = s.TTL("d2")
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), ttl)
	got, err := s.Get("d2")
	assert.NoError(t, err)
	assert.Equal(t, "hello", got)
}

// TestStringAudit_StorageHygiene 守卫 ST-16/ST-18：MSET 压缩/清扫、
// DUMP 明文、错误注入、清理。
func TestStringAudit_StorageHygiene(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// MSET 覆盖 hash 清扫旧数据
	assert.NoError(t, s.HSet("h", "f", "v"))
	assert.NoError(t, s.MSet("h", strings.Repeat("A", 200)))
	typ, err := s.Type("h")
	assert.NoError(t, err)
	assert.Equal(t, "string", typ)
	got, err := s.Get("h")
	assert.NoError(t, err)
	assert.Equal(t, strings.Repeat("A", 200), got)
	_, err = s.HGetAll("h")
	assert.Equal(t, ErrWrongType, err)

	// MSET 不可压缩（压缩魔数开头）值仍可读
	magicVal := "SNAP" + randomIncompressible(100)
	assert.NoError(t, s.MSet("m", magicVal))
	got, err = s.Get("m")
	assert.NoError(t, err)
	assert.Equal(t, magicVal, got)

	// Dump 载荷为明文（不压缩）
	d, err := s.Dump("h")
	assert.NoError(t, err)
	assert.True(t, strings.Contains(string(d), strings.Repeat("A", 200)))

	// SetNX 覆盖过期 hash 时清扫残留
	assert.NoError(t, s.HSet("eh", "f", "v"))
	_, err = s.Expire("eh", 1)
	assert.NoError(t, err)
	time.Sleep(1200 * time.Millisecond)
	ok, err := s.SetNX("eh", "x")
	assert.NoError(t, err)
	assert.True(t, ok)
	typ, err = s.Type("eh")
	assert.NoError(t, err)
	assert.Equal(t, "string", typ)
	// 旧 hash 字段已被清（无 WRONGTYPE 以外的残留）
	_, err = s.HGet("eh", "f")
	assert.Equal(t, ErrWrongType, err)

	// 错误注入：SetWithOptions 走 "Set" 注入点
	ei := NewErrorInjector()
	ei.Set("Set", errors.New("injected set error"))
	s.SetErrorInjector(ei)
	_, err = s.SetWithOptions(SetOptions{Key: "inj", Value: "v"})
	s.SetErrorInjector(nil)
	assert.Error(t, err)
	ex, err := s.Exists("inj")
	assert.NoError(t, err)
	assert.False(t, ex)
}

// TestStringAudit_SetPropagationValid 守卫 SET 传播帧在条件未命中与过去过期
// 时间下仍是可被从侧解析重放的合法帧（无 PXAT 0 非法值）。
func TestStringAudit_SetPropagationValid(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 过去的 PXAT → 传播 DEL（可重放、键删除）
	_, err := s.SetWithOptions(SetOptions{
		Key: "past", Value: "v", HasExpiry: true, ExpireAtSec: 0,
	})
	assert.NoError(t, err)
	entries, err := s.ReplLogEntries()
	assert.NoError(t, err)
	assert.True(t, len(entries) > 0)
	wantDel := string(encodePropagateCommand([]byte("DEL"), []byte("past")))
	assert.Equal(t, wantDel, string(entries[len(entries)-1].Value))

	// NX 条件未命中 → NOOP 墓碑
	assert.NoError(t, s.Set("nxk", "old"))
	_, err = s.SetWithOptions(SetOptions{Key: "nxk", Value: "new", NX: true})
	assert.NoError(t, err)
	entries, err = s.ReplLogEntries()
	assert.NoError(t, err)
	assert.Equal(t, string(noopLogValue()), string(entries[len(entries)-1].Value))
	got, err := s.Get("nxk")
	assert.NoError(t, err)
	assert.Equal(t, "old", got)
}

// TestStringAudit_GetExPropagation 守卫 GETEX 的 TTL 变更进入传播日志
// （PEXPIREAT/PERSIST/DEL/NOOP，无改动作不写数据帧）。
func TestStringAudit_GetExPropagation(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("k", "v"))
	lastFrame := func() string {
		entries, err := s.ReplLogEntries()
		assert.NoError(t, err)
		return string(entries[len(entries)-1].Value)
	}
	expSec := uint64(time.Now().Unix() + 100)
	_, found, err := s.GetEx("k", false, true, expSec)
	assert.NoError(t, err)
	assert.True(t, found)
	wantExp := string(encodePropagateCommand(
		[]byte("PEXPIREAT"), []byte("k"), []byte(strconv.FormatUint(expSec*1000, 10))))
	assert.Equal(t, wantExp, lastFrame())
	_, found, err = s.GetEx("k", true, false, 0)
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, string(encodePropagateCommand([]byte("PERSIST"), []byte("k"))), lastFrame())
	// 纯 GET 不产生写命令帧
	_, found, err = s.GetEx("k", false, false, 0)
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, string(noopLogValue()), lastFrame())
	// 过去过期 → DEL 帧且键删除
	_, found, err = s.GetEx("k", false, true, 1)
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, string(encodePropagateCommand([]byte("DEL"), []byte("k"))), lastFrame())
	// 缺失键 → NOOP
	_, found, err = s.GetEx("missing", false, true, expSec)
	assert.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, string(noopLogValue()), lastFrame())
}
