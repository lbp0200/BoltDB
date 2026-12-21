package store

// hll_audit_fixes_test.go — HLL 审核报告
// （docs/audits/hll-code-audit-2026-12-21.md）store 层修复项守卫。

import (
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// TestHLLAudit_Store_AddReturnSemantics 守卫 PFADD 返回值与空元素语义。
func TestHLLAudit_Store_AddReturnSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 空元素：新键 → 创建空 HLL 回 1；已存在 → 回 0
	n, err := s.PFAdd("h")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
	n, err = s.PFAdd("h")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)

	// 元素：首次添加回 1；重复回 0；混合回 1
	n, err = s.PFAdd("k", "a")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
	n, err = s.PFAdd("k", "a")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
	n, err = s.PFAdd("k", "a", "b")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
	n, err = s.PFAdd("k", "a", "b")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
}

// TestHLLAudit_Store_EstimateExact 守卫 PFCOUNT 与 Redis 逐值一致（MLE 估计）。
func TestHLLAudit_Store_EstimateExact(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	cases := []struct {
		prefix string
		n      int
		want   int64
	}{
		{"e", 1, 1}, {"e", 2, 2}, {"e", 3, 3}, {"e", 10, 10},
		{"e", 100, 100}, {"e", 1000, 1008},
		{"u", 1000, 994}, {"u", 5000, 4971}, {"u", 10000, 9977}, {"u", 50000, 49982},
	}
	for _, tc := range cases {
		key := tc.prefix + "k"
		elems := make([]string, tc.n)
		for i := 0; i < tc.n; i++ {
			elems[i] = tc.prefix + itoa(i)
		}
		_, err := s.PFAdd(key, elems...)
		assert.NoError(t, err)
		got, err := s.PFCount(key)
		assert.NoError(t, err)
		if got != tc.want {
			t.Errorf("%s n=%d PFCOUNT=%d want=%d", tc.prefix, tc.n, got, tc.want)
		}
	}

	// 多键合并估计
	_, _ = s.PFAdd("m1", "a", "b", "c")
	_, _ = s.PFAdd("m2", "b", "c", "d")
	got, err := s.PFCount("m1", "m2")
	assert.NoError(t, err)
	assert.Equal(t, int64(4), got)
	got, err = s.PFCount("nokey")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), got)
}

// TestHLLAudit_Store_WrongType 守卫非字符串类型/非法字符串的 WRONGTYPE。
func TestHLLAudit_Store_WrongType(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 普通字符串 → not valid HLL string
	assert.NoError(t, s.Set("plain", "hello"))
	_, err := s.PFAdd("plain", "a")
	assert.Error(t, err)
	assert.Equal(t, "WRONGTYPE Key is not a valid HyperLogLog string value.", err.Error())
	_, err = s.PFCount("plain")
	assert.Error(t, err)
	assert.Equal(t, "WRONGTYPE Key is not a valid HyperLogLog string value.", err.Error())
	// 空字符串同样非法
	assert.NoError(t, s.Set("empty", ""))
	_, err = s.PFCount("empty")
	assert.Equal(t, "WRONGTYPE Key is not a valid HyperLogLog string value.", err.Error())

	// 非字符串类型（list）→ 通用 WRONGTYPE
	_, _ = s.RPush("l", "x")
	_, err = s.PFAdd("l", "a")
	assert.Error(t, err)
	assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value", err.Error())
	_, err = s.PFCount("l")
	assert.Error(t, err)
	assert.Equal(t, "WRONGTYPE Operation against a key holding the wrong kind of value", err.Error())
}

// TestHLLAudit_Store_Merge 守卫 PFMERGE 的合并/覆盖/缺失源语义。
func TestHLLAudit_Store_Merge(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 缺失源：仍创建 dest
	assert.NoError(t, s.PFMerge("d", "nokey1", "nokey2"))
	ok, err := s.Exists("d")
	assert.NoError(t, err)
	assert.True(t, ok)
	cnt, err := s.PFCount("d")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), cnt)

	// 合并并集
	_, _ = s.PFAdd("a1", "x", "y")
	_, _ = s.PFAdd("a2", "y", "z")
	assert.NoError(t, s.PFMerge("d2", "a1", "a2"))
	cnt, _ = s.PFCount("d2")
	assert.Equal(t, int64(3), cnt)

	// dest = source（自合并）
	_, _ = s.PFAdd("self", "a", "b")
	assert.NoError(t, s.PFMerge("self", "self"))
	cnt, _ = s.PFCount("self")
	assert.Equal(t, int64(2), cnt)

	// 普通字符串目标 → 报错（Redis 不允许 PFMERGE 覆盖非 HLL 字符串）
	assert.NoError(t, s.Set("d3", "str2"))
	_, _ = s.PFAdd("src", "a")
	err = s.PFMerge("d3", "src")
	assert.Error(t, err)
	assert.Equal(t, "WRONGTYPE Key is not a valid HyperLogLog string value.", err.Error())
	// HLL 目标带 TTL：合并后 TTL 保留（Redis PFMERGE 原地合并、保留 dest TTL）
	_, _ = s.PFAdd("d5", "a")
	_, _ = s.Expire("d5", 100)
	assert.NoError(t, s.PFMerge("d5", "src"))
	cnt, _ = s.PFCount("d5")
	assert.Equal(t, int64(1), cnt)
	ttl, err := s.TTL("d5")
	assert.NoError(t, err)
	assert.True(t, ttl > 50)

	// 源为普通字符串 → 报错且不写 dest
	assert.NoError(t, s.Set("bad", "plain"))
	err = s.PFMerge("d4", "src", "bad")
	assert.Error(t, err)
	assert.Equal(t, "WRONGTYPE Key is not a valid HyperLogLog string value.", err.Error())
	ok, _ = s.Exists("d4")
	assert.False(t, ok)
}

// TestHLLAudit_Store_TTLPreservedOnAdd 守卫 PFADD 原地修改保留 TTL。
func TestHLLAudit_Store_TTLPreservedOnAdd(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	_, _ = s.PFAdd("tk", "a")
	_, _ = s.Expire("tk", 100)
	_, _ = s.PFAdd("tk", "b")
	ttl, err := s.TTL("tk")
	assert.NoError(t, err)
	assert.True(t, ttl > 50)
	_ = time.Now
}

// TestHLLAudit_Store_DumpRestore 守卫 DUMP/RESTORE 往返保持估计（字符串路径）。
func TestHLLAudit_Store_DumpRestore(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	elems := make([]string, 1000)
	for i := range elems {
		elems[i] = "e" + itoa(i)
	}
	_, _ = s.PFAdd("src", elems...)
	before, _ := s.PFCount("src")
	assert.Equal(t, int64(1008), before)

	payload, err := s.Dump("src")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("dst", payload, 0, false))
	after, err := s.PFCount("dst")
	assert.NoError(t, err)
	assert.Equal(t, before, after)
	// 类型为 string
	ty, err := s.Type("dst")
	assert.NoError(t, err)
	assert.Equal(t, "string", ty)
}

// TestHLLAudit_Store_Rename 守卫 RENAME 后 HLL 仍可用。
func TestHLLAudit_Store_Rename(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	_, _ = s.PFAdd("rn", "a", "b")
	assert.NoError(t, s.Rename("rn", "rn2"))
	cnt, err := s.PFCount("rn2")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), cnt)
	ok, _ := s.Exists("rn")
	assert.False(t, ok)
}
