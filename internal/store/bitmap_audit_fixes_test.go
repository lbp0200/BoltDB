package store

// bitmap_audit_fixes_test.go — bitmap 审核报告（docs/audits/bitmap-code-audit-2026-12-23.md）
// 修复项的 store 层回归守卫（BM-01 ~ BM-03），对齐 Redis 8.2.1 差分实测。

import (
	"testing"

	"github.com/zeebo/assert"
)

// TestBitmapAudit_HashOffset 守卫 BM-01：BITFIELD 的 `#N` 偏移表示第 N 个
// 类型宽度（offset = N × bits）。`SET mykey foobar` 后：
//   - u8 #1 → 'o'(111)；u16 #1 → 28514；u4 #3 → 15（Redis 8.2.1 实测）。
func TestBitmapAudit_HashOffset(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("mykey", "foobar"))

	cases := []struct {
		ops  []string
		want int64
	}{
		{[]string{"GET", "u8", "#0"}, 102}, // 'f'
		{[]string{"GET", "u8", "#1"}, 111}, // 'o'
		{[]string{"GET", "u8", "#2"}, 111}, // 'o'
		{[]string{"GET", "u16", "#1"}, 28514},
		{[]string{"GET", "u4", "#3"}, 15},
		{[]string{"GET", "i8", "#1"}, 111},
	}
	for _, c := range cases {
		res, err := s.BitField("mykey", c.ops)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(res))
		assert.Equal(t, c.want, res[0])
	}

	// SET/INCRBY 用 # 偏移：#1 = bit 8（第二字节）。
	res, err := s.BitField("k2", []string{"SET", "u8", "#1", "255"})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), res[0])
	n, err := s.StrLen("k2")
	assert.NoError(t, err)
	assert.Equal(t, 2, n)

	// 负数 / 非数字 # 索引 → 错误。
	if _, err := s.BitField("mykey", []string{"GET", "u8", "#-1"}); err == nil {
		t.Fatal("expected error for negative # offset")
	}
	if _, err := s.BitField("mykey", []string{"GET", "u8", "#abc"}); err == nil {
		t.Fatal("expected error for non-numeric # offset")
	}
}

// TestBitmapAudit_OverflowFailSet 守卫 BM-02：OVERFLOW FAIL 且 SET 值超出类型
// 范围 → 该字段不写入、回报 nil 元素、继续后续操作（对齐 INCRBY 的 FAIL 语义）。
func TestBitmapAudit_OverflowFailSet(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("ov", "A"))

	// u8 SET 300 超范围 + FAIL → nil 元素，原值 'A'(65) 不变。
	res, err := s.BitField("ov", []string{"OVERFLOW", "FAIL", "SET", "u8", "0", "300"})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(res))
	assert.Nil(t, res[0])
	got, err := s.Get("ov")
	assert.NoError(t, err)
	assert.Equal(t, "A", got)

	// 范围内 SET + FAIL → 正常写入。
	res, err = s.BitField("ov", []string{"OVERFLOW", "FAIL", "SET", "u8", "0", "200"})
	assert.NoError(t, err)
	assert.Equal(t, int64(65), res[0]) // 旧值 'A'
	got, _ = s.Get("ov")
	assert.Equal(t, "\xc8", got) // 200

	// i8 越界正负都 FAIL。
	res, _ = s.BitField("ov", []string{"OVERFLOW", "FAIL", "SET", "i8", "0", "200"})
	assert.Nil(t, res[0])
	res, _ = s.BitField("ov", []string{"OVERFLOW", "FAIL", "SET", "i8", "0", "-200"})
	assert.Nil(t, res[0])

	// 混合：部分 SET 被 FAIL 跳过，范围内 SET 仍写入。
	res, err = s.BitField("mx", []string{
		"OVERFLOW", "FAIL",
		"SET", "u8", "0", "100",
		"SET", "u8", "8", "300",
		"SET", "u8", "16", "50",
	})
	assert.NoError(t, err)
	assert.Equal(t, 3, len(res))
	assert.Equal(t, int64(0), res[0])
	assert.Nil(t, res[1])
	assert.Equal(t, int64(0), res[2])
	n, _ := s.StrLen("mx")
	assert.Equal(t, 3, n)
}

// TestBitmapAudit_MissingKeyAllFailCreatesKey 守卫 BM-03：missing 键上含写操作的
// BITFIELD 即使所有写都被 OVERFLOW FAIL 跳过，Redis 也创建覆盖长度的零填充串；
// 已存在键且全部 FAIL 则保持原值。
func TestBitmapAudit_MissingKeyAllFailCreatesKey(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 单 SET 全 FAIL → 创建 1 字节零串。
	res, err := s.BitField("mk", []string{"OVERFLOW", "FAIL", "SET", "u8", "0", "300"})
	assert.NoError(t, err)
	assert.Nil(t, res[0])
	exists, err := s.Exists("mk")
	assert.NoError(t, err)
	assert.True(t, exists)
	n, _ := s.StrLen("mk")
	assert.Equal(t, 1, n)

	// 多 SET 全 FAIL → 创建覆盖最大偏移的零串（u8@0、u8@16 → 3 字节）。
	res, err = s.BitField("mk2", []string{
		"OVERFLOW", "FAIL",
		"SET", "u8", "0", "300",
		"SET", "u8", "16", "300",
	})
	assert.NoError(t, err)
	assert.Nil(t, res[0])
	assert.Nil(t, res[1])
	n, _ = s.StrLen("mk2")
	assert.Equal(t, 3, n)

	// INCRBY 全 FAIL → 同样创建零串。
	res, err = s.BitField("mk3", []string{"OVERFLOW", "FAIL", "INCRBY", "u8", "0", "300"})
	assert.NoError(t, err)
	assert.Nil(t, res[0])
	exists, _ = s.Exists("mk3")
	assert.True(t, exists)

	// 已存在键 + 全 FAIL → 保持原值。
	assert.NoError(t, s.Set("ex", "A"))
	res, err = s.BitField("ex", []string{"OVERFLOW", "FAIL", "SET", "u8", "0", "300"})
	assert.NoError(t, err)
	assert.Nil(t, res[0])
	got, _ := s.Get("ex")
	assert.Equal(t, "A", got)
}
