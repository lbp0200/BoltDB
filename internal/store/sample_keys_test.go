package store

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// TestSampleKeysBasics 覆盖 SampleKeys 基本契约：空库、n<=0、全量覆盖、去重、
// 数量上限与随机散布。
func TestSampleKeysBasics(t *testing.T) {
	s := setupTestStore(t)

	got, err := s.SampleKeys(5, false)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(got))

	for _, n := range []int{0, -1} {
		got, err = s.SampleKeys(n, false)
		assert.NoError(t, err)
		assert.Equal(t, 0, len(got))
	}

	const total = 30
	want := make(map[string]struct{}, total)
	for i := range total {
		k := "sk:" + string(rune('a'+i%26)) + string(rune('0'+i/26))
		mustSet(t, s, k, "v")
		want[k] = struct{}{}
	}
	// n >= 总数：返回全部（去重、均为真实存在的 key）。
	all, err := s.SampleKeys(100, false)
	assert.NoError(t, err)
	assert.Equal(t, total, len(all))
	seen := make(map[string]struct{}, len(all))
	for _, k := range all {
		_, ok := want[k]
		assert.True(t, ok)
		_, dup := seen[k]
		assert.True(t, !dup)
		seen[k] = struct{}{}
	}
	// n < 总数：返回恰好 n 个唯一合法 key。
	for range 5 {
		part, err := s.SampleKeys(7, false)
		assert.NoError(t, err)
		assert.Equal(t, 7, len(part))
		uniq := make(map[string]struct{}, len(part))
		for _, k := range part {
			_, ok := want[k]
			assert.True(t, ok)
			uniq[k] = struct{}{}
		}
		assert.Equal(t, 7, len(uniq))
	}
	// 已删除的 key 不再被采样到。
	_, err = s.Del("sk:a0")
	assert.NoError(t, err)
	all, err = s.SampleKeys(100, false)
	assert.NoError(t, err)
	assert.Equal(t, total-1, len(all))
	for _, k := range all {
		assert.True(t, k != "sk:a0")
	}
}

// TestSampleKeysNotPrefixBiased 验证采样不总是落在字典序最前的几个 key：
// 旧实现随机 8 字节起点几乎总在真实 key 区间外，退化只会返回最前固定 5 个 key。
func TestSampleKeysNotPrefixBiased(t *testing.T) {
	s := setupTestStore(t)
	const total = 600
	for i := range total {
		mustSet(t, s, fmt.Sprintf("skey:%04d", i), "v")
	}
	seen := make(map[string]struct{}, 50)
	for range 10 {
		got, err := s.SampleKeys(5, false)
		assert.NoError(t, err)
		assert.Equal(t, 5, len(got))
		for _, k := range got {
			seen[k] = struct{}{}
		}
	}
	assert.True(t, len(seen) > 5)
}

// TestSampleKeysSkipsDeadPrefixRun 验证前缀区被过期 TTL 残留 TYPE_ 死键占满时
// 仍能跳过死键采到后续存活 key（旧实现预算耗尽后永久返回 0 候选 → 淘汰死循环）。
func TestSampleKeysSkipsDeadPrefixRun(t *testing.T) {
	s := setupTestStore(t)
	const dead = 600
	for i := range dead {
		assert.NoError(t, s.SetWithTTL(fmt.Sprintf("common:dead:%04d", i), "v", time.Second))
	}
	for i := range 5 {
		mustSet(t, s, fmt.Sprintf("common:zz:%d", i), "v")
	}
	// TTL 按秒向上取整（1s TTL 最多可在 ~2s 后过期），留足余量。
	time.Sleep(2200 * time.Millisecond)
	got, err := s.SampleKeys(5, false)
	assert.NoError(t, err)
	assert.Equal(t, 5, len(got))
	for _, k := range got {
		assert.True(t, strings.HasPrefix(k, "common:zz:"))
	}
}

// TestSampleKeysSkipsDeadPrefixBeyondBudget 验证连续过期死键超过单次扫描预算
// （1024）时，单次 SampleKeys 仍能跳过死区返回后续存活 key；否则淘汰路径会在
// 存在存活 key 时误报 no_candidates 并返回 OOM。
func TestSampleKeysSkipsDeadPrefixBeyondBudget(t *testing.T) {
	s := setupTestStore(t)
	const dead = 1200
	for i := range dead {
		assert.NoError(t, s.SetWithTTL(fmt.Sprintf("budget:dead:%04d", i), "v", time.Second))
	}
	for i := range 5 {
		mustSet(t, s, fmt.Sprintf("budget:zz:%d", i), "v")
	}
	time.Sleep(2200 * time.Millisecond)
	got, err := s.SampleKeys(5, false)
	assert.NoError(t, err)
	assert.Equal(t, 5, len(got))
	for _, k := range got {
		assert.True(t, strings.HasPrefix(k, "budget:zz:"))
	}
}

// TestSampleKeysVolatileOnly 覆盖 volatileOnly 过滤（仅返回带 TTL 的 key）。
func TestSampleKeysVolatileOnly(t *testing.T) {
	s := setupTestStore(t)
	persistent := make(map[string]struct{})
	volatile := make(map[string]struct{})
	for i := range 6 {
		pk := "sp:" + string(rune('a'+i))
		vk := "sv:" + string(rune('a'+i))
		mustSet(t, s, pk, "v")
		persistent[pk] = struct{}{}
		assert.NoError(t, s.SetWithTTL(vk, "v", 100*time.Second))
		volatile[vk] = struct{}{}
	}
	got, err := s.SampleKeys(100, true)
	assert.NoError(t, err)
	assert.Equal(t, len(volatile), len(got))
	for _, k := range got {
		_, ok := volatile[k]
		assert.True(t, ok)
	}
	// 兼容异构类型（list key 带 TTL 同样可被 volatileOnly 采到）。
	mustLPush(t, s, "slist", "a")
	ok, err := s.Expire("slist", 100)
	assert.NoError(t, err)
	assert.True(t, ok)
	got, err = s.SampleKeys(100, true)
	assert.NoError(t, err)
	assert.Equal(t, len(volatile)+1, len(got))
	// 非 volatile 查询返回全部 key（persistent + volatile + list）。
	all, err := s.SampleKeys(100, false)
	assert.NoError(t, err)
	assert.Equal(t, len(persistent)+len(volatile)+1, len(all))
}
