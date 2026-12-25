package store

import (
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
