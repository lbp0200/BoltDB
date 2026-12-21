package store

import (
	"testing"

	"github.com/zeebo/assert"
)

// TestPubSubCounted_TwoCounters 守卫 P-01：Redis 用两个独立计数器——
// 普通订阅确认帧计数 = 频道+模式，分片订阅确认帧计数 = 分片频道。
func TestPubSubCounted_TwoCounters(t *testing.T) {
	psm := NewPubSubManager()
	sub := NewSubscriber("s")

	up := psm.SubscribeCounted(sub, "a", "b")
	assert.Equal(t, 2, len(up))
	assert.Equal(t, 1, up[0].Count) // a → 频道 1
	assert.Equal(t, 2, up[1].Count) // b → 频道 2

	up = psm.PSubscribeCounted(sub, "x*", "a*")
	assert.Equal(t, 3, up[0].Count) // 频道2 + 模式1
	assert.Equal(t, 4, up[1].Count) // 频道2 + 模式2

	// 分片订阅计数独立于普通订阅（重新从 1 开始）。
	up = psm.SSubscribeCounted(sub, "s", "t")
	assert.Equal(t, 1, up[0].Count)
	assert.Equal(t, 2, up[1].Count)

	// 重复订阅同一频道仍回一帧，计数不变（regular = 频道2 + 模式2 = 4）。
	up = psm.SubscribeCounted(sub, "a")
	assert.Equal(t, 1, len(up))
	assert.Equal(t, 4, up[0].Count)
}

// TestPubSubCounted_UnsubPerArg 守卫 P-02：显式退订每个参数都回一帧，
// 包括不存在的频道/模式；计数为该族剩余数。
func TestPubSubCounted_UnsubPerArg(t *testing.T) {
	psm := NewPubSubManager()
	sub := NewSubscriber("s")
	psm.SubscribeCounted(sub, "a", "b")
	psm.PSubscribeCounted(sub, "x*")
	psm.SSubscribeCounted(sub, "s")

	// 普通退订计数 = 频道+模式（不含分片）。
	up := psm.UnsubscribeCounted(sub, "a", "missing")
	assert.Equal(t, 2, len(up))
	assert.Equal(t, "a", up[0].Name)
	assert.Equal(t, 2, up[0].Count) // 剩 b + x* = 2
	assert.Equal(t, "missing", up[1].Name)
	assert.Equal(t, 2, up[1].Count) // missing 不影响计数

	// 分片退订计数独立。
	up = psm.SUnsubscribeCounted(sub, "s", "missing")
	assert.Equal(t, 2, len(up))
	assert.Equal(t, 0, up[0].Count) // 分片清空
	assert.Equal(t, 0, up[1].Count)
}

// TestPubSubCounted_NoArgEmptyNil 守卫 P-03：无参数退订且该族无订阅时，
// 回一帧 channel 为 nil 的确认（Redis 用 nil bulk，不是空字符串）。
func TestPubSubCounted_NoArgEmptyNil(t *testing.T) {
	psm := NewPubSubManager()
	sub := NewSubscriber("s")

	up := psm.UnsubscribeCounted(sub)
	assert.Equal(t, 1, len(up))
	assert.True(t, up[0].Nil)
	assert.Equal(t, 0, up[0].Count)

	up = psm.PUnsubscribeCounted(sub)
	assert.Equal(t, 1, len(up))
	assert.True(t, up[0].Nil)

	up = psm.SUnsubscribeCounted(sub)
	assert.Equal(t, 1, len(up))
	assert.True(t, up[0].Nil)
}

// TestPubSubClearSubscriptions 守卫 P-04：RESET 清空订阅但**不关闭** MessageCh，
// 连接保持存活可继续收发。
func TestPubSubClearSubscriptions(t *testing.T) {
	psm := NewPubSubManager()
	sub := NewSubscriber("s")
	psm.SubscribeCounted(sub, "a")
	psm.PSubscribeCounted(sub, "x*")
	psm.SSubscribeCounted(sub, "s")
	assert.Equal(t, 3, sub.TotalSubscriptions())

	psm.ClearSubscriptions(sub)
	assert.Equal(t, 0, sub.TotalSubscriptions())
	assert.Equal(t, 0, len(psm.GetChannels("*")))
	assert.Equal(t, 0, psm.GetPatternCount())
	assert.Equal(t, 0, len(psm.GetShardChannels("*")))

	// MessageCh 未关闭：仍可写入（不 panic、不阻塞）。
	select {
	case sub.MessageCh <- &Message{Channel: "a", Data: []byte("m")}:
	default:
		t.Fatal("MessageCh should still be open after ClearSubscriptions")
	}
	// 清空后可重新订阅。
	psm.SubscribeCounted(sub, "a")
	assert.Equal(t, 1, sub.TotalSubscriptions())
}
