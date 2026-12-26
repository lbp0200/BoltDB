package store

// SubUpdate 是 Pub/Sub 订阅/退订的逐参数确认信息。
//
// Redis 对每个 SUBSCRIBE/PSUBSCRIBE/SSUBSCRIBE 参数、以及对每个显式
// UNSUBSCRIBE/PUNSUBSCRIBE/SUNSUBSCRIBE 参数，都回一帧确认；无参数退订在
// 该类型没有任何订阅时回一帧 channel 为 nil 的确认。Count 是该帧产生后
// 本连接的三类订阅（频道 + 模式 + 分片频道）总数——Redis 用一个全局计数，
// 不是"本次命令的第几个参数"。
type SubUpdate struct {
	Name  string
	Nil   bool // true 表示该帧的 channel/pattern 字段为 nil bulk
	Count int  // 全局剩余订阅数
}

func (sub *Subscriber) totalLocked() int {
	return len(sub.Channels) + len(sub.Patterns) + len(sub.ShardChannels)
}

// regularCountLocked 是普通订阅计数：SUBSCRIBE/PSUBSCRIBE/UNSUBSCRIBE/
// PUNSUBSCRIBE 的确认帧第三字段 = 频道数 + 模式数（不含分片频道）。
func (sub *Subscriber) regularCountLocked() int {
	return len(sub.Channels) + len(sub.Patterns)
}

// shardCountLocked 是分片订阅计数：SSUBSCRIBE/SUNSUBSCRIBE 的确认帧第三字段。
// Redis 用两个独立计数器（pubsub_channels+pubsub_patterns 与 pubsubshard_channels）。
func (sub *Subscriber) shardCountLocked() int {
	return len(sub.ShardChannels)
}

// confirmCountLocked 按订阅族返回确认帧应携带的计数。
func (sub *Subscriber) confirmCountLocked(kind subKind) int {
	if kind == subKindShard {
		return sub.shardCountLocked()
	}
	return sub.regularCountLocked()
}

// TotalSubscriptions 返回连接的三类订阅总数（需要外部不加 psm 锁时使用）。
func (sub *Subscriber) TotalSubscriptions() int {
	sub.mu.RLock()
	defer sub.mu.RUnlock()
	return sub.totalLocked()
}

// SubscriptionCounts 在单次读锁内返回订阅总数、普通频道数和模式数，
// 供 CLIENT LIST 等观测路径读取，避免直接无锁读
// Channels/Patterns map 与并发退订产生数据竞争。
func (sub *Subscriber) SubscriptionCounts() (total, channels, patterns int) {
	sub.mu.RLock()
	defer sub.mu.RUnlock()
	return sub.totalLocked(), len(sub.Channels), len(sub.Patterns)
}

// SubscriptionSnapshot 返回当前订阅的频道/分片频道/模式列表（内部锁保护的快照，
// 供 server 侧 ACL channel 规则变更后的逐订阅复核安全遍历）。
func (sub *Subscriber) SubscriptionSnapshot() (channels, shardChannels, patterns []string) {
	sub.mu.RLock()
	defer sub.mu.RUnlock()
	channels = make([]string, 0, len(sub.Channels))
	for ch := range sub.Channels {
		channels = append(channels, ch)
	}
	shardChannels = make([]string, 0, len(sub.ShardChannels))
	for ch := range sub.ShardChannels {
		shardChannels = append(shardChannels, ch)
	}
	patterns = make([]string, 0, len(sub.Patterns))
	for p := range sub.Patterns {
		patterns = append(patterns, p)
	}
	return channels, shardChannels, patterns
}

// SubscribeCounted 订阅普通频道，返回逐参数的全局订阅总数。
func (psm *PubSubManager) SubscribeCounted(sub *Subscriber, channels ...string) []SubUpdate {
	return psm.subscribeCounted(sub, channels, subKindChannel)
}

// PSubscribeCounted 订阅模式，返回逐参数的全局订阅总数。
func (psm *PubSubManager) PSubscribeCounted(sub *Subscriber, patterns ...string) []SubUpdate {
	return psm.subscribeCounted(sub, patterns, subKindPattern)
}

// SSubscribeCounted 订阅分片频道，返回逐参数的全局订阅总数。
func (psm *PubSubManager) SSubscribeCounted(sub *Subscriber, channels ...string) []SubUpdate {
	return psm.subscribeCounted(sub, channels, subKindShard)
}

type subKind int

const (
	subKindChannel subKind = iota
	subKindPattern
	subKindShard
)

func (psm *PubSubManager) subscribeCounted(sub *Subscriber, names []string, kind subKind) []SubUpdate {
	psm.mu.Lock()
	defer psm.mu.Unlock()

	psm.subscribers[sub] = true
	updates := make([]SubUpdate, 0, len(names))
	for _, name := range names {
		sub.mu.Lock()
		switch kind {
		case subKindChannel:
			sub.Channels[name] = true
		case subKindPattern:
			sub.Patterns[name] = true
		case subKindShard:
			sub.ShardChannels[name] = true
		}
		count := sub.confirmCountLocked(kind)
		sub.mu.Unlock()

		var table map[string]map[*Subscriber]bool
		switch kind {
		case subKindChannel:
			table = psm.channels
		case subKindPattern:
			table = psm.patterns
		case subKindShard:
			table = psm.shardChannels
		}
		if table[name] == nil {
			table[name] = make(map[*Subscriber]bool)
		}
		table[name][sub] = true
		updates = append(updates, SubUpdate{Name: name, Count: count})
	}
	return updates
}

// UnsubscribeCounted 退订普通频道，返回逐参数确认（含剩余全局订阅数）。
func (psm *PubSubManager) UnsubscribeCounted(sub *Subscriber, channels ...string) []SubUpdate {
	return psm.unsubscribeCounted(sub, channels, subKindChannel)
}

// PUnsubscribeCounted 退订模式。
func (psm *PubSubManager) PUnsubscribeCounted(sub *Subscriber, patterns ...string) []SubUpdate {
	return psm.unsubscribeCounted(sub, patterns, subKindPattern)
}

// SUnsubscribeCounted 退订分片频道。
func (psm *PubSubManager) SUnsubscribeCounted(sub *Subscriber, channels ...string) []SubUpdate {
	return psm.unsubscribeCounted(sub, channels, subKindShard)
}

func (psm *PubSubManager) unsubscribeCounted(sub *Subscriber, names []string, kind subKind) []SubUpdate {
	psm.mu.Lock()
	defer psm.mu.Unlock()

	var table map[string]map[*Subscriber]bool
	switch kind {
	case subKindChannel:
		table = psm.channels
	case subKindPattern:
		table = psm.patterns
	case subKindShard:
		table = psm.shardChannels
	}

	explicit := len(names) > 0
	if !explicit {
		sub.mu.RLock()
		var set map[string]bool
		switch kind {
		case subKindChannel:
			set = sub.Channels
		case subKindPattern:
			set = sub.Patterns
		case subKindShard:
			set = sub.ShardChannels
		}
		for name := range set {
			names = append(names, name)
		}
		sub.mu.RUnlock()
		if len(names) == 0 {
			// 无参数且该类型没有任何订阅：回一帧 nil channel + 本族当前计数。
			sub.mu.RLock()
			count := sub.confirmCountLocked(kind)
			sub.mu.RUnlock()
			return []SubUpdate{{Nil: true, Count: count}}
		}
	}

	updates := make([]SubUpdate, 0, len(names))
	for _, name := range names {
		sub.mu.Lock()
		switch kind {
		case subKindChannel:
			delete(sub.Channels, name)
		case subKindPattern:
			delete(sub.Patterns, name)
		case subKindShard:
			delete(sub.ShardChannels, name)
		}
		count := sub.confirmCountLocked(kind)
		sub.mu.Unlock()

		if subs, ok := table[name]; ok {
			delete(subs, sub)
			if len(subs) == 0 {
				delete(table, name)
			}
		}
		updates = append(updates, SubUpdate{Name: name, Count: count})
	}
	return updates
}

// GetShardSubscriberCount 返回分片频道的订阅者数量（PUBSUB SHARDNUMSUB）。
func (psm *PubSubManager) GetShardSubscriberCount(channel string) int {
	psm.mu.RLock()
	defer psm.mu.RUnlock()
	if subs, ok := psm.shardChannels[channel]; ok {
		return len(subs)
	}
	return 0
}

// ClearSubscriptions 清空订阅者的全部订阅（普通频道 + 模式 + 分片频道），
// 但**不关闭 MessageCh、不标记 closed**——用于 RESET：Redis RESET 只退订，
// 连接保持存活并继续收发。真正的连接关闭仍走 RemoveSubscriber。
func (psm *PubSubManager) ClearSubscriptions(sub *Subscriber) {
	psm.mu.Lock()
	defer psm.mu.Unlock()

	sub.mu.Lock()
	channels := make([]string, 0, len(sub.Channels))
	for ch := range sub.Channels {
		channels = append(channels, ch)
	}
	patterns := make([]string, 0, len(sub.Patterns))
	for p := range sub.Patterns {
		patterns = append(patterns, p)
	}
	shards := make([]string, 0, len(sub.ShardChannels))
	for ch := range sub.ShardChannels {
		shards = append(shards, ch)
	}
	sub.Channels = make(map[string]bool)
	sub.Patterns = make(map[string]bool)
	sub.ShardChannels = make(map[string]bool)
	sub.mu.Unlock()

	for _, ch := range channels {
		if subs, ok := psm.channels[ch]; ok {
			delete(subs, sub)
			if len(subs) == 0 {
				delete(psm.channels, ch)
			}
		}
	}
	for _, p := range patterns {
		if subs, ok := psm.patterns[p]; ok {
			delete(subs, sub)
			if len(subs) == 0 {
				delete(psm.patterns, p)
			}
		}
	}
	for _, ch := range shards {
		if subs, ok := psm.shardChannels[ch]; ok {
			delete(subs, sub)
			if len(subs) == 0 {
				delete(psm.shardChannels, ch)
			}
		}
	}
}
