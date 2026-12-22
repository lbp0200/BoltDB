package server

import (
	"fmt"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// 订阅模式允许/拒绝的错误前缀与允许清单，与 Redis 8.2 对齐。
const pubsubContextSuffix = "only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"

func pubsubArityErr(cmd string) proto.RESP {
	return proto.NewError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd)))
}

// ensureSubscriber 返回本连接的订阅者，没有则创建。
func ensureSubscriber(state *connState, remoteAddr string) *store.Subscriber {
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.subscriber == nil {
		state.subscriber = store.NewSubscriber(fmt.Sprintf("%s:%d", remoteAddr, time.Now().UnixNano()))
	}
	return state.subscriber
}

// subConfirmFrame 构造一帧订阅/退订确认（RESP2 array / RESP3 push）。
func subConfirmFrame(kind string, u store.SubUpdate, respVersion int) proto.RESP {
	var name proto.RESP
	if u.Nil {
		// 无参数退订且该类型无订阅：channel 为 nil（RESP2 $-1 / RESP3 _）。
		if respVersion == 3 {
			name = proto.Null{}
		} // 否则 name 保持 nil RESP → $-1
	} else {
		name = proto.NewBulkString([]byte(u.Name))
	}
	return makePushOrArray([]proto.RESP{
		proto.NewBulkString([]byte(kind)),
		name,
		proto.NewInteger(int64(u.Count)),
	}, respVersion)
}

func subConfirmMulti(kind string, updates []store.SubUpdate, respVersion int) proto.RESP {
	resp := &MultiResponse{Responses: make([]proto.RESP, 0, len(updates))}
	for _, u := range updates {
		resp.Responses = append(resp.Responses, subConfirmFrame(kind, u, respVersion))
	}
	return resp
}

func (h *Handler) handlePUBLISH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.PubSub == nil {
		return proto.NewError("ERR pubsub not enabled")
	}
	if len(args) != 2 {
		return pubsubArityErr("publish")
	}
	count := h.PubSub.Publish(string(args[0]), args[1])
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

func (h *Handler) handleSPUBLISH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.PubSub == nil {
		return proto.NewError("ERR pubsub not enabled")
	}
	if len(args) != 2 {
		return pubsubArityErr("spublish")
	}
	count := h.PubSub.SPublish(string(args[0]), args[1])
	// #nosec G115 - count is bounded by practical data size limits
	return proto.NewInteger(int64(count))
}

func (h *Handler) handleSUBSCRIBE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.PubSub == nil {
		return proto.NewError("ERR pubsub not enabled")
	}
	if len(args) < 1 {
		return pubsubArityErr("subscribe")
	}
	sub := ensureSubscriber(state, remoteAddr)
	names := make([]string, len(args))
	for i, a := range args {
		names[i] = string(a)
	}
	return subConfirmMulti("subscribe", h.PubSub.SubscribeCounted(sub, names...), state.respVersion)
}

func (h *Handler) handlePSUBSCRIBE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.PubSub == nil {
		return proto.NewError("ERR pubsub not enabled")
	}
	if len(args) < 1 {
		return pubsubArityErr("psubscribe")
	}
	sub := ensureSubscriber(state, remoteAddr)
	names := make([]string, len(args))
	for i, a := range args {
		names[i] = string(a)
	}
	return subConfirmMulti("psubscribe", h.PubSub.PSubscribeCounted(sub, names...), state.respVersion)
}

func (h *Handler) handleSSUBSCRIBE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.PubSub == nil {
		return proto.NewError("ERR pubsub not enabled")
	}
	if len(args) < 1 {
		return pubsubArityErr("ssubscribe")
	}
	sub := ensureSubscriber(state, remoteAddr)
	names := make([]string, len(args))
	for i, a := range args {
		names[i] = string(a)
	}
	return subConfirmMulti("ssubscribe", h.PubSub.SSubscribeCounted(sub, names...), state.respVersion)
}

func (h *Handler) handleUNSUBSCRIBE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleUnsubscribe(state, args, "unsubscribe")
}

func (h *Handler) handlePUNSUBSCRIBE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleUnsubscribe(state, args, "punsubscribe")
}

func (h *Handler) handleSUNSUBSCRIBE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleUnsubscribe(state, args, "sunsubscribe")
}

// handleUnsubscribe 统一处理三类退订。kind 决定调用哪个 store 方法与确认帧首字段。
func (h *Handler) handleUnsubscribe(state *connState, args [][]byte, kind string) proto.RESP {
	if h.PubSub == nil {
		return proto.NewError("ERR pubsub not enabled")
	}
	sub := state.subscriber
	if sub == nil {
		// 从未订阅：Redis 对每个显式参数回一帧(name,0)；无参数回一帧(nil,0)。
		if len(args) == 0 {
			return subConfirmFrame(kind, store.SubUpdate{Nil: true, Count: 0}, state.respVersion)
		}
		resp := &MultiResponse{Responses: make([]proto.RESP, 0, len(args))}
		for _, a := range args {
			resp.Responses = append(resp.Responses,
				subConfirmFrame(kind, store.SubUpdate{Name: string(a), Count: 0}, state.respVersion))
		}
		return resp
	}
	names := make([]string, len(args))
	for i, a := range args {
		names[i] = string(a)
	}
	var updates []store.SubUpdate
	switch kind {
	case "unsubscribe":
		updates = h.PubSub.UnsubscribeCounted(sub, names...)
	case "punsubscribe":
		updates = h.PubSub.PUnsubscribeCounted(sub, names...)
	case "sunsubscribe":
		updates = h.PubSub.SUnsubscribeCounted(sub, names...)
	}
	return subConfirmMulti(kind, updates, state.respVersion)
}

func (h *Handler) handlePUBSUB(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.PubSub == nil {
		return proto.NewError("ERR pubsub not enabled")
	}
	if len(args) < 1 {
		return pubsubArityErr("pubsub")
	}
	sub := string(args[0])
	upper := strings.ToUpper(sub)
	subcmdWrongArity := func() proto.RESP {
		return proto.NewError(fmt.Sprintf(
			"ERR unknown subcommand or wrong number of arguments for '%s'. Try PUBSUB HELP.", upper))
	}
	switch upper {
	case "CHANNELS", "SHARDCHANNELS":
		if len(args) > 2 {
			return subcmdWrongArity()
		}
		pattern := "*"
		if len(args) == 2 {
			pattern = string(args[1])
		}
		var channels []string
		if upper == "CHANNELS" {
			channels = h.PubSub.GetChannels(pattern)
		} else {
			channels = h.PubSub.GetShardChannels(pattern)
		}
		channels = h.filterACLChannels(state, channels)
		results := make([][]byte, len(channels))
		for i, ch := range channels {
			results[i] = []byte(ch)
		}
		return &proto.Array{Args: results}
	case "NUMSUB", "SHARDNUMSUB":
		elems := make([]proto.RESP, 0, (len(args)-1)*2)
		for _, a := range args[1:] {
			channel := string(a)
			var count int
			if upper == "NUMSUB" {
				count = h.PubSub.GetSubscriberCount(channel)
			} else {
				count = h.PubSub.GetShardSubscriberCount(channel)
			}
			if count > 0 && !h.channelAllowedForState(state, channel) {
				count = 0
			}
			elems = append(elems,
				proto.NewBulkString([]byte(channel)),
				proto.NewInteger(int64(count)))
		}
		return &proto.NestedArray{Elems: elems}
	case "NUMPAT":
		if len(args) != 1 {
			return proto.NewError("ERR wrong number of arguments for 'pubsub|numpat' command")
		}
		return proto.NewInteger(int64(h.PubSub.GetPatternCount()))
	case "HELP":
		return &proto.Array{Args: [][]byte{
			[]byte("PUBSUB CHANNELS [pattern]  -- Return the list of active channels matching a pattern."),
			[]byte("PUBSUB SHARDCHANNELS [pattern] -- Return the list of active shard channels matching a pattern."),
			[]byte("PUBSUB NUMSUB [channel ...] -- Return the number of subscribers for the specified channels."),
			[]byte("PUBSUB SHARDNUMSUB [channel ...] -- Return the number of subscribers for the specified shard channels."),
			[]byte("PUBSUB NUMPAT              -- Return the number of subscriptions to patterns."),
			[]byte("PUBSUB HELP                -- Show helpful text about this subcommand."),
		}}
	default:
		return proto.NewError(fmt.Sprintf("ERR unknown subcommand '%s'. Try PUBSUB HELP.", sub))
	}
}
