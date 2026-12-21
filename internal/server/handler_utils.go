package server

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

func getResponseType(resp proto.RESP) string {
	switch resp.(type) {
	case *proto.SimpleString:
		return "SimpleString"
	case *proto.BulkString:
		return "BulkString"
	case proto.Error:
		return "Error"
	case proto.Integer:
		return "Integer"
	case *proto.Array:
		return "Array"
	case *proto.Map:
		return "Map"
	case *proto.Set:
		return "Set"
	case *proto.Push:
		return "Push"
	case *proto.Null:
		return "Null"
	case *proto.Double:
		return "Double"
	case *proto.Boolean:
		return "Boolean"
	case *proto.BigNumber:
		return "BigNumber"
	case *proto.VerbatimString:
		return "VerbatimString"
	default:
		return "Unknown"
	}
}

// PubSubQuitSignal signals that the pubsub loop should close after sending OK
type PubSubQuitSignal struct{}

func (PubSubQuitSignal) String() string { return "+OK\r\n" }

// MultiResponse carries multiple RESP responses for a single command (e.g. SUBSCRIBE ch1 ch2)
type MultiResponse struct {
	Responses []proto.RESP
}

func (m *MultiResponse) String() string {
	if len(m.Responses) == 0 {
		return ""
	}
	return m.Responses[0].String()
}

// clientListRESP 返回 CLIENT LIST 的 RESP 响应
func (h *Handler) clientListRESP() proto.RESP {
	h.connsMu.RLock()
	defer h.connsMu.RUnlock()

	if len(h.conns) == 0 {
		return proto.NewBulkString([]byte(
			"id=1 addr=127.0.0.1:0 fd=0 name= age=0 idle=0 flags=N db=0 sub=0 psub=0 " +
				"multi=-1 cmd=client events=r oFlags= keys=0"))
	}

	lines := []string{}
	now := time.Now()
	for state, meta := range h.conns {
		id := meta.id
		addr := meta.remoteAddr
		name := ""
		age := int(now.Sub(meta.created).Seconds())
		idle := 0
		if !meta.lastRead.IsZero() {
			idle = int(now.Sub(meta.lastRead).Seconds())
		}

		state.mu.Lock()
		flags := "N"
		sub := 0
		psub := 0
		multi := -1
		// flags=P 表示处于 Pub/Sub 模式（有活跃订阅）；退订到 0 后恢复 N。
		if state.subscriber != nil && state.subscriber.TotalSubscriptions() > 0 {
			flags = "P"
			sub = len(state.subscriber.Channels)
			psub = len(state.subscriber.Patterns)
		} else if state.inTransaction {
			flags = "t"
		} else if state.blocking.Load() {
			flags = "b"
		}
		// CLIENT NOEVICT ON → Redis flags 增加 O（no-evict 模式）；
		// N（无特殊标志）与 O 互斥，普通连接 noEvict 时显示 O。
		if state.noEvict.Load() {
			if flags == "N" {
				flags = "O"
			} else {
				flags += "O"
			}
		}
		if state.inTransaction {
			multi = len(state.commands)
		}
		state.mu.Unlock()

		oFlags := ""
		if h.OutputBufferLimit > 0 && meta.outputBytes > h.OutputBufferLimit/2 {
			oFlags = ">"
		}
		line := fmt.Sprintf(
			"id=%d addr=%s fd=0 name=%s age=%d idle=%d flags=%s db=0 sub=%d "+
				"psub=%d multi=%d cmd=client events=r obl=0 oll=0 omem=%d oFlags=%s keys=0",
			id,
			addr,
			name,
			age,
			idle,
			flags,
			sub,
			psub,
			multi,
			meta.outputBytes,
			oFlags,
		)
		lines = append(lines, line)
	}
	return proto.NewBulkString([]byte(strings.Join(lines, "\n")))
}

func wrapStoreError(err error) proto.RESP {
	if errors.Is(err, store.ErrWrongType) {
		return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
	}
	if errors.Is(err, store.ErrNoSuchKey) {
		return proto.NewError("ERR no such key")
	}
	if errors.Is(err, store.ErrIndexOutOfRange) {
		return proto.NewError("ERR index out of range")
	}
	// Log full error chain before formatting for client response (preserves errors.Is/errors.As capability)
	logger.Logger.Debug().Err(err).Msg("store error wrapped for client response")
	return wrapLogError(err)
}

// wrapLogError 记录错误链到日志并返回 RESP 错误响应。
// 用于替换 proto.NewError(fmt.Sprintf("ERR %v", err)) 模式，
// 确保错误链在日志中可通过 errors.Is/errors.As 检索。
func wrapLogError(err error) proto.RESP {
	logger.Logger.Debug().Err(err).Msg("error chain preserved")
	msg := err.Error()
	// store 层的协议错误本身已带 Redis 前缀（如 "ERR invalid JSON"），
	// 再补一个 "ERR " 会变成客户端可见的 "ERR ERR ..."。
	if hasRedisErrorPrefix(msg) {
		return proto.NewError(msg)
	}
	return proto.NewError("ERR " + msg)
}

// hasRedisErrorPrefix 判断错误串是否已带 Redis 协议错误前缀。
func hasRedisErrorPrefix(msg string) bool {
	for _, prefix := range []string{
		"ERR ", "WRONGTYPE ", "NOAUTH ", "NOPERM ", "EXECABORT ", "BUSYKEY ",
		"NOSCRIPT ", "MOVED ", "ASK ", "CROSSSLOT ", "CLUSTERDOWN ", "LOADING ",
		"MASTERDOWN ", "READONLY ", "MISCONF ", "TRYAGAIN ", "OOM ", "NOGROUP ",
		"INVALIDOBJ ",
	} {
		if strings.HasPrefix(msg, prefix) {
			return true
		}
	}
	return false
}

// targetRespError extracts a human-readable error string from a RESP response,
// or returns "" if the response indicates success (SimpleString "+OK").
func targetRespError(resp *proto.Array) string {
	if resp == nil || len(resp.Args) == 0 {
		return ""
	}
	msg := resp.Args[0]
	if msg == nil {
		return ""
	}
	firstWord := string(msg)
	if idx := strings.IndexByte(firstWord, ' '); idx > 0 {
		firstWord = firstWord[:idx]
	}
	if firstWord == "OK" {
		return ""
	}
	return string(msg)
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// parseScoreExclusive parses a Redis sorted-set score range bound.
//
// Redis only recognizes the "(" prefix as an exclusive bound. The "[" prefix
// belongs to the lex range syntax and is not valid for score ranges; NaN is
// rejected as well (Redis reports "min or max is not a float").
func parseScoreExclusive(s string) (float64, bool, error) {
	exclusive := false
	if len(s) > 0 && s[0] == '(' {
		exclusive = true
		s = s[1:]
	}

	val, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, false, err
	}
	if math.IsNaN(val) {
		return 0, false, errors.New("ERR value is not a valid float")
	}
	return val, exclusive, nil
}

// formatScore formats a sorted-set score the way Redis replies in RESP2:
// "inf"/"-inf" for infinities and plain decimal notation otherwise.
func formatScore(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	case math.IsNaN(f):
		return "nan"
	}
	return formatFloatRedis(f)
}

// formatFloatRedis delegates to proto.FormatRedisDouble (Redis d2string).
func formatFloatRedis(f float64) string {
	return proto.FormatRedisDouble(f)
}

// markDirtyKeys 标记键为脏（被修改）
// 通过共享 watchMonitors 通知所有正在监视该键的连接
func (h *Handler) markDirtyKeys(state *connState, keys ...string) {
	h.watchMu.Lock()
	for _, key := range keys {
		if watchers, exists := h.watchMonitors[key]; exists {
			for watcher := range watchers {
				watcher.mu.Lock()
				if watcher.dirtyKeys == nil {
					watcher.dirtyKeys = make(map[string]struct{})
				}
				watcher.dirtyKeys[key] = struct{}{}
				watcher.mu.Unlock()
			}
		}
	}
	h.watchMu.Unlock()
}

// markAllWatchDirty 将所有被 WATCH 的 key 标记为脏（用于 FLUSHDB/FLUSHALL）。
// Redis 语义：清库会使任意 WATCH 的 EXEC 失败。
func (h *Handler) markAllWatchDirty() {
	h.watchMu.Lock()
	defer h.watchMu.Unlock()
	for key, watchers := range h.watchMonitors {
		for watcher := range watchers {
			watcher.mu.Lock()
			if watcher.dirtyKeys == nil {
				watcher.dirtyKeys = make(map[string]struct{})
			}
			watcher.dirtyKeys[key] = struct{}{}
			watcher.mu.Unlock()
		}
	}
}

// nilArrayOrNull returns a nil array reply, or the RESP3 Null type ('_')
// when the client negotiated protocol 3. redis-py 8's RESP3 parser turns
// '*-1' into an empty list instead of None, so blocking-command timeouts
// must use '_' to let clients detect the empty result correctly.
func (h *Handler) nilBulkOrNull(state *connState) proto.RESP {
	if state.respVersion == 3 {
		return &proto.Null{}
	}
	return proto.NewBulkString(nil)
}

func (h *Handler) nilArrayOrNull(state *connState) proto.RESP {
	if state.respVersion == 3 {
		return &proto.Null{}
	}
	return proto.NilArray{}
}

// configArrayToMap converts a flat [key, value, ...] config pair list into
// a RESP3 Map ('%' prefix) so RESP3 clients (redis-py 8) parse CONFIG GET
// as a dict.
func (h *Handler) configArrayToMap(pairs [][]byte) proto.RESP {
	elems := make([]proto.RESP, len(pairs))
	for i, p := range pairs {
		elems[i] = proto.NewBulkString(p)
	}
	return &proto.Map{Elems: elems}
}
