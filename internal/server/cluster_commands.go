package server

import (
	"fmt"

	"github.com/lbp0200/BoltDB/internal/cluster"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// handleCLUSTER 实现 CLUSTER 命令
func (h *Handler) handleCLUSTER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.Cluster == nil {
		return proto.NewError("ERR This instance has cluster support disabled")
	}
	if len(args) == 0 {
		return arityError("cluster")
	}
	clusterCmd := cluster.NewClusterCommands(h.Cluster)
	subcommandArgs := make([]string, len(args))
	for i, arg := range args {
		subcommandArgs[i] = string(arg)
	}
	result, err := clusterCmd.HandleCommand(subcommandArgs)
	if err != nil {
		return wrapLogError(err)
	}
	// 根据返回类型转换
	switch v := result.(type) {
	case string:
		// 状态类（OK/BUMPED）→ SimpleString；文本报告（NODES/INFO/MYID）→ BulkString。
		if v == "OK" || v == "BUMPED" {
			return proto.NewSimpleString(v)
		}
		return proto.NewBulkString([]byte(v))
	case int64:
		return proto.NewInteger(v)
	case []string:
		// GETKEYSINSLOT / SLAVES → 字符串数组（Redis 返回 array，非拼接文本）。
		args := make([][]byte, len(v))
		for i, s := range v {
			args[i] = []byte(s)
		}
		return &proto.Array{Args: args}
	case [][]string:
		// LINKS → 嵌套数组。
		outer := make([]proto.RESP, len(v))
		for i, row := range v {
			args := make([][]byte, len(row))
			for j, s := range row {
				args[j] = []byte(s)
			}
			outer[i] = &proto.Array{Args: args}
		}
		return &proto.NestedArray{Elems: outer}
	case [][]any:
		// 对于CLUSTER SLOTS，槽位信息
		// 标准 Redis 格式：[[start(integer), end(integer), [host, port(integer), nodeId]], ...]
		// 注意：start/end/port 必须是 RESP integer，字符串会让严格客户端
		// （redis-benchmark --cluster）解析失败。
		slotsResp := make([]proto.RESP, len(v))
		for i, slotEntry := range v {
			entry := make([]proto.RESP, len(slotEntry))
			for j, item := range slotEntry {
				if sub, ok := item.([]any); ok {
					subEntry := make([]proto.RESP, len(sub))
					for k, subItem := range sub {
						subEntry[k] = respValue(subItem)
					}
					entry[j] = &proto.NestedArray{Elems: subEntry}
				} else {
					entry[j] = respValue(item)
				}
			}
			slotsResp[i] = &proto.NestedArray{Elems: entry}
		}
		return &proto.NestedArray{Elems: slotsResp}

	case []any:
		entries := make([]proto.RESP, len(v))
		for i, item := range v {
			if sub, ok := item.([]any); ok {
				subEntry := make([]proto.RESP, len(sub))
				for k, subItem := range sub {
					subEntry[k] = respValue(subItem)
				}
				entries[i] = &proto.NestedArray{Elems: subEntry}
			} else {
				entries[i] = respValue(item)
			}
		}
		return &proto.NestedArray{Elems: entries}

	default:
		return proto.NewSimpleString(fmt.Sprintf("%v", v))
	}

	// CONFIG 命令（用于 redis-benchmark 兼容性）
}

// respValue 将 interface{} 编码为 RESP 值：int64 → integer，
// []interface{} → 嵌套数组（递归），其余 → bulk string。
func respValue(v any) proto.RESP {
	switch t := v.(type) {
	case int64:
		return proto.NewInteger(t)
	case []any:
		elems := make([]proto.RESP, len(t))
		for i, item := range t {
			elems[i] = respValue(item)
		}
		return &proto.NestedArray{Elems: elems}
	default:
		return proto.NewBulkString([]byte(fmt.Sprintf("%v", v)))
	}
}
