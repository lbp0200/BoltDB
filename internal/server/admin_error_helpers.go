package server

import (
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// arityError 生成 Redis 统一的形式参数个数错误：
//
//	ERR wrong number of arguments for '<name>' command
//
// name 使用小写；容器子命令用 "container|subcommand" 形式（如 "client|id"）。
func arityError(name string) proto.RESP {
	return proto.NewError("ERR wrong number of arguments for '" + name + "' command")
}

// parseRedisInteger 使用 Redis string2ll 兼容的严格整数解析：
// 拒绝 '+'、前导零、'-0'、空格与非数字尾缀。
func parseRedisInteger(arg []byte) (int64, bool) {
	return store.ParseRedisInt64(string(arg))
}

// unknownSubcommand 生成 Redis 统一的未知子命令错误：
//
//	ERR unknown subcommand '<sub>'. Try <CONTAINER> HELP.
//
// sub 保留用户输入的原始大小写；container 为容器命令大写名（如 "CLIENT"）。
func unknownSubcommand(sub, container string) proto.RESP {
	return proto.NewError("ERR unknown subcommand '" + sub + "'. Try " + container + " HELP.")
}

// textReportRESP 编码 Redis 的纯文本报告类响应（INFO / CLIENT INFO / CLIENT LIST /
// MEMORY DOCTOR / LATENCY DOCTOR / MEMORY MALLOC-STATS 等）：
// RESP2 为 bulk string（$），RESP3 为 verbatim string（=N\r\ntxt:...），
// 与 Redis 8.2.1 实测 wire 一致。
func textReportRESP(state *connState, content string) proto.RESP {
	if state != nil && state.respVersion == 3 {
		return &proto.VerbatimString{Encoding: "txt", Value: content}
	}
	return proto.NewBulkString([]byte(content))
}
