package server

import (
	"strings"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// NoReplySignal 表示命令成功但按协议不产生任何响应（REPLCONF ACK/GETACK）。
// 与 SkipReplySignal 不同：它不会吞掉 pipeline 中的下一条响应。
type NoReplySignal struct{}

func (s *NoReplySignal) String() string { return "" }

// handleREPLCONF 实现普通客户端连接上的 REPLCONF 表面语义。
// 真正的主从复制连接由 handleSlaveReplicationConnection 专用循环处理，
// 保留 BoltDB 的 ACK <offset> <ts> 双轨扩展，不受这里的 Redis 边界对齐影响。
func (h *Handler) handleREPLCONF(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.Replication == nil {
		return proto.NewError("ERR replication not enabled")
	}
	for i := 0; i < len(args); {
		subcommand := strings.ToUpper(string(args[i]))
		switch subcommand {
		case "LISTENING-PORT":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			port := string(args[i+1])
			if _, valid := parseRedisInteger(args[i+1]); !valid {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Str("port", port).Msg("从节点监听端口")
			i += 2
		case "CAPA":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			capa := string(args[i+1])
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Str("capability", capa).Msg("从节点能力")
			i += 2
		case "ACK":
			if len(args)-i != 2 {
				return proto.NewError("ERR syntax error")
			}
			// Redis 对 ACK 的 offset 即使不可解析也不回复；仅在实际可识别
			// 为该地址的副本且 offset 合法时更新确认水位。
			offset, valid := parseRedisInteger(args[i+1])
			if valid && h.Replication.IsMaster() {
				slave := h.Replication.GetSlaveByAddr(remoteAddr)
				if slave != nil {
					slave.UpdateReplAck(offset)
					logger.Logger.Debug().
						Str("slave_id", slave.ID).
						Str("remote_addr", remoteAddr).
						Int64("ack_offset", offset).
						Msg("更新从节点ACK偏移量")
				}
			}
			return &NoReplySignal{}
		case "GETACK":
			// Redis 普通客户端收到 GETACK <arg> 后同样不回复；master →
			// replica 的真实应答由复制专用连接处理。
			if len(args)-i != 2 {
				return proto.NewError("ERR syntax error")
			}
			return &NoReplySignal{}
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	return proto.OK
}
