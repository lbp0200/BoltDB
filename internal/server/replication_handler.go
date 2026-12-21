package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"runtime/debug"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
)

type ReplicationTakeoverSignal struct{}

func (ReplicationTakeoverSignal) String() string { return "replication-takeover" }
func (ReplicationTakeoverSignal) Error() string  { return "replication takeover" }
func (ReplicationTakeoverSignal) IsError() bool  { return false }

// handlePSyncWithRDBOptions holds parameters for handlePSyncWithRDB.
type handlePSyncWithRDBOptions struct {
	Args       [][]byte
	RemoteAddr string
	Conn       net.Conn
	Reader     *bufio.Reader
	Writer     *bufio.Writer
	// LegacySync: Redis SYNC 直接发送 RDB bulk，不写 +FULLRESYNC 状态行。
	LegacySync bool
}

// handlePSyncWithRDB 处理PSYNC命令并发送RDB数据（全量同步）
// 这是executeCommand的特例，用于在全量同步时直接发送RDB数据
// 返回 nil 表示正常处理
// 返回 ReplicationTakeoverSignal{} 表示连接已由复制接管，需要关闭处理循环但不关闭连接
func (h *Handler) handlePSyncWithRDB(opts handlePSyncWithRDBOptions) proto.RESP {
	args := opts.Args
	remoteAddr := opts.RemoteAddr
	conn := opts.Conn
	writer := opts.Writer
	if len(args) < 2 {
		return arityError("psync")
	}

	replId := string(args[0])
	offset, valid := parseRedisInteger(args[1])
	if !valid {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	// S2 PSYNC-ts（④——len 向后兼容）：第 3 参为从侧 lastAppliedTS——旧从节点
	// 不发（ts 保持 0——字节模式）。
	var ts uint64
	if len(args) >= 3 {
		ts, _ = strconv.ParseUint(string(args[2]), 10, 64)
	}

	// 处理PSYNC
	result, err := replication.HandlePSync(
		h.Replication,
		replId,
		offset,
		ts,
	)
	if err != nil {
		return wrapLogError(err)
	}

	if result.FullResync {
		// Issue #3：processRequest 持 snapshotMu 读锁跨越 executeCommand
		// （commit）与 PropagateCommand（offset = backlog.Append）。这里持写锁
		// 跨越 snapshotTS 捕获与 RDB View，因此看不到已提交未传播的写入。
		// 守卫：internal/replication/fullresync_boundary_test.go。
		//
		// 时序：
		//   [1] SnapshotMuLock()
		//   [2] snapshotTS = ReplLogCurrentTS()
		//   [3] GenerateRDB 内部 View 全程在写锁内（managed mode 下无 MVCC 隔离，
		//       写锁是快照一致性的唯一来源）
		//   [4] SnapshotMuUnlock() —— 发送前就释放：backlog 内存环已退役（S2），
		//       传播日志是持久化在 Badger 的 REPLLOG_ 键；发送期间的并发写以
		//       ts > snapshotTS 追加帧，CatchUpAndEnableSlaveTS 再从日志补齐，
		//       不存在旧实现的 1MB 环 wrap / offset too old。
		//   [5] 发送 FULLRESYNC + RDB
		//   [6] AddSlave + CatchUpAndEnableSlaveTS(snapshotTS)
		h.Db.SnapshotMuLock()

		// RDB 线性化点 ts 化落点（a4 §10 附8 阶段 1 前置——869dfa4 验证）：FULLRESYNC
		// 响应的 ts 字段必须与快照同位（写锁内）读取。从侧把该字段直接存为 lastAppliedTS
		// （reconnect.go:361）——既是重连续播点（sendPSYNC 第 4 参）。后果不是"重传浪费"：
		// 从侧**无 ts 去重**（apply 路径无条件执行），若在 FULLRESYNC 后尚未 apply 任何一条
		// 命令就断连重连，从侧以过旧 ts 续播 → 主侧重发 (staleTs, snapshotTs] 区间 → 该区间
		// 命令已在 RDB 内又被执行一遍（INCR/XADD/LPUSH 等非幂等命令双应用——数据发散）。
		snapshotTS, _ := h.Db.ReplLogCurrentTS()
		rdbData, err := replication.GenerateRDBWithSnapshotLock(h.Db)
		h.Db.SnapshotMuUnlock()
		if err != nil {
			logger.Logger.Error().Err(err).Msg("生成RDB数据失败")
			return proto.NewError("ERR failed to generate RDB")
		}

		if !opts.LegacySync {
			response := fmt.Sprintf("+FULLRESYNC %s 0 %d\r\n", result.ReplId, snapshotTS)
			if _, err := writer.WriteString(response); err != nil {
				logger.Logger.Error().Err(err).Msg("发送FULLRESYNC失败")
				return proto.NewError("ERR failed to send FULLRESYNC")
			}
		}

		rdbHeader := fmt.Sprintf("$%d\r\n", len(rdbData))
		if _, err := writer.WriteString(rdbHeader); err != nil {
			logger.Logger.Error().Err(err).Msg("发送RDB header失败")
			return proto.NewError("ERR failed to send RDB header")
		}

		if _, err := writer.Write(rdbData); err != nil {
			logger.Logger.Error().Err(err).Msg("发送RDB数据失败")
			return proto.NewError("ERR failed to send RDB data")
		}

		if _, err := writer.WriteString("\r\n"); err != nil {
			logger.Logger.Error().Err(err).Msg("发送RDB尾部失败")
			return proto.NewError("ERR failed to send RDB trailer")
		}

		if err := writer.Flush(); err != nil {
			logger.Logger.Error().Err(err).Msg("刷新writer失败")
			return proto.NewError("ERR failed to flush writer")
		}

		// CatchUp 覆盖发送期间落下的写入（ts 域——S2 backlog retirement）。
		slaveConn := replication.NewSlaveConnection(conn)
		h.Replication.AddSlave(slaveConn)
		if err := h.Replication.CatchUpAndEnableSlaveTS(slaveConn, snapshotTS); err != nil {
			logger.Logger.Error().Err(err).Msg("FULLRESYNC slave catch-up failed")
			h.Replication.RemoveSlave(slaveConn.ID)
			return nil
		}

		currentTS, _ := h.Db.ReplLogCurrentTS()
		logger.Logger.Info().
			Str("slave_addr", remoteAddr).
			Str("repl_id", result.ReplId).
			Uint64("snapshot_ts", snapshotTS).
			Uint64("current_ts", currentTS).
			Int("rdb_size", len(rdbData)).
			Uint64("repllog_range", currentTS-snapshotTS).
			Msg("发送FULLRESYNC, RDB和REPLLOG增量到从节点")

		// 启动goroutine处理从节点的复制连接（接收REPLCONF ACK等）
		h.wg.Go(func() { h.handleSlaveReplicationConnection(h.Ctx, slaveConn) })

		// 返回复制接管信号，主handler不会关闭连接
		return ReplicationTakeoverSignal{}
	}
	return h.handlePSyncContinue(
		writer,
		conn,
		remoteAddr,
		result,
	)
}

// handleSlaveReplicationConnection 处理从节点的复制连接
// 这个goroutine负责从节点连接的生命周期：
// 1. 接收 REPLCONF ACK 命令（从节点确认已接收的命令偏移量）
// 2. 保持连接打开，直到从节点断开
// 3. 负责关闭连接
func (h *Handler) handleSlaveReplicationConnection(ctx context.Context, slave *replication.SlaveConnection) {
	defer func() {
		if r := recover(); r != nil {
			logger.Logger.Error().
				Str("slave_id", slave.ID).
				Str("slave_addr", slave.Addr).
				Interface("panic", r).
				Str("stack", string(debug.Stack())).
				Msg("recovered panic in handleSlaveReplicationConnection")
			_ = slave.Close()
		}
	}()
	if ctx == nil {
		ctx = h.Ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}

	defer func() {
		// 关闭连接
		if err := slave.Close(); err != nil {
			logger.Logger.Debug().
				Str("slave_id", slave.ID).
				Err(err).
				Msg("关闭从节点连接失败")
		}
		// 连接关闭时移除从节点
		h.Replication.RemoveSlave(slave.ID)
		logger.Logger.Info().
			Str("slave_id", slave.ID).
			Str("slave_addr", slave.Addr).
			Msg("从节点连接已关闭")
	}()

	logger.Logger.Info().
		Str("slave_id", slave.ID).
		Str("slave_addr", slave.Addr).
		Msg("开始处理从节点复制连接")

	// 持续接收从节点的命令（主要是REPLCONF ACK）
	for {
		select {
		case <-ctx.Done():
			logger.Logger.Debug().
				Str("slave_id", slave.ID).
				Msg("取消从节点复制连接")
			return
		default:
		}

		req, err := proto.ReadRESP(slave.Reader)
		if err != nil {
			logger.Logger.Debug().
				Str("slave_id", slave.ID).
				Err(err).
				Msg("读取从节点命令失败")
			return
		}

		// 解析命令
		if len(req.Args) == 0 {
			continue
		}

		cmd := strings.ToUpper(string(req.Args[0]))
		logger.Logger.Debug().
			Str("slave_id", slave.ID).
			Str("cmd", cmd).
			Msg("收到从节点命令")

		// 处理 REPLCONF ACK 命令
		if cmd == "REPLCONF" && len(req.Args) >= 3 {
			if strings.EqualFold(string(req.Args[1]), "ACK") {
				// 解析偏移量
				offset, err := strconv.ParseInt(string(req.Args[2]), 10, 64)
				if err != nil {
					logger.Logger.Warn().
						Str("slave_id", slave.ID).
						Str("raw", string(req.Args[2])).
						Err(err).
						Msg("从节点 ACK 偏移量解析失败")
					continue
				}
				slave.UpdateReplAck(offset)
				h.Replication.UpdateSlaveAckOffset(slave.ID, offset)
				// S2 ACK-ts 双轨（向后兼容 len 判定）：第 4 参为从侧 lastAppliedTS
				// （applied 语义——排水判据 D2 的数据源）。
				if len(req.Args) >= 4 {
					if ackTS, tsErr := strconv.ParseUint(string(req.Args[3]), 10, 64); tsErr == nil {
						slave.UpdateReplAckTS(ackTS)
						h.Replication.UpdateSlaveAckTS(slave.ID, ackTS)
					}
				}
				continue
			}
		}

		// 处理 REPLCONF GETACK * — 从节点周期性查询主节点 offset，
		// 用于检测"命令已入 backlog 但投递静默中断"的尾巴缺口
		// （docs/plans/TODO.md §1c：dw 回归偶发 1 元素亏空，两个丢弃
		// 计数器均为 0 时仍可能发生）。回复与从节点 ACK 同构的
		// RESP 数组命令，使从节点 readCommandLoop 能直接解析。
		if cmd == "REPLCONF" && len(req.Args) >= 2 &&
			strings.EqualFold(string(req.Args[1]), "GETACK") {
			// ts 域（feed-only——S2 backlog 退役）：offset 字段随环移除恒 0，
			// ts 携带主侧 currentTS。
			currentTS, _ := h.Replication.CurrentTS()
			ackResp := replication.EncodeReplconfAck(0, currentTS)
			if err := slave.WriteAndFlush([]byte(ackResp)); err != nil {
				logger.Logger.Debug().
					Str("slave_id", slave.ID).
					Err(err).
					Msg("回复 GETACK 失败")
				return
			}
			continue
		}

		// 其他命令（理论上不应该有）
		logger.Logger.Warn().
			Str("slave_id", slave.ID).
			Str("cmd", cmd).
			Msg("从节点发送了未知命令")
	}
}

func (h *Handler) handlePSyncContinue(
	writer *bufio.Writer,
	conn net.Conn,
	remoteAddr string,
	result *replication.PSyncResult,
) proto.RESP {
	// 发送CONTINUE响应
	response := fmt.Sprintf("+CONTINUE %s\r\n", result.ReplId)
	if _, err := writer.WriteString(response); err != nil {
		logger.Logger.Error().Err(err).Msg("发送CONTINUE失败")
		return proto.NewError("ERR failed to send CONTINUE")
	}
	if err := writer.Flush(); err != nil {
		logger.Logger.Error().Err(err).Msg("刷新CONTINUE writer失败")
		return proto.NewError("ERR failed to flush CONTINUE")
	}

	// 创建从节点连接（Ready=false 直到 catch-up 完成）
	slaveConn := replication.NewSlaveConnection(conn)

	// ts 域 catch-up（feed-only——S2 backlog 退役）：CatchUpAndEnableSlaveTS
	// 从 result.TS+1 起经 FeedSlave 补发 REPLLOG gap（log 键值源零对齐），
	// 同步完成后翻 Ready。
	h.Replication.AddSlave(slaveConn)
	if err := h.Replication.CatchUpAndEnableSlaveTS(slaveConn, result.TS); err != nil {
		logger.Logger.Error().Err(err).
			Uint64("resume_ts", result.TS).
			Msg("CONTINUE ts 域 catch-up 失败")
		h.Replication.RemoveSlave(slaveConn.ID)
		return nil
	}
	logger.Logger.Info().
		Str("slave_addr", remoteAddr).
		Str("repl_id", result.ReplId).
		Uint64("resume_ts", result.TS).
		Msg("发送CONTINUE和ts域增量到从节点")

	// 启动goroutine处理从节点的复制连接
	h.wg.Go(func() { h.handleSlaveReplicationConnection(h.Ctx, slaveConn) })

	// 返回复制接管信号
	return ReplicationTakeoverSignal{}

}
