package server

import (
	"bufio"
	"context"
	"net"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// runTrackingLoop 是 tracking 接收方连接的命令+推送混合循环（与 pubsub 同范式：
// 独立 reader goroutine + select 消费失效队列）。只有本连接是失效接收方
// （RESP3 且 tracking 开启，或作为 REDIRECT 目标）时才进入；无 tracking 的
// 连接走原 readCommandBatch 快路径，零改动。
func (h *Handler) runTrackingLoop(
	ctx context.Context,
	conn net.Conn,
	reader *bufio.Reader,
	writer *bufio.Writer,
	state *connState,
	remoteAddr string,
) (replicationOwned bool) {
	if ctx == nil {
		ctx = h.Ctx
	}
	commandReader := startConnectionCommandReader(reader, remoteAddr, "tracking")
	defer commandReader.close()
	cmdCh := commandReader.commands
	errCh := commandReader.errors

	for {
		select {
		case <-ctx.Done():
			return

		case push := <-state.trackingOut:
			if err := proto.WriteRESP(writer, push); err != nil {
				logWriteResponseError(err, remoteAddr)
				return
			}
			if err := writer.Flush(); err != nil {
				logWriteResponseError(err, remoteAddr)
				return
			}

		case err := <-errCh:
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Err(err).Msg("tracking 读取结束")
			return

		case req := <-cmdCh:
			if len(req.Args) == 0 {
				continue
			}
			opts := processRequestOptions{
				Req:        req,
				Reader:     reader,
				RemoteAddr: remoteAddr,
				Writer:     writer,
				Conn:       conn,
				State:      state,
			}
			resp := h.processRequest(opts)
			if resp == nil {
				return
			}
			if _, isTakeover := resp.(ReplicationTakeoverSignal); isTakeover {
				replicationOwned = true
				return
			}
			// 命令响应写出（复用主循环的 NoReplySignal/MultiResponse/REPLY OFF 语义）。
			// 注意：TRACKING OFF 不得退出本循环——本循环已持有独立 reader goroutine，
			// 返回主循环会让孤儿 reader 与主循环同时抢读同一 bufio.Reader，吞掉后续命令。
			// 因此 OFF 后继续由本循环处理命令；Pub/Sub/MONITOR 也只接管事件处理，
			// 复用下面的 cmdCh/errCh，不能再启动第二个 reader。
			_, ok := h.writeCommandResponses(state, writer, remoteAddr, []proto.RESP{resp})
			if !ok {
				return
			}
			if state.closingFlag.Load() {
				return
			}
			state.mu.Lock()
			subscriber := state.subscriber
			monitoring := state.monitoring
			state.mu.Unlock()
			if subscriber != nil {
				h.runPubSubLoop(ctx, runPubSubLoopOptions{
					Conn:       conn,
					Reader:     reader,
					Writer:     writer,
					State:      state,
					RemoteAddr: remoteAddr,
					Commands:   cmdCh,
					ReadErrors: errCh,
					Tracking:   state.trackingOut,
				})
				return
			}
			if monitoring {
				h.runMonitorLoopWithOptions(runMonitorLoopOptions{
					Conn:       conn,
					Reader:     reader,
					Writer:     writer,
					State:      state,
					RemoteAddr: remoteAddr,
					Commands:   cmdCh,
					ReadErrors: errCh,
					Tracking:   state.trackingOut,
				})
				return
			}
		}
	}
}

// trackingIsReceiver 报告本连接是否是失效接收方（需要进入 tracking loop）。
// RESP3 + tracking ON（无 REDIRECT 或 REDIRECT 到自己）→ 本连接收 push；
// 其他连接的 REDIRECT 目标也收 push（由 registry 投递到本连接的 out）。
func trackingIsReceiver(state *connState) bool {
	if state == nil || state.respVersion != 3 {
		return false
	}
	if state.tracking.Load() && state.trackingRedirect.Load() == 0 {
		return true
	}
	return state.trackingTargetOf.Load()
}
