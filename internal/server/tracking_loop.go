package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"runtime/debug"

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
) {
	if ctx == nil {
		ctx = h.Ctx
	}
	cmdCh := make(chan *proto.Array, 16)
	errCh := make(chan error, 1)
	done := make(chan struct{})
	defer close(done)

	go func() {
		defer func() {
			if r := recover(); r != nil {
				logger.Logger.Error().
					Str("remote_addr", remoteAddr).
					Interface("panic", r).
					Str("stack", string(debug.Stack())).
					Msg("recovered panic in tracking reader")
				select {
				case errCh <- fmt.Errorf("panic recovered: %v", r):
				case <-done:
				}
			}
		}()
		for {
			req, err := proto.ReadRESP(reader)
			if err != nil {
				select {
				case errCh <- err:
				case <-done:
				}
				return
			}
			select {
			case cmdCh <- req:
			case <-done:
				return
			}
		}
	}()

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
				return
			}
			// 本批命令响应 + 期间积累的失效 push 一起写出（顺序：命令响应在前）。
			if err := proto.WriteRESP(writer, resp); err != nil {
				logWriteResponseError(err, remoteAddr)
				return
			}
			// TRACKING OFF / 进入 pubsub / monitor 后退出本循环（交还主循环处理）。
			if !state.tracking.Load() || state.subscriber != nil || state.monitoring {
				if err := writer.Flush(); err != nil {
					logWriteResponseError(err, remoteAddr)
				}
				return
			}
			if err := writer.Flush(); err != nil {
				logWriteResponseError(err, remoteAddr)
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
