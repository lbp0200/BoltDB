package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// runPubSubLoopOptions holds parameters for runPubSubLoop.
type runPubSubLoopOptions struct {
	Conn       net.Conn
	Reader     *bufio.Reader
	Writer     *bufio.Writer
	State      *connState
	RemoteAddr string
	// Commands/ReadErrors 非空时复用调用方已有的唯一 reader；Tracking 让
	// Pub/Sub 事件循环继续投递同一连接的 CLIENT TRACKING invalidate。
	Commands   <-chan *proto.Array
	ReadErrors <-chan error
	Tracking   <-chan *proto.Push
}

func (h *Handler) runPubSubLoop(ctx context.Context, opts runPubSubLoopOptions) {
	reader := opts.Reader
	writer := opts.Writer
	state := opts.State
	remoteAddr := opts.RemoteAddr
	subscriber := state.subscriber
	if subscriber == nil {
		return
	}
	if ctx == nil {
		ctx = h.Ctx
	}

	logger.Logger.Debug().Str("remote_addr", remoteAddr).Msg("进入 PubSub 模式")

	if opts.Commands == nil {
		commandReader := startConnectionCommandReader(reader, remoteAddr, "pubsub")
		defer commandReader.close()
		opts.Commands = commandReader.commands
		opts.ReadErrors = commandReader.errors
	}

	flushTicker := time.NewTicker(100 * time.Millisecond)
	defer flushTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Msg("pubsub loop cancelled by context")
			return

		case msg, ok := <-subscriber.MessageCh:
			if !ok {
				return
			}
			resp := buildPubSubPush(msg, state.respVersion)
			if err := proto.WriteRESP(writer, resp); err != nil {
				return
			}

		case push := <-opts.Tracking:
			if err := proto.WriteRESP(writer, push); err != nil {
				return
			}
			if err := writer.Flush(); err != nil {
				return
			}

		case req := <-opts.Commands:
			// PubSub 模式下的命令同样计入可观测性（与主 dispatch 路径一致）
			start := time.Now()
			if len(req.Args) > 0 {
				cmd := strings.ToUpper(string(req.Args[0]))
				h.recordOps()
				h.incrementCmdCounter(cmd)
			}
			resp := h.processPubSubCommand(state, req, remoteAddr)
			// SLOWLOG：与主路径一致，慢于阈值则入环（SLOWLOG 自身不进日志由上游过滤）
			if len(req.Args) > 0 {
				cmd := strings.ToUpper(string(req.Args[0]))
				if cmd != "SLOWLOG" {
					h.maybeSlowlog(maybeSlowlogOptions{
						Start:      start,
						State:      state,
						Cmd:        "",
						Args:       req.Args,
						RemoteAddr: remoteAddr,
					})
				}
			}
			if !writePubSubCommandResponse(writer, resp) {
				return
			}

		case <-flushTicker.C:
			if n := writer.Buffered(); n > 0 {
				if err := writer.Flush(); err != nil {
					return
				}
				h.connsMu.Lock()
				m, tracked := h.conns[state]
				if tracked {
					m.outputBytes += int64(n)
				}
				h.connsMu.Unlock()
				if h.exceedsOutputBufferLimit(tracked, m.outputBytes) {
					logger.Logger.Warn().
						Str("remote_addr", remoteAddr).
						Int64("output_bytes", m.outputBytes).
						Int64("limit", h.OutputBufferLimit).
						Msg("客户端输出缓冲区超限，断开连接")
					return
				}
			}

		case err := <-opts.ReadErrors:
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Err(err).Msg("pubsub read error")
			return
		}
	}
}

func writePubSubCommandResponse(writer *bufio.Writer, resp proto.RESP) bool {
	switch r := resp.(type) {
	case *PubSubQuitSignal:
		_ = proto.WriteRESP(writer, proto.NewSimpleString("OK"))
		return false
	case *MultiResponse:
		for _, subResp := range r.Responses {
			if err := proto.WriteRESP(writer, subResp); err != nil {
				return false
			}
		}
	default:
		if err := proto.WriteRESP(writer, resp); err != nil {
			return false
		}
	}
	return true
}

// buildPubSubPush constructs a RESP push message from a store.Message.
// For RESP3 (respVersion == 3), uses Push type; for RESP2, uses Array.
func buildPubSubPush(msg *store.Message, respVersion int) proto.RESP {
	elems := make([]proto.RESP, 0, 4)
	if msg.Shard {
		elems = append(
			elems,
			proto.NewBulkString([]byte("smessage")),
			proto.NewBulkString([]byte(msg.Channel)),
			proto.NewBulkString(msg.Data),
		)
	} else if msg.Pattern != "" {
		elems = append(
			elems,
			proto.NewBulkString([]byte("pmessage")),
			proto.NewBulkString([]byte(msg.Pattern)),
			proto.NewBulkString([]byte(msg.Channel)),
			proto.NewBulkString(msg.Data),
		)
	} else {
		elems = append(
			elems,
			proto.NewBulkString([]byte("message")),
			proto.NewBulkString([]byte(msg.Channel)),
			proto.NewBulkString(msg.Data),
		)
	}
	if respVersion == 3 {
		return &proto.Push{Elems: elems}
	}
	return &proto.NestedArray{Elems: elems}
}

// makePushOrArray wraps elements in Push (RESP3) or NestedArray (RESP2)
func makePushOrArray(elems []proto.RESP, respVersion int) proto.RESP {
	if respVersion == 3 {
		return &proto.Push{Elems: elems}
	}
	return &proto.NestedArray{Elems: elems}
}

// processPubSubCommand handles commands received while a connection retains a
// subscriber (i.e. it has subscribed at least once and the connection lives in
// the pubsub loop).
//
// RESP3：Redis 不进入受限模式——订阅消息以 push 帧投递，普通命令照常执行
// （GET/SET/MULTI/CLIENT 等均可用），因此直接走完整分发。
// RESP2：仅在仍有活跃订阅（总数 > 0）时受限，只允许 (P|S)SUBSCRIBE /
// (P|S)UNSUBSCRIBE / PING / QUIT / RESET；退订到 0 后恢复普通命令处理。
func (h *Handler) processPubSubCommand(state *connState, req *proto.Array, remoteAddr string) proto.RESP {
	args := req.Args
	if len(args) == 0 {
		return proto.NewError("ERR no command")
	}
	cmd := strings.ToUpper(string(args[0]))

	state.mu.Lock()
	sub := state.subscriber
	state.mu.Unlock()
	subscribed := sub != nil && sub.TotalSubscriptions() > 0

	// 无活跃订阅 或 RESP3：走完整分发（含传播 / MONITOR）。
	if !subscribed || state.respVersion == 3 {
		return h.executePubSubNormal(state, cmd, req, remoteAddr)
	}

	if resp := h.authorizePubSubRestricted(state, cmd, args); resp != nil {
		return resp
	}

	switch cmd {
	case "SUBSCRIBE":
		return h.handleSUBSCRIBE(state, args[1:], remoteAddr)
	case "PSUBSCRIBE":
		return h.handlePSUBSCRIBE(state, args[1:], remoteAddr)
	case "SSUBSCRIBE":
		return h.handleSSUBSCRIBE(state, args[1:], remoteAddr)
	case "UNSUBSCRIBE":
		return h.handleUNSUBSCRIBE(state, args[1:], remoteAddr)
	case "PUNSUBSCRIBE":
		return h.handlePUNSUBSCRIBE(state, args[1:], remoteAddr)
	case "SUNSUBSCRIBE":
		return h.handleSUNSUBSCRIBE(state, args[1:], remoteAddr)
	case "PING":
		// RESP2 受限模式下 PING 回数组 [pong, arg-or-empty]。
		if len(args) > 2 {
			return proto.NewError("ERR wrong number of arguments for 'ping' command")
		}
		msg := []byte("")
		if len(args) == 2 {
			msg = args[1]
		}
		return &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte("pong")),
			proto.NewBulkString(msg),
		}}
	case "QUIT":
		return &PubSubQuitSignal{}
	case "RESET":
		return h.handleRESET(state, args[1:], remoteAddr)
	}

	if _, known := commandMap[cmd]; !known {
		// 未知命令走标准 unknown command 文案（非受限模式错误）。
		return validateQueueCommand(cmd, args[1:])
	}
	return proto.NewError("ERR Can't execute '" + pubsubContextCommandName(cmd, args) + "': " + pubsubContextSuffix)
}

// authorizePubSubRestricted 对 RESP2 受限 Pub/Sub 模式中的命令执行认证/ACL；
// 退订/QUIT/RESET 为清理路径不拦，其余命令（含 PUBLISH）先于上下文错误鉴权。
func (h *Handler) authorizePubSubRestricted(state *connState, cmd string, args [][]byte) proto.RESP {
	switch cmd {
	case "QUIT", "RESET", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE":
		return nil
	}
	if resp := h.checkAuthentication(state, cmd); resp != nil {
		return resp
	}
	return h.authorizeCommand(state, cmd, args[1:])
}

// executePubSubNormal 在订阅循环里执行普通命令（RESP3 全量 / RESP2 退订到 0 后）：
// 与 processRequest 一样处理写命令的 snapshot 读锁、复制传播与 MONITOR 广播。
func (h *Handler) executePubSubNormal(state *connState, cmd string, req *proto.Array, remoteAddr string) proto.RESP {
	args := req.Args
	// 与 processRequest 统一走 repl 策略门 + 快照栅栏：RESP3 订阅连接上的
	// 写/EXEC/CONFIG 不能绕过外部写读锁，否则并发 local-only 脚本作用域可能
	// 把这里的 REPLLOG 帧误抑制为 NOOP。
	replGate := h.beginRequestReplGate(cmd)
	admission := h.admitCommandMemory(cmd)
	if replGate != nil {
		replGate.afterAdmission()
		replGate.installFence(state)
		defer replGate.release()
	}
	resp := h.executeCommandWithAdmission(state, cmd, args[1:], remoteAddr, admission)
	h.propagateCommandResult(cmd, args, resp)
	if cmd != "MONITOR" {
		h.broadcastToMonitors(cmd, args[1:], remoteAddr)
	}
	return resp
}

// pubsubContextCommandName 生成受限模式错误里的命令名（小写；容器命令带子命令）。
func pubsubContextCommandName(cmd string, args [][]byte) string {
	name := strings.ToLower(cmd)
	switch cmd {
	case "CLIENT", "CONFIG", "PUBSUB", "CLUSTER", "COMMAND", "LATENCY",
		"MEMORY", "XINFO", "XGROUP", "OBJECT", "SCRIPT", "ACL", "FUNCTION", "SLOWLOG":
		if len(args) > 1 {
			name += "|" + strings.ToLower(string(args[1]))
		}
	}
	return name
}

func (h *Handler) registerMonitorClient(state *connState) {
	h.monitorMu.Lock()
	defer h.monitorMu.Unlock()
	if h.monitorClients == nil {
		h.monitorClients = make(map[*connState]chan []byte)
	}
	ch := make(chan []byte, 1024)
	state.monitorCh = ch
	if _, exists := h.monitorClients[state]; !exists {
		h.monitorCount.Add(1)
	}
	h.monitorClients[state] = ch
}

func (h *Handler) unregisterMonitorClient(state *connState) {
	h.monitorMu.Lock()
	defer h.monitorMu.Unlock()
	if ch, ok := h.monitorClients[state]; ok {
		close(ch)
		delete(h.monitorClients, state)
		h.monitorCount.Add(-1)
	}
}

func (h *Handler) broadcastToMonitors(cmd string, args [][]byte, remoteAddr string) {
	// 无 MONITOR 客户端时直接返回：避免每命令 formatMonitorMessage 的
	// fmt.Sprintf + strings.Builder 分配与 monitorMu 取锁。
	if h.monitorCount.Load() == 0 {
		return
	}
	msg := formatMonitorMessage(cmd, args, remoteAddr)
	h.monitorMu.Lock()
	defer h.monitorMu.Unlock()
	for _, ch := range h.monitorClients {
		select {
		case ch <- msg:
		default:
		}
	}
}

func formatMonitorMessage(cmd string, args [][]byte, remoteAddr string) []byte {
	now := time.Now()
	sec := now.Unix()
	usec := now.Nanosecond() / 1000
	timestamp := fmt.Sprintf("%d.%06d", sec, usec)
	redacted := redactArgs(cmd, args)

	var b strings.Builder
	b.WriteString("+")
	b.WriteString(timestamp)
	b.WriteString(" [0 ")
	b.WriteString(remoteAddr)
	b.WriteString("]")
	b.WriteString(" \"")
	b.WriteString(cmd)
	b.WriteString("\"")
	for _, arg := range redacted {
		b.WriteString(" \"")
		escaped := strings.ReplaceAll(string(arg), "\\", "\\\\")
		escaped = strings.ReplaceAll(escaped, "\"", "\\\"")
		b.WriteString(escaped)
		b.WriteString("\"")
	}
	b.WriteString("\r\n")
	return []byte(b.String())
}

type runMonitorLoopOptions struct {
	Conn       net.Conn
	Reader     *bufio.Reader
	Writer     *bufio.Writer
	State      *connState
	RemoteAddr string
	Commands   <-chan *proto.Array
	ReadErrors <-chan error
	Tracking   <-chan *proto.Push
}

func (h *Handler) runMonitorLoop(conn net.Conn, writer *bufio.Writer, state *connState, remoteAddr string) {
	h.runMonitorLoopWithOptions(runMonitorLoopOptions{
		Conn:       conn,
		Writer:     writer,
		State:      state,
		RemoteAddr: remoteAddr,
	})
}

func (h *Handler) runMonitorLoopWithOptions(opts runMonitorLoopOptions) {
	conn := opts.Conn
	writer := opts.Writer
	state := opts.State
	remoteAddr := opts.RemoteAddr
	ch := state.monitorCh
	if ch == nil {
		return
	}

	logger.Logger.Debug().Str("remote_addr", remoteAddr).Msg("进入 MONITOR 模式")

	// 先发送 OK 响应
	if err := writer.Flush(); err != nil {
		return
	}

	if opts.Commands == nil {
		reader := opts.Reader
		if reader == nil {
			reader = bufio.NewReader(conn)
		}
		commandReader := startConnectionCommandReader(reader, remoteAddr, "monitor")
		defer commandReader.close()
		opts.Commands = commandReader.commands
		opts.ReadErrors = commandReader.errors
	}

	flushTicker := time.NewTicker(100 * time.Millisecond)
	defer flushTicker.Stop()

	for {
		select {
		case <-state.ctx.Done():
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Msg("monitor loop cancelled by context")
			return

		case msg, ok := <-ch:
			if !ok {
				return
			}
			if _, err := writer.Write(msg); err != nil {
				return
			}

		case push := <-opts.Tracking:
			if err := proto.WriteRESP(writer, push); err != nil {
				return
			}
			if err := writer.Flush(); err != nil {
				return
			}

		case req := <-opts.Commands:
			start := time.Now()
			if len(req.Args) > 0 {
				cmd := strings.ToUpper(string(req.Args[0]))
				h.recordOps()
				h.incrementCmdCounter(cmd)
			}
			resp := h.processMonitorCommand(req, remoteAddr)
			if len(req.Args) > 0 {
				cmd := strings.ToUpper(string(req.Args[0]))
				if cmd != "SLOWLOG" {
					h.maybeSlowlog(maybeSlowlogOptions{
						Start:      start,
						State:      state,
						Cmd:        "",
						Args:       req.Args,
						RemoteAddr: remoteAddr,
					})
				}
			}
			if _, isQuit := resp.(*PubSubQuitSignal); isQuit {
				_ = proto.WriteRESP(writer, proto.NewSimpleString("OK"))
				_ = writer.Flush()
				return
			}
			if err := proto.WriteRESP(writer, resp); err != nil {
				return
			}

		case <-flushTicker.C:
			if n := writer.Buffered(); n > 0 {
				if err := writer.Flush(); err != nil {
					return
				}
				h.connsMu.Lock()
				m, tracked := h.conns[state]
				if tracked {
					m.outputBytes += int64(n)
				}
				h.connsMu.Unlock()
				if h.exceedsOutputBufferLimit(tracked, m.outputBytes) {
					logger.Logger.Warn().
						Str("remote_addr", remoteAddr).
						Int64("output_bytes", m.outputBytes).
						Int64("limit", h.OutputBufferLimit).
						Msg("客户端输出缓冲区超限，断开连接")
					return
				}
			}

		case err := <-opts.ReadErrors:
			logger.Logger.Debug().Str("remote_addr", remoteAddr).Err(err).Msg("monitor read error")
			return
		}
	}
}

func (h *Handler) processMonitorCommand(req *proto.Array, remoteAddr string) proto.RESP {
	args := req.Args
	if len(args) == 0 {
		return proto.NewError("ERR no command")
	}
	cmd := strings.ToUpper(string(args[0]))
	switch cmd {
	case "QUIT":
		return &PubSubQuitSignal{}
	case "PING":
		return proto.NewSimpleString("PONG")
	default:
		return proto.NewError("ERR only PING / QUIT allowed in this context")
	}
}
