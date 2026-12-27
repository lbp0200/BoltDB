package server

import (
	"bufio"
	"fmt"
	"runtime/debug"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// connectionCommandReader 是一条连接上唯一的异步命令读取流。创建者拥有
// done 并负责 Close；切换 tracking/Pub/Sub/MONITOR 事件循环时只传递只读
// channel，不能再基于同一个 bufio.Reader 创建第二个 reader。
type connectionCommandReader struct {
	commands <-chan *proto.Array
	errors   <-chan error
	done     chan struct{}
}

func startConnectionCommandReader(
	reader *bufio.Reader,
	remoteAddr string,
	loopName string,
) *connectionCommandReader {
	cmdCh := make(chan *proto.Array, 16)
	errCh := make(chan error, 1)
	r := &connectionCommandReader{
		commands: cmdCh,
		errors:   errCh,
		done:     make(chan struct{}),
	}

	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.Logger.Error().
					Str("remote_addr", remoteAddr).
					Str("loop", loopName).
					Interface("panic", recovered).
					Str("stack", string(debug.Stack())).
					Msg("recovered panic in connection command reader")
				select {
				case errCh <- fmt.Errorf("panic recovered: %v", recovered):
				case <-r.done:
				}
			}
		}()
		for {
			req, err := proto.ReadRESP(reader)
			if err != nil {
				select {
				case errCh <- err:
				case <-r.done:
				}
				return
			}
			select {
			case cmdCh <- req:
			case <-r.done:
				return
			}
		}
	}()
	return r
}

func (r *connectionCommandReader) close() {
	close(r.done)
}
