package integration

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/zeebo/assert"
)

// TestMaxmemoryClientsEvictionIntegration 用真实 TCP 客户端验证端到端驱逐：
// 大缓冲 MULTI 排队客户端被关闭，普通客户端存活，evicted_clients 递增。
func TestMaxmemoryClientsEvictionIntegration(t *testing.T) {
	isolated := StartIsolatedServer(t)
	ctx := t.Context()
	admin := isolated.Client

	defer func() {
		_ = admin.Do(ctx, "CONFIG", "SET", "maxmemory-clients", "0").Err()
	}()

	big, err := net.DialTimeout("tcp", isolated.Addr, 5*time.Second)
	assert.NoError(t, err)
	defer big.Close()
	small, err := net.DialTimeout("tcp", isolated.Addr, 5*time.Second)
	assert.NoError(t, err)
	defer small.Close()

	queueMulti := func(conn net.Conn, count int) {
		b := &strings.Builder{}
		fmt.Fprintf(b, "*1\r\n$5\r\nMULTI\r\n")
		val := strings.Repeat("v", 10240)
		for i := range count {
			fmt.Fprintf(b, "*3\r\n$3\r\nSET\r\n$9\r\nmmcq:%04d\r\n$%d\r\n%s\r\n", i, len(val), val)
		}
		_, err = conn.Write([]byte(b.String()))
		assert.NoError(t, err)
	}
	queueMulti(big, 25)  // ≈256KB + 每连接底噪
	queueMulti(small, 2) // ≈20KB
	time.Sleep(50 * time.Millisecond)

	// 200KiB 上限：只有 big 超过限额，被驱逐。
	assert.NoError(t, admin.Do(ctx, "CONFIG", "SET", "maxmemory-clients", "200kb").Err())
	ok := testutil.Poll(ctx, 3*time.Second, func() bool {
		v, err := admin.Do(ctx, "INFO", "stats").Text()
		return err == nil && strings.Contains(v, "evicted_clients:1")
	})
	assert.True(t, ok)

	// big 连接被服务端关闭：先排空已生成的 MULTI/QUEUED 响应（Go Close 语义是
	// FIN 而非 RST，已写出的缓冲数据会先送达），再读应得到 EOF。
	bigR := bufio.NewReader(big)
	drained := 0
	for {
		_ = big.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		_, err = bigR.ReadString('\n')
		if err != nil {
			break
		}
		drained++
		if drained > 64 {
			t.Fatal("big connection kept producing responses instead of closing")
		}
	}
	assert.True(t, errors.Is(err, io.EOF) || strings.Contains(err.Error(), "closed"))

	// 关闭 big 后，small 仍正常服务。
	// small 先前的 MULTI/QUEUED 响应可能尚未读取：先排空（固定短超时），
	// 再发 PING，并读到真正的 PONG 为止。
	smallR := bufio.NewReader(small)
	for {
		_ = small.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		_, err = smallR.ReadString(byte(10))
		if err != nil {
			var ne net.Error
			assert.True(t, errors.As(err, &ne) && ne.Timeout())
			break
		}
	}
	// small 仍在 MULTI 内（PING 在事务中不被允许），先 DISCARD 退出。
	_, err = small.Write([]byte("*1\r\n$7\r\nDISCARD\r\n"))
	assert.NoError(t, err)
	for {
		_ = small.SetReadDeadline(time.Now().Add(2 * time.Second))
		line, rerr := smallR.ReadString(byte(10))
		assert.NoError(t, rerr)
		if strings.Contains(line, "+OK") {
			break
		}
	}
	_, err = small.Write([]byte("*1\r\n$4\r\nPING\r\n"))
	assert.NoError(t, err)
	for {
		_ = small.SetReadDeadline(time.Now().Add(2 * time.Second))
		line, rerr := smallR.ReadString(byte(10))
		assert.NoError(t, rerr)
		if strings.Contains(line, "+PONG") {
			break
		}
	}

	// 关闭上限后恢复无驱逐。
	assert.NoError(t, admin.Do(ctx, "CONFIG", "SET", "maxmemory-clients", "0").Err())
	v, err := admin.Do(ctx, "INFO", "memory").Text()
	assert.NoError(t, err)
	assert.True(t, strings.Contains(v, "mem_clients_normal:"))
	assert.True(t, strings.Contains(v, "mem_clients_slaves:0"))
}
