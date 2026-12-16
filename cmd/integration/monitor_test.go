package integration

import (
	"net"
	"strings"
	"testing"
	"time"
)

func TestMONITOR(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)
	ctx := t.Context()

	// 使用原始 TCP 连接作为 MONITOR 客户端
	monConn, err := net.Dial("tcp", sharedListener.Addr().String())
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer monConn.Close()
	monConn.SetDeadline(time.Now().Add(5 * time.Second))

	// 发送 MONITOR
	_, err = monConn.Write([]byte("*1\r\n$7\r\nMONITOR\r\n"))
	if err != nil {
		t.Fatalf("failed to write MONITOR: %v", err)
	}

	// 读取 +OK\r\n
	buf := make([]byte, 5)
	_, err = monConn.Read(buf)
	if err != nil {
		t.Fatalf("failed to read OK: %v", err)
	}
	if string(buf) != "+OK\r\n" {
		t.Fatalf("expected +OK\\r\\n, got %q", string(buf))
	}

	// 通过 go-redis 发送 SET 命令
	err = sharedClient.Set(
		ctx,
		"mon_test_key",
		"mon_test_val",
		0,
	).Err()
	if err != nil {
		t.Fatalf("SET failed: %v", err)
	}

	// 读取 MONITOR 输出
	monBuf := make([]byte, 1024)
	n, err := monConn.Read(monBuf)
	if err != nil {
		t.Fatalf("failed to read monitor output: %v", err)
	}
	monLine := string(monBuf[:n])
	t.Logf("monitor line: %s", monLine)

	// 验证 MONITOR 行包含 SET 命令
	if !strings.Contains(monLine, "\"SET\"") || !strings.Contains(monLine, "\"mon_test_key\"") {
		t.Errorf("monitor line should contain SET command, got: %s", monLine)
	}

	// 测试 QUIT
	_, err = monConn.Write([]byte("*1\r\n$4\r\nQUIT\r\n"))
	if err != nil {
		t.Fatalf("failed to write QUIT: %v", err)
	}
	quitBuf := make([]byte, 5)
	_, err = monConn.Read(quitBuf)
	if err != nil {
		t.Fatalf("failed to read QUIT response: %v", err)
	}
	if string(quitBuf) != "+OK\r\n" {
		t.Fatalf("expected +OK\\r\\n for QUIT, got %q", string(quitBuf))
	}

	// 清理测试 key
	sharedClient.Del(ctx, "mon_test_key")
}
