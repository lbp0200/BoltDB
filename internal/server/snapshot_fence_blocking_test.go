package server

import (
	"bufio"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/zeebo/assert"
)

func writeRESPCommand(t *testing.T, conn net.Conn, args ...string) {
	t.Helper()
	cmdArgs := make([][]byte, len(args))
	for i, arg := range args {
		cmdArgs[i] = []byte(arg)
	}
	if err := proto.WriteRESP(conn, &proto.Array{Args: cmdArgs}); err != nil {
		t.Fatalf("write command %v: %v", args, err)
	}
}

func setReadDeadline(t *testing.T, conn net.Conn, timeout time.Duration, what string) {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatalf("%s: set deadline: %v", what, err)
	}
}

func readLineWithDeadline(t *testing.T, conn net.Conn, timeout time.Duration, what string) (string, error) {
	t.Helper()
	setReadDeadline(t, conn, timeout, what)
	line, err := bufio.NewReader(conn).ReadString('\n')
	return strings.TrimRight(line, "\r\n"), err
}

// TestSnapshotFencePausesWhileBlockingWait 验证阻塞命令等待期间不持有
// SnapshotMuRLock：否则 SAVE/BGSAVE/FULLRESYNC 的写栅栏会被一个 BLPOP 0
// 永久阻塞，并让后续所有写命令排队死锁（提交 1362b6a 的 BGSAVE 写栅栏暴露）。
func TestSnapshotFencePausesWhileBlockingWait(t *testing.T) {
	t.Parallel()
	h, _ := setupTestHandler(t)
	backupDir := filepath.Join(t.TempDir(), "backup")
	h.Backup = backup.NewBackupManager(h.Db, backupDir)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	go func() { _ = h.ServeTCP(listener) }()
	t.Cleanup(func() {
		_ = listener.Close()
		h.Shutdown()
		h.Backup.Wait()
		_ = h.Db.Close()
	})

	// 客户端 1：发出 BLPOP 0（永久阻塞）并保持连接，不读取响应。
	blocked, err := net.Dial("tcp", listener.Addr().String())
	assert.NoError(t, err)
	t.Cleanup(func() { _ = blocked.Close() })
	writeRESPCommand(t, blocked, "BLPOP", "wait:list", "0")
	ok := testutil.Poll(t.Context(), 2*time.Second, func() bool {
		return h.Db.GetBlockedClientCount() >= 1
	})
	assert.True(t, ok)

	// 客户端 2：BLPOP 停在等待中时执行 SAVE；写栅栏不得被阻塞的读锁卡死。
	saver, err := net.Dial("tcp", listener.Addr().String())
	assert.NoError(t, err)
	t.Cleanup(func() { _ = saver.Close() })
	writeRESPCommand(t, saver, "SAVE")
	line, err := readLineWithDeadline(t, saver, 3*time.Second, "SAVE while BLPOP parked")
	if err != nil {
		t.Fatalf("SAVE blocked behind parked BLPOP: %v", err)
	}
	assert.Equal(t, "+OK", line)

	// 等待期间其他写命令也不得被排队死锁。
	writer, err := net.Dial("tcp", listener.Addr().String())
	assert.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	writeRESPCommand(t, writer, "LPUSH", "wait:list", "payload")
	line, err = readLineWithDeadline(t, writer, 3*time.Second, "LPUSH while BLPOP parked")
	assert.NoError(t, err)
	assert.Equal(t, ":1", line)

	// 唤醒后 BLPOP 仍能正常完成弹出并返回元素。
	setReadDeadline(t, blocked, 3*time.Second, "BLPOP wake")
	arr, err := proto.ReadRESP(bufio.NewReader(blocked))
	assert.NoError(t, err)
	if arr == nil || len(arr.Args) != 2 {
		t.Fatalf("BLPOP wake response = %#v", arr)
	}
	assert.Equal(t, "wait:list", string(arr.Args[0]))
	assert.Equal(t, "payload", string(arr.Args[1]))
}
