package integration

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/store"
)

// TestReplicationAudit_LegacySyncWire verifies Redis legacy SYNC framing:
// the server sends an RDB bulk directly, without a +FULLRESYNC prefix.
func TestReplicationAudit_LegacySyncWire(t *testing.T) {
	// 先在 StartIsolatedServer 前注入 ReplicationManager：StartIsolatedServer 会立即
	// 启动监听 goroutine，若先启动再写 Handler.Replication，会与连接 goroutine
	// 的 installReplicationApplyObserver() 并发读写产生 DATA RACE。
	srv := StartIsolatedServerWithOptions(t, IsolatedServerOptions{
		NewReplicationManager: func(db *store.BotreonStore) *replication.ReplicationManager {
			return replication.NewReplicationManager(db)
		},
	})

	conn, err := net.DialTimeout("tcp", srv.Addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	if _, err := fmt.Fprint(conn, "*1\r\n$4\r\nSYNC\r\n"); err != nil {
		t.Fatalf("write SYNC: %v", err)
	}

	reader := bufio.NewReader(conn)
	header, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read SYNC header: %v", err)
	}
	if !strings.HasPrefix(header, "$") {
		t.Fatalf("SYNC must start with RDB bulk, got %q", header)
	}
	size, err := strconv.Atoi(strings.TrimSpace(header[1:]))
	if err != nil || size < 0 {
		t.Fatalf("invalid RDB bulk header %q (err=%v)", header, err)
	}
	payload := make([]byte, size+2)
	if _, err := io.ReadFull(reader, payload); err != nil {
		t.Fatalf("read RDB payload: %v", err)
	}
	if !strings.HasPrefix(string(payload), "REDIS") {
		t.Fatalf("SYNC payload is not RDB: %q", payload[:min(len(payload), 16)])
	}
	if string(payload[size:]) != "\r\n" {
		t.Fatalf("SYNC RDB missing CRLF trailer: %q", payload[size:])
	}
}

func TestReplicationAudit_RoleWireShape(t *testing.T) {
	srv := StartIsolatedServer(t)
	result, err := srv.Client.Do(t.Context(), "ROLE").Result()
	if err != nil {
		t.Fatalf("ROLE: %v", err)
	}
	arr, ok := result.([]any)
	if !ok || len(arr) != 3 {
		t.Fatalf("ROLE wire shape = %#v, want 3-element array", result)
	}
	if arr[0] != "master" {
		t.Fatalf("ROLE[0] = %v, want master", arr[0])
	}
	if _, ok := arr[1].(int64); !ok {
		t.Fatalf("ROLE offset type = %T, want integer", arr[1])
	}
	if replicas, ok := arr[2].([]any); !ok || len(replicas) != 0 {
		t.Fatalf("ROLE replicas = %#v, want empty array", arr[2])
	}
}

func TestReplicationAudit_ReplicaOfPortZeroAndRestore(t *testing.T) {
	// 同上：启动监听前构造复制管理器，避免与连接 observer 安装并发读写。
	srv := StartIsolatedServerWithOptions(t, IsolatedServerOptions{
		NewReplicationManager: func(db *store.BotreonStore) *replication.ReplicationManager {
			return replication.NewReplicationManager(db)
		},
	})
	ctx := t.Context()
	if err := srv.Client.Do(ctx, "REPLICAOF", "127.0.0.1", "0").Err(); err != nil {
		t.Fatalf("REPLICAOF port zero: %v", err)
	}
	role, err := srv.Client.Do(ctx, "ROLE").Result()
	if err != nil {
		t.Fatalf("ROLE after REPLICAOF: %v", err)
	}
	arr, ok := role.([]any)
	if !ok || len(arr) != 5 || arr[0] != "slave" {
		t.Fatalf("ROLE after REPLICAOF port zero = %#v", role)
	}
	if arr[3] != "connect" && arr[3] != "connecting" {
		t.Fatalf("ROLE link state = %v, want connect/connecting", arr[3])
	}
	if err := srv.Client.Do(ctx, "REPLICAOF", "NO", "ONE").Err(); err != nil {
		t.Fatalf("REPLICAOF NO ONE: %v", err)
	}
	role, err = srv.Client.Do(ctx, "ROLE").Result()
	if err != nil {
		t.Fatalf("ROLE after restore: %v", err)
	}
	arr, ok = role.([]any)
	if !ok || len(arr) != 3 || arr[0] != "master" {
		t.Fatalf("ROLE after restore = %#v", role)
	}
}
