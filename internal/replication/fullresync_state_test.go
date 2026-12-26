package replication

import (
	"bufio"
	"fmt"
	"net"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// startFakeFullResyncMaster 启动一个只完成握手 + FULLRESYNC 响应的假主节点：
// 4 步握手均回 +OK，PSYNC 回 `+FULLRESYNC replid 0 <ts>` + RDB bulk；写出
// declaredLen 声明的负载（可短于声明以制造读取失败）后立即关闭连接。
func startFakeFullResyncMaster(t *testing.T, ts uint64, rdbPayload []byte, declaredLen int) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		for range 4 {
			if _, err := proto.ReadRESP(br); err != nil {
				return
			}
			if _, err := conn.Write([]byte("+OK\r\n")); err != nil {
				return
			}
		}
		if _, err := proto.ReadRESP(br); err != nil {
			return
		}
		header := fmt.Sprintf("+FULLRESYNC replid 0 %d\r\n$%d\r\n", ts, declaredLen)
		if _, err := conn.Write([]byte(header)); err != nil {
			return
		}
		if len(rdbPayload) > 0 {
			_, _ = conn.Write(rdbPayload)
		}
		_, _ = conn.Write([]byte("\r\n"))
	}()
	return ln.Addr().String()
}

// TestFullResyncStateNotAppliedBeforeRDBLoad 验证：FULLRESYNC 响应头解析后，
// 在 RDB 真正加载成功之前不得推进 lastAppliedTS/复制身份——否则 RDB 读取或
// 加载失败重连时，从侧会用未加载快照的 ts 续传（CONTINUE），漏掉整份快照数据。
func TestFullResyncStateNotAppliedBeforeRDBLoad(t *testing.T) {
	s := setupTestStore(t)
	rm := NewReplicationManager(s)
	defer rm.Stop()

	addr := startFakeFullResyncMaster(t, 42, []byte("partial-rdb"), 4096)
	sr := NewSlaveReconnector(rm, s, addr)
	sr.lastReplId = "oldrepl"
	sr.lastOffset.Store(7)
	sr.lastAppliedTS.Store(3)

	err := sr.tryReplicate()
	assert.Error(t, err)
	assert.Equal(t, "oldrepl", sr.lastReplId)
	assert.Equal(t, int64(7), sr.lastOffset.Load())
	assert.Equal(t, uint64(3), sr.lastAppliedTS.Load())
}

// TestFullResyncStateAppliedAfterRDBLoad 验证 RDB 加载成功后复制身份与
// applied 水位才提交，且快照数据已可用。
func TestFullResyncStateAppliedAfterRDBLoad(t *testing.T) {
	src := setupTestStore(t)
	assert.NoError(t, src.Set("snap:key", "value"))
	rdb, err := GenerateRDB(src)
	assert.NoError(t, err)
	assert.True(t, len(rdb) > 0)

	s := setupTestStore(t)
	rm := NewReplicationManager(s)
	defer rm.Stop()

	addr := startFakeFullResyncMaster(t, 7, rdb, len(rdb))
	sr := NewSlaveReconnector(rm, s, addr)
	err = sr.tryReplicate()
	assert.Error(t, err) // 假主在 RDB 后关闭连接，读循环以 EOF 退出
	assert.Equal(t, "replid", sr.lastReplId)
	assert.Equal(t, int64(0), sr.lastOffset.Load())
	assert.Equal(t, uint64(7), sr.lastAppliedTS.Load())
	val, getErr := s.Get("snap:key")
	assert.NoError(t, getErr)
	assert.Equal(t, "value", val)
}
