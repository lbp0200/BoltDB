package replication

import (
	"net"
	"testing"
	"time"
)

// TestPropagateCommandRemovesDeadSlave 验证 master 的 feed 循环在写失败后
// 立即移除失效 slave 连接（2026-12-25 5h soak 暴露）：
// `CLIENT KILL TYPE slave` 关闭连接后，若 slave 仍残留在 rm.slaves 且 Ready，
// PropagateCommand 会持续向死连接写入（send_drop_count 无限累积、日志刷屏、
// slave 被标记为永久 ready 但实际已死），且重连的 slave 因 feed 游标落后
// 长期处于追赶状态。
// 判别：pre-fix（只计数不移除）→ 两次 PropagateCommand 后 slave 仍在 rm.slaves；
// post-fix → 第一次写失败即移除，第二次 PropagateCommand 不再产生 send_drop_count。
func TestPropagateCommandRemovesDeadSlave(t *testing.T) {
	t.Parallel()

	s := setupTestStore(t)
	rm := NewReplicationManager(s)
	defer rm.Stop()
	rm.SetRole(RoleMaster)

	serverEnd, clientEnd := net.Pipe()
	defer clientEnd.Close()

	sc := NewSlaveConnection(serverEnd)
	rm.AddSlave(sc)
	sc.FeedSetEnabled(true, 1)
	sc.SetReady(true)

	// 对端关闭 → 写必然失败（net.Pipe 对端关闭后 Write 返回 io.ErrClosedPipe）。
	if err := clientEnd.Close(); err != nil {
		t.Fatal(err)
	}

	if err := s.Set("feed:dead:1", "v"); err != nil {
		t.Fatal(err)
	}
	rm.PropagateCommand([][]byte{[]byte("SET"), []byte("feed:dead:1"), []byte("v")})

	// 等待移除完成（post-fix 在 propMu 释放后同步执行；pre-fix 永不发生）。
	deadline := time.Now().Add(2 * time.Second)
	for rm.GetSlaveCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if got := rm.GetSlaveCount(); got != 0 {
		t.Fatalf("dead slave not removed after write failure: GetSlaveCount=%d (send_drop_count=%d)",
			got, rm.sendDropCount.Load())
	}
	if sc.IsReady() {
		t.Fatal("dead slave still marked Ready")
	}

	// 第二次传播：slave 已移除，不应再产生新的 send_drop_count。
	before := rm.sendDropCount.Load()
	if err := s.Set("feed:dead:2", "v"); err != nil {
		t.Fatal(err)
	}
	rm.PropagateCommand([][]byte{[]byte("SET"), []byte("feed:dead:2"), []byte("v")})
	if after := rm.sendDropCount.Load(); after != before {
		t.Fatalf("send_drop_count grew after removal: before=%d after=%d", before, after)
	}
}

// TestPropagateCommandKeepsHealthySlave 对照：健康 slave 不被误移除。
func TestPropagateCommandKeepsHealthySlave(t *testing.T) {
	t.Parallel()

	s := setupTestStore(t)
	rm := NewReplicationManager(s)
	defer rm.Stop()
	rm.SetRole(RoleMaster)

	serverEnd, clientEnd := net.Pipe()
	defer serverEnd.Close()
	defer clientEnd.Close()

	// 对端持续读，避免 net.Pipe 写阻塞。
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := clientEnd.Read(buf); err != nil {
				return
			}
		}
	}()

	sc := NewSlaveConnection(serverEnd)
	rm.AddSlave(sc)
	sc.FeedSetEnabled(true, 1)
	sc.SetReady(true)

	for range 3 {
		if err := s.Set("feed:alive", "v"); err != nil {
			t.Fatal(err)
		}
		rm.PropagateCommand([][]byte{[]byte("SET"), []byte("feed:alive"), []byte("v")})
	}

	if got := rm.GetSlaveCount(); got != 1 {
		t.Fatalf("healthy slave removed: GetSlaveCount=%d", got)
	}
	if !sc.IsReady() {
		t.Fatal("healthy slave lost Ready")
	}
	if got := rm.sendDropCount.Load(); got != 0 {
		t.Fatalf("unexpected send_drop_count=%d", got)
	}
}
