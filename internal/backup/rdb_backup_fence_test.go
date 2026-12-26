package backup

import (
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// TestRDBBackupWaitsForSnapshotWriteFence 验证 RDBBackupManager.Backup 在生成
// RDB 期间持有 snapshotMu 写栅栏：写路径与淘汰删除都持读锁（processRequest /
// deleteEvictedKeys），BGSAVE 不自取写锁就会在并发删除下读到 TYPE_ 与值不一致
// （实测 "获取字符串值失败 ... Key not found"）甚至产出撕裂快照。
//
// 确定性判别：测试持读锁模拟在途写命令；Backup 必须先阻塞等待写栅栏，释放后
// 才完成。若 Backup 在持读锁期间就完成，说明没有快照栅栏。
func TestRDBBackupWaitsForSnapshotWriteFence(t *testing.T) {
	s := setupTestStore(t)
	assert.NoError(t, s.Set("fence:key", "value"))

	rbm := NewRDBBackupManager(s)
	dir := t.TempDir()

	s.SnapshotMuRLock()
	done := make(chan error, 1)
	go func() {
		_, err := rbm.Backup(dir)
		done <- err
	}()

	select {
	case err := <-done:
		s.SnapshotMuRUnlock()
		t.Fatalf("RDB Backup completed while a write-path snapshot read lock was held (no snapshot write fence); err=%v", err)
	case <-time.After(200 * time.Millisecond):
	}
	s.SnapshotMuRUnlock()

	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("RDB Backup did not complete after snapshot fence release")
	}
}
