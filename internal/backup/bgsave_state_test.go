package backup

import (
	"errors"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

// TestBackupManagerBGSaveStateAndMutex 验证后台保存互斥、状态统计、失败语义以及
// Wait 等待在途保存完成。通过 saveOverride 精确控制保存阻塞/成功/失败。
func TestBackupManagerBGSaveStateAndMutex(t *testing.T) {
	t.Parallel()
	db, err := store.NewBotreonStore(t.TempDir())
	assert.NoError(t, err)
	defer db.Close()
	bm := NewBackupManager(db, t.TempDir())

	started := make(chan struct{})
	release := make(chan struct{})
	bm.saveOverride = func() error {
		close(started)
		<-release
		return nil
	}
	assert.NoError(t, bm.BGSave(t.Context()))
	<-started
	assert.True(t, bm.Stats().InProgress)
	assert.True(t, errors.Is(bm.BGSave(t.Context()), ErrBackgroundSaveInProgress))
	assert.True(t, errors.Is(bm.Save(), ErrBackgroundSaveInProgress))

	waitDone := make(chan struct{})
	go func() {
		bm.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
		t.Fatal("Wait returned while background save still running")
	case <-time.After(80 * time.Millisecond):
	}
	close(release)
	select {
	case <-waitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return after background save release")
	}
	st := bm.Stats()
	assert.True(t, !st.InProgress)
	assert.Equal(t, int64(1), st.Saves)
	assert.True(t, st.LastStatusOK)
	assert.Equal(t, int64(0), st.LastDurationSec)
	assert.True(t, st.LastSaveTime > 0)

	// 失败：状态 err、lastsave 不变、saves 递增、时间记录更新。
	prevSave := st.LastSaveTime
	bm.saveOverride = func() error { return errors.New("disk full") }
	assert.NoError(t, bm.BGSave(t.Context()))
	bm.Wait()
	st = bm.Stats()
	assert.True(t, !st.InProgress)
	assert.True(t, !st.LastStatusOK)
	assert.Equal(t, int64(2), st.Saves)
	assert.Equal(t, prevSave, st.LastSaveTime)
	assert.True(t, st.LastDurationSec >= 0)
}
