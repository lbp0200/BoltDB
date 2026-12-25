package replication

import (
	"sync"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// recordingObserver 记录 ApplyObserver 回调（C1b 副本 tracking 失效注入）。
type recordingObserver struct {
	mu       sync.Mutex
	commands [][]string
	replaced int
}

func (o *recordingObserver) OnReplicatedCommand(args [][]byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	cp := make([]string, len(args))
	for i, a := range args {
		cp[i] = string(a)
	}
	o.commands = append(o.commands, cp)
}

func (o *recordingObserver) OnDatasetReplaced() {
	o.mu.Lock()
	o.replaced++
	o.mu.Unlock()
}

func (o *recordingObserver) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.commands)
}

func (o *recordingObserver) last() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.commands[len(o.commands)-1]
}

func (o *recordingObserver) replacedCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.replaced
}

func feedArray(ts uint64, command []string) *proto.Array {
	raw := feedEntryArgs(ts, command)
	args := make([][]byte, len(raw))
	for i, s := range raw {
		args[i] = []byte(s)
	}
	return &proto.Array{Args: args}
}

// TestApplyObserverFeedCommand 验证 REPLLOG feed 路径：
// 成功 apply 后回调一次（完整命令参数），NOOP 墓碑与失败命令不回调。
func TestApplyObserverFeedCommand(t *testing.T) {
	t.Parallel()
	testStore := setupTestStore(t)
	rm := NewReplicationManager(testStore)
	defer rm.Stop()
	sr := NewSlaveReconnector(rm, testStore, "127.0.0.1:1")

	obs := &recordingObserver{}
	rm.SetApplyObserver(obs)

	// NOOP 墓碑帧：无数据语义，不回调但推进水位。
	assert.NoError(t, sr.handleFeedEntry(t.Context(), feedArray(1, []string{"NOOP"})))
	assert.Equal(t, 0, obs.count())

	// 成功 SET：回调一次，参数为完整命令（含命令名）。
	assert.NoError(t, sr.handleFeedEntry(t.Context(), feedArray(2, []string{"SET", "obs:k", "v1"})))
	assert.Equal(t, 1, obs.count())
	assert.Equal(t, []string{"SET", "obs:k", "v1"}, obs.last())
	val, err := testStore.Get("obs:k")
	assert.NoError(t, err)
	assert.Equal(t, "v1", val)

	// 失败命令（对非整数字符串 INCR）：不回调。
	assert.NoError(t, sr.handleFeedEntry(t.Context(), feedArray(3, []string{"SET", "obs:num", "abc"})))
	assert.Equal(t, 2, obs.count())
	err = sr.handleFeedEntry(t.Context(), feedArray(4, []string{"INCR", "obs:num"}))
	assert.True(t, err != nil)
	assert.Equal(t, 2, obs.count())
}

// TestApplyObserverDatasetReplaced 验证 FULLRESYNC 加载 RDB 成功后回调
// OnDatasetReplaced（整体替换数据集 → 全库失效）。
func TestApplyObserverDatasetReplaced(t *testing.T) {
	t.Parallel()
	srcStore := setupTestStore(t)
	assert.NoError(t, srcStore.Set("obs:rdb:k", "v"))

	testStore := setupTestStore(t)
	rm := NewReplicationManager(testStore)
	defer rm.Stop()
	obs := &recordingObserver{}
	rm.SetApplyObserver(obs)

	rdbData, err := GenerateRDB(srcStore)
	assert.NoError(t, err)
	assert.NoError(t, rm.LoadRDB(rdbData))
	assert.Equal(t, 1, obs.replacedCount())
	assert.Equal(t, 0, obs.count()) // 数据集替换只回调 OnDatasetReplaced
}
