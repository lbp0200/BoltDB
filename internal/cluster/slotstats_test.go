package cluster

import (
	"strconv"
	"testing"

	"github.com/zeebo/assert"
)

// TestClusterSlotStats 验证 SLOT-STATS SLOTSRANGE 的 key-count 统计与范围过滤。
func TestClusterSlotStats(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)
	st := cluster.Store

	// 同 hash tag 保证同槽，写入 2 个 key。
	assert.NoError(t, st.Set("{ss}a", "1"))
	assert.NoError(t, st.Set("{ss}b", "2"))
	slot := Slot("{ss}a")
	assert.Equal(t, slot, Slot("{ss}b"))

	// SLOTSRANGE 覆盖该槽：返回 [[slot, ["key-count", 2]]]。
	res, err := cmd.HandleCommand([]string{"SLOT-STATS", "SLOTSRANGE", strconv.Itoa(int(slot)), strconv.Itoa(int(slot))})
	assert.NoError(t, err)
	arr, ok := res.([]any)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr))
	entry, ok := arr[0].([]any)
	assert.True(t, ok)
	assert.Equal(t, int64(slot), entry[0])
	metric, ok := entry[1].([]any)
	assert.True(t, ok)
	assert.Equal(t, "key-count", metric[0])
	assert.Equal(t, int64(2), metric[1])

	// 首启 myself 负责所有槽：SLOTSRANGE 0 0 返回 owned 的 slot 0（key-count 0）。
	res, err = cmd.HandleCommand([]string{"SLOT-STATS", "SLOTSRANGE", "0", "0"})
	assert.NoError(t, err)
	arr, ok = res.([]any)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr))
	entry = arr[0].([]any)
	assert.Equal(t, int64(0), entry[0])
	assert.Equal(t, int64(0), entry[1].([]any)[1])

	// 参数校验：缺参 / 非整数 / 非法范围 / 未知形式。
	_, err = cmd.HandleCommand([]string{"SLOT-STATS"})
	assert.Error(t, err)
	_, err = cmd.HandleCommand([]string{"SLOT-STATS", "SLOTSRANGE", "abc", "10"})
	assert.Error(t, err)
	_, err = cmd.HandleCommand([]string{"SLOT-STATS", "SLOTSRANGE", "10", "5"})
	assert.Error(t, err)
	_, err = cmd.HandleCommand([]string{"SLOT-STATS", "SLOT", "0"})
	assert.Error(t, err)
}
