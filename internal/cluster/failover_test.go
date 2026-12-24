package cluster

import (
	"strings"
	"testing"

	"github.com/zeebo/assert"
)

// TestClusterFailoverMasterRejected 验证 master 上执行 FAILOVER 报错（与 Redis 一致）及参数校验。
func TestClusterFailoverMasterRejected(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// 首启 myself 是 master：FAILOVER 报 replica 错误（含 FORCE/TAKEOVER）。
	for _, args := range [][]string{{"FAILOVER"}, {"FAILOVER", "FORCE"}, {"FAILOVER", "TAKEOVER"}} {
		_, err := cmd.HandleCommand(args)
		assert.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), "replica"))
	}
	// 非法选项报错。
	_, err := cmd.HandleCommand([]string{"FAILOVER", "BOGUS"})
	assert.Error(t, err)
}

// TestClusterFailoverReplicaPromote 验证 replica 上 FAILOVER 的拓扑切换：
// 接管 master 槽、本节点提升 master、旧 master 降级为 replica、epoch 提升。
func TestClusterFailoverReplicaPromote(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	master := NewNode("2222222222222222222222222222222222222222", "127.0.0.1:7000")
	master.EnsureMasterFlag()
	master.SetShardID("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	cluster.Nodes[master.ID] = master

	// master 负责槽 0-99（从 myself 的首启全槽划出）。
	cluster.mu.Lock()
	for i := range uint32(100) {
		cluster.setSlotOwnerLocked(i, master, 1)
	}
	cluster.mu.Unlock()
	// myself 成为 master 的 replica。
	cluster.Myself.SetRoleAsSlave(master.ID)
	epochBefore := cluster.Epoch

	res, err := cmd.HandleCommand([]string{"FAILOVER"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", res)

	// 槽 0-99 归 myself。
	for i := range uint32(100) {
		assert.Equal(t, cluster.Myself, cluster.GetSlotOwner(i))
	}
	// 本节点提升为 master；旧 master 降级为本节点 replica。
	assert.True(t, cluster.Myself.IsMaster())
	assert.True(t, master.IsSlave())
	assert.Equal(t, cluster.Myself.ID, master.GetMasterID())
	// epoch 提升一次。
	assert.Equal(t, epochBefore+1, cluster.Epoch)

	// 再次 FAILOVER（本节点已是 master）报 replica 错误。
	_, err = cmd.HandleCommand([]string{"FAILOVER"})
	assert.Error(t, err)
}
