package cluster

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

// TestClusterMyShardID 验证 MYSHARDID 返回独立 40 hex shardID（与 MYID 不同）及参数校验。
func TestClusterMyShardID(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	res, err := cmd.HandleCommand([]string{"MYSHARDID"})
	assert.NoError(t, err)
	sid, ok := res.(string)
	assert.True(t, ok)
	assert.Equal(t, 40, len(sid))
	// shardID 独立于 nodeID（MYID）。
	assert.NotEqual(t, cluster.Myself.ID, sid)
	assert.Equal(t, cluster.GetMyShardID(), sid)

	// 多参数报错。
	_, err = cmd.HandleCommand([]string{"MYSHARDID", "x"})
	assert.True(t, err != nil)
}

// TestClusterShardIDPersistence 验证 shardID 重启后持久化不变。
func TestClusterShardIDPersistence(t *testing.T) {
	t.Parallel()
	dbPath := t.TempDir()

	s1, err := store.NewBotreonStore(dbPath)
	assert.NoError(t, err)
	c1, err := NewCluster(t.Context(), s1, "", "127.0.0.1:6379")
	assert.NoError(t, err)
	sid := c1.GetMyShardID()
	assert.Equal(t, 40, len(sid))
	assert.NoError(t, c1.SaveConfig())
	assert.NoError(t, s1.Close())

	s2, err := store.NewBotreonStore(dbPath)
	assert.NoError(t, err)
	defer func() { assert.NoError(t, s2.Close()) }()
	c2, err := NewCluster(t.Context(), s2, "", "127.0.0.1:6379")
	assert.NoError(t, err)
	assert.Equal(t, sid, c2.GetMyShardID())
}

// TestClusterShardIDReplicaInherit 验证 replica 的 MYSHARDID 继承其 master 的 shardID。
func TestClusterShardIDReplicaInherit(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	masterShard := "0123456789abcdef0123456789abcdef01234567"
	master := NewNode("1111111111111111111111111111111111111111", "127.0.0.1:7000")
	master.SetShardID(masterShard)
	cluster.Nodes[master.ID] = master

	// myself 成为该 master 的 replica。
	cluster.Myself.SetRoleAsSlave(master.ID)
	assert.Equal(t, masterShard, cluster.GetMyShardID())

	// master 恢复为无 shardID 时回退自身 shardID。
	ownShard := cluster.Myself.GetShardID()
	master.SetShardID("")
	assert.Equal(t, ownShard, cluster.GetMyShardID())
}
