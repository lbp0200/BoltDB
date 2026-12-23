package cluster

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

func setupTestCluster(t *testing.T) (*Cluster, func()) {
	t.Helper()
	dbPath := t.TempDir()
	s, err := store.NewBotreonStore(dbPath)
	assert.NoError(t, err)

	cluster, err := NewCluster(
		t.Context(),
		s,
		"",
		"127.0.0.1:6379",
	)
	assert.NoError(t, err)

	return cluster, func() {
		assert.NoError(t, s.Close())
		assert.NoError(t, os.RemoveAll(dbPath))
	}
}

func TestSlotCalculation(t *testing.T) {
	t.Parallel()
	// 测试基本槽位计算
	slot := Slot("testkey")
	assert.True(t, slot < SlotCount)

	// 测试hash tag
	slot1 := Slot("user{1000}:name")
	slot2 := Slot("user{1000}:age")
	assert.Equal(t, slot1, slot2) // 相同hash tag应该映射到相同槽位

	// 测试不同hash tag
	slot3 := Slot("user{1000}:name")
	slot4 := Slot("user{2000}:name")
	assert.NotEqual(t, slot3, slot4)
}

// TestMergeConsecutiveSlotsUnsorted verifies mergeConsecutiveSlots sorts its
// input internally, so out-of-order slot lists (e.g. from persistence restore
// or map iteration) still merge into correct contiguous ranges.
func TestMergeConsecutiveSlotsUnsorted(t *testing.T) {
	t.Parallel()

	// Unsorted input with gaps: {5, 1, 3, 2, 8, 9} → [1-3], [5-5], [8-9]
	ranges := mergeConsecutiveSlots([]uint32{5, 1, 3, 2, 8, 9})
	assert.Equal(t, 3, len(ranges))
	assert.Equal(t, SlotRange{Start: 1, End: 3}, ranges[0])
	assert.Equal(t, SlotRange{Start: 5, End: 5}, ranges[1])
	assert.Equal(t, SlotRange{Start: 8, End: 9}, ranges[2])

	// Fully contiguous unsorted input → single range
	ranges = mergeConsecutiveSlots([]uint32{10, 8, 9, 7})
	assert.Equal(t, 1, len(ranges))
	assert.Equal(t, SlotRange{Start: 7, End: 10}, ranges[0])

	// Single element
	ranges = mergeConsecutiveSlots([]uint32{42})
	assert.Equal(t, 1, len(ranges))
	assert.Equal(t, SlotRange{Start: 42, End: 42}, ranges[0])

	// Empty input
	assert.Nil(t, mergeConsecutiveSlots(nil))
	assert.Nil(t, mergeConsecutiveSlots([]uint32{}))
}

func TestClusterAssignSlotRemovesPreviousOwnerRange(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	peer := NewNode("previous-owner-range-peer", "127.0.0.1:7001")
	peer.EnsureMasterFlag()
	cluster.AddNode(peer)

	const slot = uint32(42)
	assert.NoError(t, cluster.AssignSlot(slot, peer.ID))
	assert.Equal(t, peer, cluster.GetSlotOwner(slot))
	assert.False(t, cluster.Myself.HasSlot(slot))
	assert.True(t, peer.HasSlot(slot))

	assert.NoError(t, cluster.AssignSlot(slot, cluster.Myself.ID))
	assert.Equal(t, cluster.Myself, cluster.GetSlotOwner(slot))
	assert.False(t, peer.HasSlot(slot))
	assert.True(t, cluster.Myself.HasSlot(slot))
}

func TestClusterCreation(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	myself := cluster.GetMyself()
	assert.NotNil(t, myself)
	assert.True(t, myself.IsMyself())
	assert.True(t, myself.IsMaster())
	assert.Equal(t, 40, len(myself.ID)) // 节点ID应该是40字符
}

func TestClusterSlotMigration(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Test IsImportingSlot - initially should be false
	importing := cluster.IsImportingSlot(100)
	assert.False(t, importing)

	// Test IsMigratingSlot - initially should be false
	migrating := cluster.IsMigratingSlot(100)
	assert.False(t, migrating)

	// Test GetImportingSlots - initially should be empty
	importingSlots := cluster.GetImportingSlots()
	assert.Equal(t, 0, len(importingSlots))

	// Test GetMigratingSlots - initially should be empty
	migratingSlots := cluster.GetMigratingSlots()
	assert.Equal(t, 0, len(migratingSlots))
}

func TestClusterGetAskRedirect(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Test GetAskRedirect for non-migrating key
	redirect := cluster.GetAskRedirect("testkey")
	assert.Nil(t, redirect)
}

func TestSlotAssignment(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// 创建新节点
	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	node.Flags = append(node.Flags, "master")
	cluster.AddNode(node)

	// 分配槽位给新节点
	err := cluster.AssignSlot(100, nodeID)
	assert.NoError(t, err)

	owner := cluster.GetNodeBySlot(100)
	assert.NotNil(t, owner)
	assert.Equal(t, nodeID, owner.ID)
}

func TestSlotRangeAssignment(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	node.Flags = append(node.Flags, "master")
	cluster.AddNode(node)

	// 分配槽位范围
	err := cluster.AssignSlotRange(0, 100, nodeID)
	assert.NoError(t, err)

	// 验证槽位分配
	for i := uint32(0); i <= 100; i++ {
		owner := cluster.GetNodeBySlot(i)
		assert.NotNil(t, owner)
		assert.Equal(t, nodeID, owner.ID)
	}
}

func TestIsSlotLocal(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// 初始时所有槽位都属于当前节点
	assert.True(t, cluster.IsSlotLocal(0))
	assert.True(t, cluster.IsSlotLocal(1000))
	assert.True(t, cluster.IsSlotLocal(SlotCount-1))

	// 分配槽位给其他节点后，应该返回false
	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	cluster.AddNode(node)
	_ = cluster.AssignSlot(100, nodeID)

	assert.False(t, cluster.IsSlotLocal(100))
}

func TestClusterCommands(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// 测试CLUSTER INFO
	info, err := cmd.HandleCommand([]string{"INFO"})
	assert.NoError(t, err)
	assert.NotNil(t, info)
	infoStr, ok := info.(string)
	assert.True(t, ok)
	assert.True(t, strings.Contains(infoStr, "cluster_state:ok"))
	// 单节点认领全部槽：slots_assigned 应为全集群口径（16384），而非本节点口径
	if !strings.Contains(infoStr, fmt.Sprintf("cluster_slots_assigned:%d", SlotCount)) {
		t.Fatalf("slots_assigned should be cluster-wide %d, got:\n%s", SlotCount, infoStr)
	}
	if !strings.Contains(infoStr, fmt.Sprintf("cluster_slots_ok:%d", SlotCount)) {
		t.Fatalf("slots_ok should be cluster-wide %d, got:\n%s", SlotCount, infoStr)
	}

	// 测试CLUSTER MYID
	myid, err := cmd.HandleCommand([]string{"MYID"})
	assert.NoError(t, err)
	myidStr, ok := myid.(string)
	assert.True(t, ok)
	assert.Equal(t, 40, len(myidStr))

	// 测试CLUSTER KEYSLOT
	keyslot, err := cmd.HandleCommand([]string{"KEYSLOT", "testkey"})
	assert.NoError(t, err)
	slot, ok := keyslot.(int64)
	assert.True(t, ok)
	assert.True(t, slot >= 0 && slot < SlotCount)

	// 测试CLUSTER NODES
	nodes, err := cmd.HandleCommand([]string{"NODES"})
	assert.NoError(t, err)
	nodesStr, ok := nodes.(string)
	assert.True(t, ok)
	assert.True(t, strings.Contains(nodesStr, cluster.GetMyself().ID))

	// 测试CLUSTER SLOTS
	slots, err := cmd.HandleCommand([]string{"SLOTS"})
	assert.NoError(t, err)
	slotsArr, ok := slots.([][]any)
	assert.True(t, ok)
	assert.Equal(t, 1, len(slotsArr)) // 1 merged slot range (0-16383)

	// 测试CLUSTER SHARDS（Redis 7 格式，redis-benchmark --cluster 依赖）
	shards, err := cmd.HandleCommand([]string{"SHARDS"})
	assert.NoError(t, err)
	shardsArr, ok := shards.([][]any)
	assert.True(t, ok)
	assert.Equal(t, 1, len(shardsArr))
	shard := shardsArr[0]
	assert.Equal(t, "slots", shard[0])
	slotsRange, ok := shard[1].([]any)
	assert.True(t, ok)
	assert.Equal(t, 2, len(slotsRange)) // [start, end] 扁平数组，单节点单范围
	assert.Equal(t, int64(0), slotsRange[0])
	assert.Equal(t, int64(SlotCount-1), slotsRange[1])
	assert.Equal(t, "nodes", shard[2])
	nodesArr, ok := shard[3].([]any)
	assert.True(t, ok)
	assert.Equal(t, 1, len(nodesArr))
	nodeInfo, ok := nodesArr[0].([]any)
	assert.True(t, ok)
	// node 为 key/value 扁平数组，包含标准字段
	hasKey := func(key string) bool {
		for i := 0; i+1 < len(nodeInfo); i += 2 {
			if nodeInfo[i] == key {
				return true
			}
		}
		return false
	}
	for _, key := range []string{"id", "port", "ip", "endpoint", "role", "health"} {
		assert.True(t, hasKey(key))
	}

	// 未知子命令仍报错
	_, err = cmd.HandleCommand([]string{"SHARDZ"})
	assert.Error(t, err)
}

func TestClusterMeet(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// 测试CLUSTER MEET
	result, err := cmd.HandleCommand([]string{"MEET", "127.0.0.1", "6380"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// 验证节点已添加
	assert.Equal(t, 2, len(cluster.Nodes)) // myself + meet target
}

func TestClusterAddSlots(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// 创建新节点并添加到集群
	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	cluster.AddNode(node)

	// 测试CLUSTER ADDSLOTS
	result, err := cmd.HandleCommand([]string{"ADDSLOTS", "100", "101", "102"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// 注意：ADDSLOTS会将槽位分配给当前节点，不是新节点
	// 这里只是测试命令执行成功
}

// TestClusterAddSlotsBatchSingleEpoch 守卫 CLUSTER ADDSLOTS 批量分配只提升一次 epoch、
// 只持久化一次配置。修复前 handleAddSlots 逐槽调 AssignSlot（每次 Epoch++ 且 SaveConfig
// 全量序列化 16384 槽），大批量下退化为 O(N²) 致 cluster soak setup 超时（TD-7）。
func TestClusterAddSlotsBatchSingleEpoch(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	const n = 1000
	args := make([]string, 0, n+1)
	args = append(args, "ADDSLOTS")
	for i := range n {
		args = append(args, strconv.Itoa(i))
	}
	epochBefore := cluster.Epoch
	result, err := cmd.HandleCommand(args)
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)
	// 批量分配只提升一次 epoch（逐槽 AssignSlot 会提升 n 次）。
	assert.Equal(t, epochBefore+1, cluster.Epoch)
	for i := range n {
		owner := cluster.GetSlotOwner(uint32(i))
		assert.NotNil(t, owner)
		assert.Equal(t, cluster.Myself.ID, owner.ID)
	}
}

// TestClusterAssignSlotsClearsMigration 验证批量分配清除槽位迁移状态（与 AssignSlot 一致）。
func TestClusterAssignSlotsClearsMigration(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// IsMigratingSlot 要求本节点拥有该槽；SetSlotMigrating/Importing 需对端节点已注册。
	assert.NoError(t, cluster.AssignSlots([]uint32{5, 6}, cluster.Myself.ID))
	peerID, _ := generateNodeID()
	cluster.AddNode(NewNode(peerID, "127.0.0.1:6380"))
	cluster.SetSlotMigrating(5, peerID)
	cluster.SetSlotImporting(6, peerID)
	assert.True(t, cluster.IsMigratingSlot(5))
	assert.True(t, cluster.IsImportingSlot(6))

	assert.NoError(t, cluster.AssignSlots([]uint32{5, 6}, cluster.Myself.ID))
	assert.False(t, cluster.IsMigratingSlot(5))
	assert.False(t, cluster.IsImportingSlot(6))
}

func TestRedirectError(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// 创建新节点并分配槽位
	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	cluster.AddNode(node)
	_ = cluster.AssignSlot(100, nodeID)

	// 测试重定向检查
	redirect := cluster.CheckSlotRedirect("testkey")
	slot := Slot("testkey")
	if slot == 100 {
		// 如果槽位恰好是100，应该返回重定向
		assert.NotNil(t, redirect)
	}
	_ = node // suppress unused variable warning
}

func TestNewMovedError(t *testing.T) {
	t.Parallel()
	err := NewMovedError(100, "127.0.0.1:6380")
	assert.Equal(t, "MOVED", err.Type)
	assert.Equal(t, uint32(100), err.Slot)
	assert.Equal(t, "127.0.0.1:6380", err.Address)
	assert.Equal(t, "MOVED 100 127.0.0.1:6380", err.Error())
}

func TestNewAskError(t *testing.T) {
	t.Parallel()
	err := NewAskError(200, "127.0.0.1:6381")
	assert.Equal(t, "ASK", err.Type)
	assert.Equal(t, uint32(200), err.Slot)
	assert.Equal(t, "127.0.0.1:6381", err.Address)
	assert.Equal(t, "ASK 200 127.0.0.1:6381", err.Error())
}

func TestClusterGetRedirectAddress(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Add node and assign slot first
	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	cluster.AddNode(node)
	_ = cluster.AssignSlot(100, nodeID)

	// Test with assigned slot
	addr, err := cluster.GetRedirectAddress(100)
	assert.NoError(t, err)
	assert.Equal(t, "127.0.0.1:6380", addr)
}

func TestClusterCheckSlotRedirect(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Test with key on unassigned slot - should return nil
	redirect := cluster.CheckSlotRedirect("testkey")
	// May or may not be nil depending on slot assignment
	_ = redirect
}

func TestHandleGetKeysInSlot(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Test CLUSTER GETKEYSINSLOT
	result, err := cmd.HandleCommand([]string{"GETKEYSINSLOT", "100", "10"})
	assert.NoError(t, err)
	keys, ok := result.([]string)
	assert.True(t, ok)
	assert.Equal(t, 0, len(keys))

	// Test with invalid arguments
	_, err = cmd.HandleCommand([]string{"GETKEYSINSLOT"})
	assert.Error(t, err)

	_, err = cmd.HandleCommand([]string{"GETKEYSINSLOT", "abc", "10"})
	assert.Error(t, err)

	_, err = cmd.HandleCommand([]string{"GETKEYSINSLOT", "100", "-1"})
	assert.Error(t, err)

	_, err = cmd.HandleCommand([]string{"GETKEYSINSLOT", "20000", "10"})
	assert.Error(t, err)
}

func TestHandleSetSlot(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Test CLUSTER SETSLOT <slot> IMPORTING <source-node-id>
	result, err := cmd.HandleCommand([]string{"SETSLOT", "100", "IMPORTING", "source-node-id"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Test CLUSTER SETSLOT <slot> MIGRATING <target-node-id>
	result, err = cmd.HandleCommand([]string{"SETSLOT", "101", "MIGRATING", "target-node-id"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Test CLUSTER SETSLOT <slot> MIGRATING without nodeid
	_, err = cmd.HandleCommand([]string{"SETSLOT", "102", "MIGRATING"})
	assert.Error(t, err)

	// Test CLUSTER SETSLOT <slot> STABLE
	result, err = cmd.HandleCommand([]string{"SETSLOT", "103", "STABLE"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Test CLUSTER SETSLOT <slot> NODE <nodeid>
	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	cluster.AddNode(node)
	result, err = cmd.HandleCommand([]string{"SETSLOT", "104", "NODE", nodeID})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Verify slot was assigned
	owner := cluster.GetNodeBySlot(104)
	assert.NotNil(t, owner)
	assert.Equal(t, nodeID, owner.ID)

	// Test CLUSTER SETSLOT with invalid arguments
	_, err = cmd.HandleCommand([]string{"SETSLOT"})
	assert.Error(t, err)

	_, err = cmd.HandleCommand([]string{"SETSLOT", "abc", "NODE"})
	assert.Error(t, err)

	_, err = cmd.HandleCommand([]string{"SETSLOT", "100", "INVALID"})
	assert.Error(t, err)
}

func TestHandleForget(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Add a new node
	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	cluster.AddNode(node)

	// Test CLUSTER FORGET <nodeid>
	result, err := cmd.HandleCommand([]string{"FORGET", nodeID})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Verify node was removed
	assert.Nil(t, cluster.GetNodeByID(nodeID))

	// Test CLUSTER FORGET with myself
	_, err = cmd.HandleCommand([]string{"FORGET", cluster.GetMyself().ID})
	assert.Error(t, err)

	// Test CLUSTER FORGET with missing nodeid
	_, err = cmd.HandleCommand([]string{"FORGET"})
	assert.Error(t, err)
}

func TestHandleReplicate(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Add a master node
	masterID, _ := generateNodeID()
	master := NewNode(masterID, "127.0.0.1:6380")
	master.Flags = []string{"master"}
	cluster.AddNode(master)

	// Assign a slot to myself first
	_ = cluster.AssignSlot(100, cluster.GetMyself().ID)

	// Test CLUSTER REPLICATE <masterid>
	result, err := cmd.HandleCommand([]string{"REPLICATE", masterID})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Verify this node is now a slave
	myself := cluster.GetMyself()
	assert.Equal(t, 2, len(myself.Flags)) // "slave" + "myself"
	assert.Equal(t, "slave", myself.Flags[0])

	// Test CLUSTER REPLICATE with unknown node
	_, err = cmd.HandleCommand([]string{"REPLICATE", "unknown-node-id"})
	assert.Error(t, err)

	// Test CLUSTER REPLICATE with missing nodeid
	_, err = cmd.HandleCommand([]string{"REPLICATE"})
	assert.Error(t, err)
}

func TestHandleSaveConfig(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Test CLUSTER SAVECONFIG
	result, err := cmd.HandleCommand([]string{"SAVECONFIG"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)
}

func TestHandleDelSlots(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Test CLUSTER DELSLOTS
	result, err := cmd.HandleCommand([]string{"DELSLOTS", "100", "101", "102"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Test with invalid slot
	_, err = cmd.HandleCommand([]string{"DELSLOTS", "abc"})
	assert.Error(t, err)

	// Test with out of range slot
	_, err = cmd.HandleCommand([]string{"DELSLOTS", "20000"})
	assert.Error(t, err)

	// Test with no arguments
	_, err = cmd.HandleCommand([]string{"DELSLOTS"})
	assert.Error(t, err)
}

func TestHandleFlushSlots(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Assign some slots to myself first
	_ = cluster.AssignSlot(100, cluster.GetMyself().ID)
	_ = cluster.AssignSlot(101, cluster.GetMyself().ID)
	_ = cluster.AssignSlot(102, cluster.GetMyself().ID)

	// Verify slots are assigned
	assert.NotNil(t, cluster.GetNodeBySlot(100))

	// Test CLUSTER FLUSHSLOTS
	result, err := cmd.HandleCommand([]string{"FLUSHSLOTS"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Verify slots are cleared for myself
	myself := cluster.GetMyself()
	assert.Equal(t, 0, len(myself.Slots))
}

func TestHandleCountKeysInSlot(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Test CLUSTER COUNTKEYSINSLOT
	result, err := cmd.HandleCommand([]string{"COUNTKEYSINSLOT", "100"})
	assert.NoError(t, err)
	count, ok := result.(int64)
	assert.True(t, ok)
	assert.Equal(t, int64(0), count)

	// Test with invalid arguments
	_, err = cmd.HandleCommand([]string{"COUNTKEYSINSLOT"})
	assert.Error(t, err)

	_, err = cmd.HandleCommand([]string{"COUNTKEYSINSLOT", "abc"})
	assert.Error(t, err)

	_, err = cmd.HandleCommand([]string{"COUNTKEYSINSLOT", "20000"})
	assert.Error(t, err)
}

func TestHandleEpoch(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Test CLUSTER EPOCH
	result, err := cmd.HandleCommand([]string{"EPOCH"})
	assert.NoError(t, err)
	epoch, ok := result.(int64)
	assert.True(t, ok)
	assert.True(t, epoch >= 0)
}

func TestHandleSlaves(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Add a master node
	masterID, _ := generateNodeID()
	master := NewNode(masterID, "127.0.0.1:6380")
	master.Flags = []string{"master"}
	cluster.AddNode(master)

	// Add a slave node
	slaveID, _ := generateNodeID()
	slave := NewNode(slaveID, "127.0.0.1:6381")
	slave.Flags = []string{"slave"}
	slave.MasterID = masterID
	cluster.AddNode(slave)

	// Test CLUSTER SLAVES <masterid>
	result, err := cmd.HandleCommand([]string{"SLAVES", masterID})
	assert.NoError(t, err)
	slaves, ok := result.([]string)
	assert.True(t, ok)
	assert.Equal(t, 1, len(slaves))

	// Test with unknown node
	_, err = cmd.HandleCommand([]string{"SLAVES", "unknown-node-id"})
	assert.Error(t, err)

	// Test with missing nodeid
	_, err = cmd.HandleCommand([]string{"SLAVES"})
	assert.Error(t, err)
}

func TestHandleReset(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Add another node and assign slots
	nodeID, _ := generateNodeID()
	node := NewNode(nodeID, "127.0.0.1:6380")
	cluster.AddNode(node)
	_ = cluster.AssignSlot(100, cluster.GetMyself().ID)
	_ = cluster.AssignSlot(101, cluster.GetMyself().ID)

	// Test CLUSTER RESET (soft reset)
	result, err := cmd.HandleCommand([]string{"RESET"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// Verify myself is still there
	assert.NotNil(t, cluster.GetMyself())

	// Test CLUSTER RESET HARD
	_ = cluster.AssignSlot(200, cluster.GetMyself().ID)
	result, err = cmd.HandleCommand([]string{"RESET", "HARD"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// After hard reset, slots should be cleared
	myself := cluster.GetMyself()
	assert.Equal(t, 0, len(myself.Slots))
}

func TestHandleCalls(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// 未注入 provider：回退 globalClusterStats（恒 0）
	result, err := cmd.HandleCommand([]string{"CALLS"})
	assert.NoError(t, err)
	calls, ok := result.([]any)
	assert.True(t, ok)
	// Should have at least myself in the result
	assert.Equal(t, 4, len(calls)) // 1 node × 4 fields (ID, CommandsProcessed, NetInputBytes, NetOutputBytes)
	// 默认（无 provider）统计为 0
	assert.Equal(t, int64(0), calls[1])
	assert.Equal(t, int64(0), calls[2])
	assert.Equal(t, int64(0), calls[3])

	// 注入 provider：CLUSTER CALLS 应返回真实统计（不再恒 0）
	SetCallsStatsProvider(func() (int64, int64, int64) {
		return 42, 1024, 2048
	})
	defer SetCallsStatsProvider(nil)

	result, err = cmd.HandleCommand([]string{"CALLS"})
	assert.NoError(t, err)
	calls, ok = result.([]any)
	assert.True(t, ok)
	assert.Equal(t, int64(42), calls[1])
	assert.Equal(t, int64(1024), calls[2])
	assert.Equal(t, int64(2048), calls[3])
}

func TestHandleTotalKeys(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// 空库：TOTALKEYS 返回 0
	result, err := cmd.HandleCommand([]string{"TOTALKEYS"})
	assert.NoError(t, err)
	keys, ok := result.(int64)
	assert.True(t, ok)
	assert.Equal(t, int64(0), keys)

	// 写入 3 个 key（不同槽位）后应返回真实键数
	store := cluster.Store
	assert.NoError(t, store.Set("tk_a", "v1"))
	assert.NoError(t, store.Set("tk_b", "v2"))
	assert.NoError(t, store.Set("tk_c", "v3"))

	result, err = cmd.HandleCommand([]string{"TOTALKEYS"})
	assert.NoError(t, err)
	keys, ok = result.(int64)
	assert.True(t, ok)
	assert.Equal(t, int64(3), keys)

	// 参数校验：TOTALKEYS 无参数（Redis 7.4+ 语法），带参报错
	_, err = cmd.HandleCommand([]string{"TOTALKEYS", "100"})
	assert.Error(t, err)

	_, err = cmd.HandleCommand([]string{"TOTALKEYS", "abc"})
	assert.Error(t, err)
}

func TestNodeUpdatePing(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	node := cluster.GetMyself()
	assert.NotNil(t, node)

	// Test UpdatePing sets PingSent timestamp
	oldPing := node.PingSent
	node.UpdatePing()

	node.mu.RLock()
	assert.True(t, node.PingSent > 0)
	assert.True(t, node.PingSent >= oldPing)
	node.mu.RUnlock()

	// Subsequent calls update the timestamp forward
	firstPing := node.PingSent
	node.UpdatePing()
	node.mu.RLock()
	assert.True(t, node.PingSent >= firstPing)
	node.mu.RUnlock()
}

// TestClusterInfo_PartialAssignment verifies the Redis-compatible semantics:
// slots_assigned counts cluster-wide assigned slots, and cluster_state turns
// fail when slots are missing.
func TestClusterInfo_PartialAssignment(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// Release all slots from the single node (simulate incomplete cluster).
	for i := range uint32(SlotCount) {
		cluster.Slots[i] = nil
	}
	cluster.Myself.ClearSlots()

	info, err := cmd.HandleCommand([]string{"INFO"})
	assert.NoError(t, err)
	infoStr, ok := info.(string)
	assert.True(t, ok)
	if !strings.Contains(infoStr, "cluster_state:fail") {
		t.Fatalf("expected cluster_state:fail with unassigned slots, got:\n%s", infoStr)
	}
	if !strings.Contains(infoStr, "cluster_slots_assigned:0") {
		t.Fatalf("expected slots_assigned:0 with no assigned slots, got:\n%s", infoStr)
	}
}

// TestHandleDelSlotsRange 守卫 CLUSTER DELSLOTSRANGE（命令面完整性差分补全，
// 2026-12-23）：与 ADDSLOTSRANGE 对称，批量移除槽位（单次 SaveConfig）。
func TestHandleDelSlotsRange(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	// 先分配 0-99，再删除 0-49，验证 0-49 无 owner、50-99 仍有 owner。
	_, err := cmd.HandleCommand([]string{"ADDSLOTSRANGE", "0", "99"})
	assert.NoError(t, err)
	for i := uint32(0); i <= 99; i++ {
		assert.NotNil(t, cluster.GetSlotOwner(i))
	}
	result, err := cmd.HandleCommand([]string{"DELSLOTSRANGE", "0", "49"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)
	for i := uint32(0); i <= 49; i++ {
		assert.Nil(t, cluster.GetSlotOwner(i))
	}
	for i := uint32(50); i <= 99; i++ {
		assert.NotNil(t, cluster.GetSlotOwner(i))
	}

	// 参数校验：越界 / start>end / 非数字 / 缺参。
	if _, err := cmd.HandleCommand([]string{"DELSLOTSRANGE", "50", "40"}); err == nil {
		t.Fatal("expected error for start>end")
	}
	if _, err := cmd.HandleCommand([]string{"DELSLOTSRANGE", "abc", "5"}); err == nil {
		t.Fatal("expected error for non-numeric start")
	}
	if _, err := cmd.HandleCommand([]string{"DELSLOTSRANGE", "0"}); err == nil {
		t.Fatal("expected error for missing end")
	}
}

// TestHandleSetConfigEpoch 守卫 CLUSTER SET-CONFIG-EPOCH。
func TestHandleSetConfigEpoch(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	result, err := cmd.HandleCommand([]string{"SET-CONFIG-EPOCH", "42"})
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)
	assert.Equal(t, int64(42), cluster.GetEpoch())

	if _, err := cmd.HandleCommand([]string{"SET-CONFIG-EPOCH", "abc"}); err == nil {
		t.Fatal("expected error for non-numeric epoch")
	}
	if _, err := cmd.HandleCommand([]string{"SET-CONFIG-EPOCH", "-1"}); err == nil {
		t.Fatal("expected error for negative epoch")
	}
	if _, err := cmd.HandleCommand([]string{"SET-CONFIG-EPOCH"}); err == nil {
		t.Fatal("expected error for missing epoch")
	}
}

// TestClusterReplicasAlias 守卫 CLUSTER REPLICAS 是 SLAVES 的别名（Redis 7.0 起）。
func TestClusterReplicasAlias(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	masterID := cluster.Myself.ID
	slaves, err := cmd.HandleCommand([]string{"SLAVES", masterID})
	assert.NoError(t, err)
	replicas, err := cmd.HandleCommand([]string{"REPLICAS", masterID})
	assert.NoError(t, err)
	assert.Equal(t, slaves, replicas)
}

// TestClusterHelpSubcommand 守卫 CLUSTER HELP 返回子命令清单。
func TestClusterHelpSubcommand(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(cluster)

	out, err := cmd.HandleCommand([]string{"HELP"})
	assert.NoError(t, err)
	lines, ok := out.([]string)
	assert.True(t, ok)
	assert.True(t, len(lines) > 10)
	joined := strings.Join(lines, "\n")
	for _, want := range []string{"ADDSLOTS", "DELSLOTSRANGE", "SET-CONFIG-EPOCH", "REPLICAS", "SETSLOT"} {
		assert.True(t, strings.Contains(joined, want))
	}
}
