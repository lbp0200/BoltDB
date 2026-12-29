package cluster

import (
	"strings"
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// TestCluster_GetNodeBySlot tests GetNodeBySlot
func TestCluster_GetNodeBySlot(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	cluster.AddNode(node)

	// Assign slot range 0-100 to the node (updates cluster slot table)
	err := cluster.AssignSlotRange(0, 100, "node1")
	assert.NoError(t, err)

	// Get node by slot 50
	found := cluster.GetNodeBySlot(50)
	assert.True(t, found != nil)
	assert.Equal(t, "node1", found.ID)
	assert.True(t, found.HasSlot(50))
}

// TestCluster_GetNodeByID tests GetNodeByID
func TestCluster_GetNodeByID(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	cluster.AddNode(node)

	// Get node by ID
	found := cluster.GetNodeByID("node1")
	assert.True(t, found != nil)
	assert.Equal(t, "127.0.0.1:6379", found.Addr)
}

// TestCluster_RemoveNode tests RemoveNode
func TestCluster_RemoveNode(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	cluster.AddNode(node)

	// Remove node
	cluster.RemoveNode("node1")

	// Node should be removed
	found := cluster.GetNodeByID("node1")
	assert.True(t, found == nil)
}

// TestCluster_AssignSlot tests AssignSlot
func TestCluster_AssignSlot(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	cluster.AddNode(node)

	// Assign slot
	err := cluster.AssignSlot(100, "node1")
	assert.NoError(t, err)

	// Verify slot is assigned
	found := cluster.GetNodeBySlot(100)
	assert.True(t, found != nil)
}

// TestCluster_AssignSlotRange tests AssignSlotRange
func TestCluster_AssignSlotRange(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	cluster.AddNode(node)

	// Assign slot range
	err := cluster.AssignSlotRange(200, 300, "node1")
	assert.NoError(t, err)

	// Verify slots are assigned
	found := cluster.GetNodeBySlot(250)
	assert.True(t, found != nil)
}

// TestCluster_GetSlotOwner tests GetSlotOwner
func TestCluster_GetSlotOwner(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	cluster.AddNode(node)

	// Assign slot range 0-100 to the node
	err := cluster.AssignSlotRange(0, 100, "node1")
	assert.NoError(t, err)

	// Get slot owner
	owner := cluster.GetSlotOwner(50)
	assert.True(t, owner != nil)
	assert.Equal(t, "node1", owner.ID)
}

// TestCluster_GetClusterNodes tests GetClusterNodes
func TestCluster_GetClusterNodes(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	cluster.AddNode(node)

	// Get cluster nodes (returns formatted node lines like Redis CLUSTER NODES)
	nodes := cluster.GetClusterNodes()
	assert.Equal(t, 2, len(nodes)) // myself + node1
	// Verify node1 appears in one of the node lines
	found := false
	for _, line := range nodes {
		if strings.Contains(line, "node1") {
			found = true
			break
		}
	}
	assert.True(t, found)
}

// TestCluster_GetClusterSlots tests GetClusterSlots
func TestCluster_GetClusterSlots(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	node.AddSlotRange(0, 100)
	cluster.AddNode(node)

	// Get cluster slots
	slots := cluster.GetClusterSlots()
	assert.Equal(t, 1, len(slots))
}

// TestCluster_GetClusterSlots_Replicas verifies CLUSTER SLOTS appends the
// master's replica nodes in the Redis format [start, end, master, replica...].
func TestCluster_GetClusterSlots_Replicas(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Master owns slots 0-100：先清空默认的 Myself 全槽位，再全部分给 master
	for i := range uint32(SlotCount) {
		cluster.Slots[i] = nil
	}
	master := NewNode("master1", "127.0.0.1:7000")
	master.AddSlotRange(0, 100)
	cluster.AddNode(master)
	for i := uint32(0); i <= 100; i++ {
		cluster.AssignSlot(i, "master1")
	}

	// Replica of master1
	replica := NewNode("replica1", "127.0.0.1:7001")
	replica.SetRoleAsSlave("master1")
	cluster.AddNode(replica)

	slots := cluster.GetClusterSlots()
	assert.Equal(t, 1, len(slots))
	entry := slots[0]
	// [start, end, master, replica...]
	assert.Equal(t, int64(0), entry[0])
	assert.Equal(t, int64(100), entry[1])
	masterInfo, ok := entry[2].([]any)
	assert.True(t, ok)
	assert.Equal(t, 3, len(masterInfo))
	assert.Equal(t, "master1", masterInfo[2])
	// Replica appended after master
	replicaInfo, ok := entry[3].([]any)
	assert.True(t, ok)
	assert.Equal(t, "replica1", replicaInfo[2])
}

// TestCluster_GetMyself tests GetMyself
func TestCluster_GetMyself(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Get myself
	myself := cluster.GetMyself()
	assert.True(t, myself != nil)
}

// TestCluster_Epoch tests IncrementEpoch and GetEpoch
func TestCluster_Epoch(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Initial epoch
	epoch := cluster.GetEpoch()
	assert.True(t, epoch >= 0)

	// Increment epoch
	newEpoch := cluster.IncrementEpoch()
	assert.Equal(t, epoch+1, newEpoch)
}

// TestCluster_UpdateNodeEpoch tests UpdateNodeEpoch
func TestCluster_UpdateNodeEpoch(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Create and add a node
	node := NewNode("node1", "127.0.0.1:6379")
	cluster.AddNode(node)

	// Update node epoch
	cluster.UpdateNodeEpoch("node1", 100)

	// Verify epoch was updated
	updated := cluster.GetNodeByID("node1")
	assert.True(t, updated != nil)
	assert.Equal(t, uint64(100), updated.Epoch)
}

// TestCluster_ImportingSlots tests IsImportingSlot
func TestCluster_ImportingSlots(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Add a source node to the cluster (required by SetSlotImporting to resolve node ID to address)
	sourceNode := NewNode("source-node", "127.0.0.1:6380")
	cluster.AddNode(sourceNode)

	// IMPORTING does not require local ownership (target is not owner until AssignSlot).
	cluster.SetSlotImporting(100, "source-node")
	assert.True(t, cluster.IsImportingSlot(100))
	importing := cluster.GetImportingSlots()
	found := false
	for _, info := range importing {
		if info.Slot == 100 && info.SourceNode == "127.0.0.1:6380" {
			found = true
			break
		}
	}
	assert.True(t, found)
}

// TestDelKeysInSlot deletes keys that hash to a given slot.
func TestDelKeysInSlot(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()

	// Find keys that land in different slots; delete only one slot.
	keyA := "dki:a"
	keyB := "dki:b"
	// Force known slots via hash tags if needed — just insert and collect.
	assert.NoError(t, c.Store.Set(keyA, "1"))
	assert.NoError(t, c.Store.Set(keyB, "2"))
	slotA := Slot(keyA)
	n, err := c.DelKeysInSlot(slotA)
	assert.NoError(t, err)
	assert.True(t, n >= 1)
	exists, err := c.Store.Exists(keyA)
	assert.NoError(t, err)
	assert.False(t, exists)
}

// TestCluster_MigratingSlots tests IsMigratingSlot
func TestCluster_MigratingSlots(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Add a target node to the cluster (required by SetSlotMigrating to resolve node ID to address)
	targetNode := NewNode("target-node", "127.0.0.1:6381")
	cluster.AddNode(targetNode)

	// Ensure slot 100 is owned by myself (IsMigratingSlot checks this first)
	cluster.AssignSlot(100, cluster.Myself.ID)

	// Set migrating slot
	cluster.SetSlotMigrating(100, "target-node")
	assert.True(t, cluster.IsMigratingSlot(100))
	migrating := cluster.GetMigratingSlots()
	found := false
	for _, info := range migrating {
		if info.Slot == 100 && info.TargetNode == "127.0.0.1:6381" {
			found = true
			break
		}
	}
	assert.True(t, found)
}

// TestCluster_ClearSlotMigration tests ClearSlotMigration
func TestCluster_ClearSlotMigration(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Set and clear migrating slot
	cluster.SetSlotMigrating(100, "target-node")
	cluster.ClearSlotMigration(100)
	assert.False(t, cluster.IsMigratingSlot(100))
	migrating := cluster.GetMigratingSlots()
	for _, info := range migrating {
		if info.Slot == 100 {
			t.Fatalf("slot 100 should be cleared but still in migrating list")
		}
	}
}

// TestDelKeysInSlotNotSuppressedByLocalOnlyScope 回归 CLUSTER 删除直调 wrapper：
// 即使并发 local-only 脚本持 repl 策略写锁，DelKeysInSlotExternal 也必须等待，
// 之后仍写 DEL 数据帧，不能被误抑制为 NOOP。
func TestDelKeysInSlotNotSuppressedByLocalOnlyScope(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()
	key := "dki:gate"
	assert.NoError(t, c.Store.Set(key, "1"))
	slot := Slot(key)
	before, err := c.Store.ReplLogEntries()
	assert.NoError(t, err)

	entered := make(chan struct{})
	release := make(chan struct{})
	localDone := make(chan struct{})
	go func() {
		c.Store.WithLocalOnlyReplication(func() {
			close(entered)
			<-release
		})
		close(localDone)
	}()
	<-entered
	delDone := make(chan error, 1)
	go func() {
		_, err := c.DelKeysInSlotExternal(slot)
		delDone <- err
	}()
	select {
	case err := <-delDone:
		close(release)
		<-localDone
		t.Fatalf("DelKeysInSlot did not wait for local-only scope: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	<-localDone
	assert.NoError(t, <-delDone)
	exists, err := c.Store.Exists(key)
	assert.NoError(t, err)
	assert.False(t, exists)

	after, err := c.Store.ReplLogEntries()
	assert.NoError(t, err)
	if len(after) <= len(before) {
		t.Fatal("CLUSTER DelKeysInSlot did not append a DEL frame")
	}
	last := string(after[len(after)-1].Value)
	if !strings.Contains(last, "DEL") || !strings.Contains(last, key) {
		t.Fatalf("CLUSTER DEL frame = %q, want DEL %s", last, key)
	}
	if strings.HasPrefix(last, "*1\r\n$4\r\nNOOP\r\n") {
		t.Fatalf("CLUSTER deletion was suppressed to NOOP: %q", last)
	}
}

// TestMigrateSlotCommitPhaseNoNestedReplRLock 回归迁移提交阶段：
// 外层（MigrateSlotCrashSafe/server CLUSTER/EXEC）已持 repl 读锁时，提交
// 删除不得再次 RLock；即使 local-only writer 排队，提交仍可完成且 DEL 保持数据帧。
func TestMigrateSlotCommitPhaseNoNestedReplRLock(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()
	key := "migrate:commit:gate"
	assert.NoError(t, c.Store.Set(key, "v"))
	slot := Slot(key)
	target := NewNode("target-gate", "127.0.0.1:6399")
	c.AddNode(target)
	c.SetSlotMigrating(slot, target.ID)
	before, err := c.Store.ReplLogEntries()
	assert.NoError(t, err)

	// 模拟外层命令门已持读锁；local-only writer 在排队等写锁期间，提交实现
	// 不得再次 RLock（否则会被排队写者挡住形成自死锁），应直接完成。
	c.Store.BeginExternalReplWrite()
	localDone := make(chan struct{})
	localStarted := make(chan struct{})
	go func() {
		close(localStarted)
		c.Store.WithLocalOnlyReplication(func() {})
		close(localDone)
	}()
	<-localStarted
	// 给 writer 排队时间（外层 RLock 未释放，writer 必然阻塞在 Lock）。
	select {
	case <-localDone:
		t.Fatal("local-only writer acquired WLock while outer RLock held")
	case <-time.After(20 * time.Millisecond):
	}
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- migrateSlotCommitPhaseForTest(c, nil, &migrationJournal{
			Slot:       slot,
			TargetID:   target.ID,
			TargetAddr: target.Addr,
			Phase:      PhaseCopied,
		}, slot, target.ID)
	}()
	select {
	case err := <-commitDone:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		c.Store.EndExternalReplWrite()
		<-localDone
		t.Fatal("migration commit deadlocked on nested repl gate RLock")
	}
	select {
	case <-localDone:
		t.Fatal("local-only writer acquired WLock while outer RLock held")
	default:
	}
	c.Store.EndExternalReplWrite()
	select {
	case <-localDone:
	case <-time.After(5 * time.Second):
		t.Fatal("local-only writer did not proceed after outer RLock released")
	}
	exists, err := c.Store.Exists(key)
	assert.NoError(t, err)
	assert.False(t, exists)
	after, err := c.Store.ReplLogEntries()
	assert.NoError(t, err)
	if len(after) <= len(before) {
		t.Fatal("migration commit did not append DEL frame")
	}
	last := string(after[len(after)-1].Value)
	if !strings.Contains(last, "DEL") || !strings.Contains(last, key) {
		t.Fatalf("migration DEL frame = %q, want DEL %s", last, key)
	}
}
