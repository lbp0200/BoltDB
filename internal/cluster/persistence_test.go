package cluster

import (
	"testing"

	"github.com/zeebo/assert"
)

func TestClearSlots(t *testing.T) {
	t.Parallel()
	slots := make([]*Node, 10)
	for i := range slots {
		slots[i] = &Node{ID: "test"}
	}
	clearSlots(slots)
	for i := range slots {
		assert.Nil(t, slots[i])
	}
}

func TestClearSlots_Empty(t *testing.T) {
	t.Parallel()
	slots := make([]*Node, 0)
	clearSlots(slots)
	assert.Equal(t, 0, len(slots))
}

func TestClearSlots_NilSlice(t *testing.T) {
	t.Parallel()
	var slots []*Node
	clearSlots(slots)
	assert.Nil(t, slots)
}

func TestClusterSlotEpochPersistence(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	peer := NewNode("slot-epoch-persistence-peer", "127.0.0.1:7003")
	peer.EnsureMasterFlag()
	cluster.AddNode(peer)

	const slot = uint32(42)
	assert.NoError(t, cluster.AssignSlot(slot, peer.ID))
	wantEpoch := cluster.slotEpochs[slot]
	reloaded, err := NewCluster(
		t.Context(),
		cluster.Store,
		cluster.Myself.ID,
		cluster.Myself.Addr,
	)
	assert.NoError(t, err)
	assert.Equal(t, peer.ID, reloaded.GetSlotOwner(slot).ID)
	assert.Equal(t, wantEpoch, reloaded.slotEpochs[slot])
	assert.False(t, reloaded.Myself.HasSlot(slot))
	assert.True(t, reloaded.Nodes[peer.ID].HasSlot(slot))
}

func TestLoadState(t *testing.T) {
	cluster := &Cluster{
		Myself: NewNode("self-id", "127.0.0.1:6379"),
		Nodes:  make(map[string]*Node),
	}

	state := persistedClusterState{
		Epoch: 42,
		Nodes: map[string]*persistedNode{
			"self-id": {
				ID:    "self-id",
				Addr:  "127.0.0.1:6379",
				Flags: []string{"master", "myself"},
				Epoch: 1,
			},
			"other-id": {
				ID:    "other-id",
				Addr:  "127.0.0.1:6380",
				Flags: []string{"master"},
				Epoch: 2,
			},
		},
		Slots: []persistedSlotOwner{
			{Start: 0, End: 8191, NodeID: "self-id"},
			{Start: 8192, End: 16383, NodeID: "other-id"},
		},
	}

	cluster.loadState(state)

	assert.Equal(t, int64(42), cluster.Epoch)
	assert.Equal(t, 2, len(cluster.Nodes))

	selfNode := cluster.Nodes["self-id"]
	assert.NotNil(t, selfNode)

	otherNode := cluster.Nodes["other-id"]
	assert.NotNil(t, otherNode)
	assert.Equal(t, "127.0.0.1:6380", otherNode.Addr)
	assert.Equal(t, int64(2), otherNode.Epoch)
	assert.Equal(t, "other-id", otherNode.ID)

	assert.Equal(t, cluster.Nodes["self-id"], cluster.Slots[0])
	assert.Equal(t, cluster.Nodes["self-id"], cluster.Slots[8191])
	assert.Equal(t, cluster.Nodes["other-id"], cluster.Slots[8192])
	assert.Equal(t, cluster.Nodes["other-id"], cluster.Slots[16383])
}

func TestLoadState_Empty(t *testing.T) {
	cluster := &Cluster{
		Myself: NewNode("self-id", "127.0.0.1:6379"),
		Nodes:  make(map[string]*Node),
	}

	state := persistedClusterState{
		Epoch: 0,
		Nodes: nil,
		Slots: nil,
	}

	cluster.loadState(state)

	assert.Equal(t, int64(0), cluster.Epoch)
	assert.Equal(t, 0, len(cluster.Nodes))
	for i := range cluster.Slots {
		assert.Nil(t, cluster.Slots[i])
	}
}

func TestLoadState_FallbackToMyself(t *testing.T) {
	cluster := &Cluster{
		Myself: NewNode("self-id", "127.0.0.1:6379"),
		Nodes:  make(map[string]*Node),
	}

	state := persistedClusterState{
		Epoch: 1,
		Slots: []persistedSlotOwner{
			{Start: 0, End: 100, NodeID: "unknown-node"},
		},
	}

	cluster.loadState(state)

	for i := uint32(0); i <= 100; i++ {
		assert.Equal(t, cluster.Myself, cluster.Slots[i])
	}
}

func TestLoadState_UpdatesExistingNode(t *testing.T) {
	existingNode := NewNode("existing-id", "127.0.0.1:6379")
	existingNode.Flags = []string{"slave"}
	existingNode.Epoch = 1

	cluster := &Cluster{
		Myself: NewNode("self-id", "127.0.0.1:6379"),
		Nodes: map[string]*Node{
			"existing-id": existingNode,
		},
	}

	state := persistedClusterState{
		Epoch: 5,
		Nodes: map[string]*persistedNode{
			"existing-id": {
				ID:    "existing-id",
				Addr:  "127.0.0.1:6379",
				Flags: []string{"master"},
				Epoch: 10,
			},
		},
	}

	cluster.loadState(state)

	assert.Equal(t, int64(5), cluster.Epoch)
	updated := cluster.Nodes["existing-id"]
	assert.Equal(t, "existing-id", updated.ID)
	assert.Equal(t, "master", updated.Flags[0])
	assert.Equal(t, int64(10), updated.Epoch)
}

func TestLoadState_UsurpedSlots(t *testing.T) {
	t.Parallel()
	cluster := &Cluster{
		Myself:       NewNode("self-id", "127.0.0.1:6379"),
		Nodes:        make(map[string]*Node),
		usurpedSlots: make(map[string][]SlotRange),
	}

	state := persistedClusterState{
		UsurpedSlots: []persistedSlotOwner{
			{Start: 1000, End: 2000, NodeID: "failed-id"},
			{Start: 3000, End: 3000, NodeID: "failed-id"},
		},
	}

	cluster.loadState(state)

	ranges, ok := cluster.usurpedSlots["failed-id"]
	assert.True(t, ok)
	assert.Equal(t, 2, len(ranges))
	assert.Equal(t, uint32(1000), ranges[0].Start)
	assert.Equal(t, uint32(2000), ranges[0].End)
	assert.Equal(t, uint32(3000), ranges[1].Start)
}

func TestSaveLoad_UsurpedSlots_RoundTrip(t *testing.T) {
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	peer := NewNode("failed-id", "127.0.0.1:6380")
	cluster.Nodes["failed-id"] = peer
	cluster.usurpedSlots["failed-id"] = []SlotRange{{Start: 1000, End: 2000}}

	assert.NoError(t, cluster.SaveConfig())

	// Load into a fresh cluster backed by the same store
	reloaded := &Cluster{
		Myself:       NewNode("self-id", "127.0.0.1:6379"),
		Nodes:        make(map[string]*Node),
		Store:        cluster.Store,
		usurpedSlots: make(map[string][]SlotRange),
	}
	found, err := reloaded.LoadConfig()
	assert.NoError(t, err)
	assert.True(t, found)

	ranges, ok := reloaded.usurpedSlots["failed-id"]
	assert.True(t, ok)
	assert.Equal(t, 1, len(ranges))
	assert.Equal(t, uint32(1000), ranges[0].Start)
	assert.Equal(t, uint32(2000), ranges[0].End)
}

func TestPersistedNodeBusAddrRoundTrip(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	cluster.mu.Lock()
	cluster.Myself.SetBusAddr("127.0.0.1:26379")
	peer := NewNode("peer-bus", "127.0.0.1:6380")
	peer.SetBusAddr("127.0.0.1:26380")
	cluster.Nodes["peer-bus"] = peer
	cluster.mu.Unlock()

	assert.NoError(t, cluster.SaveConfig())

	reloaded := &Cluster{
		Myself:       NewNode(cluster.Myself.ID, "127.0.0.1:6379"),
		Nodes:        make(map[string]*Node),
		Store:        cluster.Store,
		usurpedSlots: make(map[string][]SlotRange),
	}
	found, err := reloaded.LoadConfig()
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "127.0.0.1:26379", reloaded.Myself.GetBusAddr())
	assert.Equal(t, "127.0.0.1:26380", reloaded.Nodes["peer-bus"].GetBusAddr())
}
