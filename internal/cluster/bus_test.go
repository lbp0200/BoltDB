package cluster

import (
	"bytes"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/zeebo/assert"
)

func TestBusAddrForPeer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input    string
		expected string
	}{
		{"127.0.0.1:6379", "127.0.0.1:16379"},
		{"10.0.0.1:3000", "10.0.0.1:13000"},
		{"[::1]:6379", "[::1]:16379"},
		{"no-port-string", "no-port-string"},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			result := busAddrForPeer(tc.input)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestWriteBusMsgWithoutPayload(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	conn := &mockConn{w: &buf}

	err := writeBusMsg(
		conn,
		"PING",
		"node123",
		nil,
	)
	assert.NoError(t, err)

	expected := "*2\r\n$4\r\nPING\r\n$7\r\nnode123\r\n"
	assert.Equal(t, expected, buf.String())
}

func TestWriteBusMsgWithPayload(t *testing.T) {
	t.Parallel()

	payload := &GossipPayload{
		Epoch: 42,
		Slots: "0-16383",
	}

	var buf bytes.Buffer
	conn := &mockConn{w: &buf}

	err := writeBusMsg(
		conn,
		"PONG",
		"node456",
		payload,
	)
	assert.NoError(t, err)

	data := buf.String()
	assert.True(t, strings.HasPrefix(data, "*3\r\n"))

	// Message format: *3\r\n$4\r\nPONG\r\n$7\r\nnode456\r\n$<len>\r\n<binary>\r\n
	parts := strings.Split(data, "\r\n")
	for i, p := range parts {
		if strings.HasPrefix(p, "G") || strings.HasPrefix(p, "J") {
			decoded, err := unmarshalGossipPayload([]byte(p))
			assert.NoError(t, err)
			assert.NotNil(t, decoded)
			assert.Equal(t, int64(42), decoded.Epoch)
			assert.Equal(t, "0-16383", decoded.Slots)
			return
		}
		_ = i
	}
	t.Fatal("gossip payload not found in bus message")
}

func TestFormatSlotsBrief(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ranges   []SlotRange
		expected string
	}{
		{nil, ""},
		{[]SlotRange{}, ""},
		{[]SlotRange{{Start: 0, End: 16383}}, "0-16383"},
		{[]SlotRange{{Start: 100, End: 200}}, "100-200"},
		{[]SlotRange{{Start: 0, End: 0}}, "0-0"},
		{[]SlotRange{{Start: 0, End: 10}, {Start: 20, End: 30}}, "2 ranges"},
		{[]SlotRange{{Start: 0, End: 10}, {Start: 20, End: 30}, {Start: 40, End: 50}}, "3 ranges"},
	}

	for i, tc := range tests {
		t.Run(fmt.Sprintf("case-%d", i), func(t *testing.T) {
			result := formatSlotsBrief(tc.ranges)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestClusterBusStartAdvertisesActualBusAddr(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	bus := NewClusterBus(t.Context(), cluster)
	assert.NoError(t, bus.Start("127.0.0.1", 0))
	defer bus.Stop()

	assert.Equal(t, bus.Addr(), cluster.Myself.GetBusAddr())
	assert.NotEqual(t, busAddrForPeer("127.0.0.1:0"), cluster.Myself.GetBusAddr())
}

func TestClusterBusConnectRetriesAfterInitialFailure(t *testing.T) {
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	bus := NewClusterBus(t.Context(), cluster)
	defer bus.Stop()

	reserve, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	addr := reserve.Addr().String()
	assert.NoError(t, reserve.Close())

	// Connect 返回即证明第一次 Dial 已失败；此后才恢复监听，确保后续
	// 成功连接只能来自重试，而不是首次 Dial 碰巧延迟成功。
	err = bus.Connect(addr, "delayed-peer")
	assert.Error(t, err)
	listener, err := net.Listen("tcp", addr)
	assert.NoError(t, err)
	defer listener.Close()

	accepted := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- conn
	}()

	select {
	case conn := <-accepted:
		defer conn.Close()
	case err := <-acceptErr:
		t.Fatalf("accept retried connection: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("cluster bus did not retry after the initial dial failure")
	}

	deadline := time.Now().Add(time.Second)
	for !bus.HasPeer("delayed-peer") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	assert.True(t, bus.HasPeer("delayed-peer"))
	assert.Equal(t, 1, bus.PeerCount())
}

func TestClusterBusReconnectDedupAndDisconnect(t *testing.T) {
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	bus := NewClusterBus(t.Context(), cluster)
	defer bus.Stop()

	reserve, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	addr := reserve.Addr().String()
	assert.NoError(t, reserve.Close())
	assert.Error(t, bus.Connect(addr, "pending-peer"))
	assert.Error(t, bus.Connect(addr, "pending-peer"))

	bus.mu.RLock()
	pending := len(bus.reconnects)
	bus.mu.RUnlock()
	assert.Equal(t, 1, pending)
	bus.Disconnect("pending-peer")
	bus.mu.RLock()
	pending = len(bus.reconnects)
	bus.mu.RUnlock()
	assert.Equal(t, 0, pending)
}

func TestClusterBusReconnectAttemptsBounded(t *testing.T) {
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	bus := NewClusterBus(t.Context(), cluster)
	defer bus.Stop()

	reserve, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	addr := reserve.Addr().String()
	assert.NoError(t, reserve.Close())
	assert.Error(t, bus.Connect(addr, "bounded-peer"))

	exhausted := testutil.Poll(t.Context(), 5*time.Second, func() bool {
		bus.mu.RLock()
		defer bus.mu.RUnlock()
		_, pending := bus.reconnects["bounded-peer"]
		return !pending
	})
	assert.True(t, exhausted)
}

func TestClusterBusReconnectStopCancelsPending(t *testing.T) {
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	bus := NewClusterBus(t.Context(), cluster)

	reserve, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	addr := reserve.Addr().String()
	assert.NoError(t, reserve.Close())
	assert.Error(t, bus.Connect(addr, "stopped-peer"))
	bus.Stop()

	bus.mu.RLock()
	pending := len(bus.reconnects)
	bus.mu.RUnlock()
	assert.Equal(t, 0, pending)
	listener, err := net.Listen("tcp", addr)
	assert.NoError(t, err)
	defer listener.Close()
	assert.NoError(t, listener.(*net.TCPListener).SetDeadline(time.Now().Add(150*time.Millisecond)))
	conn, err := listener.Accept()
	if err == nil {
		_ = conn.Close()
		t.Fatal("stopped bus dialed a pending reconnect")
	}
	assert.Error(t, err)
}

func TestClusterBusSlotOwnerUsesPerSlotEpoch(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()
	bus := NewClusterBus(t.Context(), cluster)
	defer bus.Stop()
	peer := NewNode("per-slot-epoch-peer", "127.0.0.1:7002")
	peer.EnsureMasterFlag()
	cluster.AddNode(peer)

	const slot = uint32(500)
	cluster.Myself.SetEpoch(100)
	cluster.slotEpochs[slot] = 1
	peer.SetEpoch(2)
	dirty := bus.ApplyGossipPayloadFrom(peer.ID, &GossipPayload{
		Epoch: 2,
		SlotOwners: []SlotOwnerEntry{{
			NodeID: peer.ID,
			Epoch:  2,
			Ranges: []SlotOwnerRange{{Start: slot, End: slot}},
		}},
	})
	assert.True(t, dirty)
	assert.Equal(t, peer, cluster.GetSlotOwner(slot))
	assert.Equal(t, int64(2), cluster.slotEpochs[slot])
	assert.False(t, cluster.Myself.HasSlot(slot))
	assert.True(t, peer.HasSlot(slot))

	// A stale claim must not move the slot back, even when the claiming
	// node has a much larger node-wide epoch from unrelated assignments.
	dirty = bus.ApplyGossipPayloadFrom(cluster.Myself.ID, &GossipPayload{
		Epoch: 100,
		SlotOwners: []SlotOwnerEntry{{
			NodeID: cluster.Myself.ID,
			Epoch:  1,
			Ranges: []SlotOwnerRange{{Start: slot, End: slot}},
		}},
	})
	assert.False(t, dirty)
	assert.Equal(t, peer, cluster.GetSlotOwner(slot))
}

func TestNodeBusAddrPrefersAdvertisedAddr(t *testing.T) {
	t.Parallel()
	node := NewNode("node1", "127.0.0.1:6380")
	assert.Equal(t, "127.0.0.1:16380", node.GetBusAddr())
	node.SetBusAddr("127.0.0.1:26380")
	assert.Equal(t, "127.0.0.1:26380", node.GetBusAddr())
	assert.Equal(t, "127.0.0.1:26380", nodeBusAddrLocked(node.BusAddr, node.Addr))
}

func TestNewClusterBus(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)
	assert.NotNil(t, bus)
	assert.NotNil(t, bus.ctx)
	assert.NotNil(t, bus.peers)
	assert.Equal(t, cluster, bus.cluster)
}

func TestClusterBusSaveIfDirtyConcurrent(t *testing.T) {
	t.Parallel()
	cl, cleanup := setupTestCluster(t)
	defer cleanup()
	bus := NewClusterBus(t.Context(), cl)

	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 50 {
				bus.saveIfDirty(true)
			}
		})
	}
	wg.Wait()
}

func TestClusterBusStartStop(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	err := bus.Start("127.0.0.1", 0)
	assert.NoError(t, err)

	addr := bus.Addr()
	assert.True(t, strings.Contains(addr, "127.0.0.1:"))

	conn, err := net.Dial("tcp", addr)
	assert.NoError(t, err)
	_ = conn.Close()

	bus.Stop()

	_, err = net.Dial("tcp", addr)
	assert.True(t, err != nil)
}

func TestClusterBusDoubleStop(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)
	err := bus.Start("127.0.0.1", 0)
	assert.NoError(t, err)

	bus.Stop()
	bus.Stop() // second Stop must be idempotent — no panic, no deadlock

	// Verify bus is stopped: listener address should be closed
	addr := bus.Addr()
	if addr != "" {
		_, err := net.Dial("tcp", addr)
		assert.Error(t, err)
	}
}

func TestBuildGossipPayload(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	// Clear default all-slots and assign a specific range
	cluster.Myself.Slots = []SlotRange{{Start: 0, End: 1000}}

	bus := NewClusterBus(t.Context(), cluster)
	payload := bus.BuildGossipPayload()

	assert.NotNil(t, payload)
	assert.Equal(t, cluster.Epoch, payload.Epoch)
	assert.Equal(t, "0-1000", payload.Slots)

	foundMyself := false
	for _, entry := range payload.SlotOwners {
		if entry.NodeID == cluster.Myself.ID {
			foundMyself = true
			assert.Equal(t, 1, len(entry.Ranges))
			assert.Equal(t, uint32(0), entry.Ranges[0].Start)
			assert.Equal(t, uint32(1000), entry.Ranges[0].End)
		}
	}
	assert.True(t, foundMyself)

	assert.Equal(t, 0, len(payload.PFail))
}

func TestBuildGossipPayloadWithPFail(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	peer := NewNode("peer1", "127.0.0.1:6380")
	peer.Flags = []string{FlagPFail}
	peer.Epoch = 5
	cluster.Nodes["peer1"] = peer

	bus := NewClusterBus(t.Context(), cluster)
	payload := bus.BuildGossipPayload()

	assert.NotNil(t, payload)
	// PFail list
	assert.Equal(t, 1, len(payload.PFail))
	assert.Equal(t, "peer1", payload.PFail[0])

	// Gossip section contains the PFAIL node with flags
	assert.Equal(t, 1, len(payload.Nodes))
	assert.Equal(t, "peer1", payload.Nodes[0].ID)
	assert.Equal(t, "127.0.0.1:6380", payload.Nodes[0].Addr)
	assert.Equal(t, int64(5), payload.Nodes[0].Epoch)
	foundPFailFlag := slices.Contains(payload.Nodes[0].Flags, FlagPFail)
	assert.True(t, foundPFailFlag)
}

func TestApplyGossipPayloadSlotReconciliation(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	payload := &GossipPayload{
		Epoch: 1,
		SlotOwners: []SlotOwnerEntry{
			{
				NodeID: "peer1",
				Epoch:  1,
				Ranges: []SlotOwnerRange{
					{Start: 0, End: 100},
				},
			},
		},
	}

	peer1 := NewNode("peer1", "127.0.0.1:6380")
	cluster.Nodes["peer1"] = peer1

	dirty := bus.ApplyGossipPayloadFrom("peer1", payload)
	assert.True(t, dirty)

	assert.Equal(t, peer1, cluster.Slots[0])
	assert.Equal(t, peer1, cluster.Slots[100])
	assert.Equal(t, cluster.Myself, cluster.Slots[101])
}

func TestApplyGossipPayloadEpoch(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	payload := &GossipPayload{Epoch: 100}
	dirty := bus.ApplyGossipPayloadFrom("peer1", payload)
	assert.False(t, dirty)
	assert.Equal(t, int64(100), cluster.Epoch)

	payload2 := &GossipPayload{Epoch: 50}
	dirty = bus.ApplyGossipPayloadFrom("peer1", payload2)
	assert.False(t, dirty)
	assert.Equal(t, int64(100), cluster.Epoch)
}

func TestApplyGossipPayloadPfailPromotion(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	peer1 := NewNode("peer1", "127.0.0.1:6380")
	peer2 := NewNode("peer2", "127.0.0.1:6381")
	cluster.Nodes["peer1"] = peer1
	cluster.Nodes["peer2"] = peer2

	// Assign peer2 some slots and clear them from Myself
	for i := uint32(1000); i <= 2000; i++ {
		cluster.Slots[i] = peer2
	}
	peer2.AddSlotRange(1000, 2000)
	cluster.Myself.Slots = []SlotRange{{Start: 0, End: 999}, {Start: 2001, End: 16383}}

	// FAIL promotion requires local PFAIL detection (MarkPFail) plus enough
	// peer reports. With 2 non-self nodes, threshold=1 (one peer report +
	// local vote = majority), so peer1's single report promotes peer2.
	peer2.MarkPFail()
	payload := &GossipPayload{PFail: []string{"peer2"}}

	dirty := bus.ApplyGossipPayloadFrom("peer1", payload)
	assert.True(t, dirty)
	assert.True(t, peer2.hasFailFlag())

	// Verify peer2's slots were reassigned to Myself
	for i := uint32(1000); i <= 2000; i++ {
		assert.Equal(t, cluster.Myself, cluster.Slots[i])
	}
}

func TestHasPeer(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)
	assert.False(t, bus.HasPeer("peer1"))

	bus.registerPeer("peer1", &mockConn{}, nil)
	assert.True(t, bus.HasPeer("peer1"))

	bus.registerPeer("peer2", &mockConn{}, nil)
	assert.True(t, bus.HasPeer("peer1"))
	assert.True(t, bus.HasPeer("peer2"))

	bus.removePeerIfMatch("unknown", &mockConn{})
	assert.True(t, bus.HasPeer("peer1"))

	bus.removePeerIfMatch("peer1", &mockConn{})
	assert.True(t, bus.HasPeer("peer1")) // wrong conn, not removed
}

func TestApplyGossipPayloadGossipSection(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	payload := &GossipPayload{
		Nodes: []GossipNodeInfo{
			{
				ID:    "newpeer",
				Addr:  "127.0.0.1:6390",
				Epoch: 5,
				Flags: []string{"master"},
			},
		},
	}

	dirty := bus.ApplyGossipPayloadFrom("peer1", payload)
	assert.False(t, dirty)

	node := cluster.GetNodeByID("newpeer")
	assert.NotNil(t, node)
	assert.Equal(t, "127.0.0.1:6390", node.Addr)

	payload2 := &GossipPayload{
		Nodes: []GossipNodeInfo{
			{
				ID:    "newpeer",
				Addr:  "127.0.0.1:6390",
				Epoch: 10,
				Flags: []string{"master"},
			},
		},
	}
	dirty = bus.ApplyGossipPayloadFrom("peer1", payload2)
	assert.False(t, dirty)
	assert.Equal(t, int64(10), node.Epoch)
}

func TestApplyGossipPayloadSlotsHigherEpoch(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	peer1 := NewNode("peer1", "127.0.0.1:6380")
	cluster.Nodes["peer1"] = peer1

	cluster.Slots[0] = peer1
	peer1.Epoch = 5

	peer2 := NewNode("peer2", "127.0.0.1:6381")
	cluster.Nodes["peer2"] = peer2

	// Payload with higher epoch than current owner
	payload := &GossipPayload{
		SlotOwners: []SlotOwnerEntry{
			{
				NodeID: "peer2",
				Epoch:  10,
				Ranges: []SlotOwnerRange{
					{Start: 0, End: 0},
				},
			},
		},
	}

	dirty := bus.ApplyGossipPayloadFrom("peer2", payload)
	assert.True(t, dirty)
	assert.Equal(t, peer2, cluster.Slots[0])

	// Set peer2's epoch to reflect the high epoch assignment
	peer2.Epoch = 10

	// Payload with lower epoch should not overwrite
	payload2 := &GossipPayload{
		SlotOwners: []SlotOwnerEntry{
			{
				NodeID: "peer1",
				Epoch:  5,
				Ranges: []SlotOwnerRange{
					{Start: 0, End: 0},
				},
			},
		},
	}
	dirty = bus.ApplyGossipPayloadFrom("peer1", payload2)
	assert.False(t, dirty)
	assert.Equal(t, peer2, cluster.Slots[0])
}

func TestBusPeerCount(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)
	assert.Equal(t, 0, bus.PeerCount())

	bus.registerPeer("peer1", &mockConn{}, nil)
	assert.Equal(t, 1, bus.PeerCount())

	bus.registerPeer("peer1", &mockConn{}, nil)
	assert.Equal(t, 1, bus.PeerCount())

	bus.removePeerIfMatch("peer1", &mockConn{})
	assert.Equal(t, 1, bus.PeerCount())

	conn := &mockConn{}
	bus.registerPeer("peer2", conn, nil)
	bus.removePeerIfMatch("peer2", conn)
	assert.Equal(t, 1, bus.PeerCount())
}

// mockConn implements net.Conn using bytes.Buffer for testing.
type mockConn struct {
	w      *bytes.Buffer
	r      *bytes.Buffer
	closed bool
}

func (m *mockConn) Read(b []byte) (int, error) {
	if m.r == nil {
		return 0, nil
	}
	return m.r.Read(b)
}

func (m *mockConn) Write(b []byte) (int, error) {
	if m.w == nil {
		return len(b), nil
	}
	return m.w.Write(b)
}

func (m *mockConn) Close() error {
	m.closed = true
	return nil
}

func (m *mockConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(
		127,
		0,
		0,
		1,
	), Port: 1234}
}
func (m *mockConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(
		127,
		0,
		0,
		1,
	), Port: 5678}
}
func (m *mockConn) SetDeadline(time.Time) error      { return nil }
func (m *mockConn) SetReadDeadline(time.Time) error  { return nil }
func (m *mockConn) SetWriteDeadline(time.Time) error { return nil }

// TestApplyGossipPayloadFailRecoveryDirect verifies a FAIL node recovering via
// direct PONG gets its fail flag cleared and its usurped slots returned (P3).
func TestApplyGossipPayloadFailRecoveryDirect(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	peer1 := NewNode("peer1", "127.0.0.1:6380")
	peer2 := NewNode("peer2", "127.0.0.1:6381")
	cluster.Nodes["peer1"] = peer1
	cluster.Nodes["peer2"] = peer2

	// Assign peer2 some slots and clear them from Myself
	for i := uint32(1000); i <= 2000; i++ {
		cluster.Slots[i] = peer2
	}
	peer2.AddSlotRange(1000, 2000)
	cluster.Myself.Slots = []SlotRange{{Start: 0, End: 999}, {Start: 2001, End: 16383}}

	// FAIL promotion (local PFAIL detection + single peer report, P5)
	peer2.MarkPFail()
	payload := &GossipPayload{PFail: []string{"peer2"}}
	dirty := bus.ApplyGossipPayloadFrom("peer1", payload)
	assert.True(t, dirty)
	assert.True(t, peer2.hasFailFlag())
	for i := uint32(1000); i <= 2000; i++ {
		assert.Equal(t, cluster.Myself, cluster.Slots[i])
	}
	assert.Equal(t, 1, len(cluster.usurpedSlots["peer2"]))

	// 回归：usurp 路径必须同步 node.Slots 字段（CLUSTER NODES 显示与
	// BuildGossipPayload 广播都基于它；2026-08-06 曾观察到接管方行
	// 不显示新槽位，AddSlotRange 同步后修复）。
	assert.True(t, cluster.Myself.HasSlot(1000))
	assert.True(t, cluster.Myself.HasSlot(1500))
	assert.True(t, cluster.Myself.HasSlot(2000))
	nodesOut := strings.Join(cluster.GetClusterNodes(), "\n")
	assert.True(t, strings.Contains(nodesOut, "1000-2000"))

	// peer2 recovers: sends a PONG over the bus
	aliveDirty := bus.handlePONG("peer2")
	assert.True(t, aliveDirty)

	assert.False(t, peer2.hasFailFlag())
	for i := uint32(1000); i <= 2000; i++ {
		assert.Equal(t, peer2, cluster.Slots[i])
	}
	// Usurp record cleared
	_, ok := cluster.usurpedSlots["peer2"]
	assert.False(t, ok)
	// Myself's slot ranges rebuilt: 1000-2000 no longer owned by self
	assert.False(t, cluster.Myself.HasSlot(1000))
	assert.False(t, cluster.Myself.HasSlot(2000))
	assert.True(t, cluster.Myself.HasSlot(999))
	assert.True(t, cluster.Myself.HasSlot(2001))
}

// TestApplyGossipPayloadFailRecoveryViaGossip verifies indirect recovery:
// a peer's gossip reporting a fresh PongRecv for a FAIL node clears the flag
// and returns the usurped slots (P3).
func TestApplyGossipPayloadFailRecoveryViaGossip(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	peer1 := NewNode("peer1", "127.0.0.1:6380")
	peer2 := NewNode("peer2", "127.0.0.1:6381")
	cluster.Nodes["peer1"] = peer1
	cluster.Nodes["peer2"] = peer2

	for i := uint32(1000); i <= 2000; i++ {
		cluster.Slots[i] = peer2
	}
	peer2.AddSlotRange(1000, 2000)
	cluster.Myself.Slots = []SlotRange{{Start: 0, End: 999}, {Start: 2001, End: 16383}}

	// FAIL promotion (local PFAIL detection + single peer report, P5)
	peer2.MarkPFail()
	dirty := bus.ApplyGossipPayloadFrom("peer1", &GossipPayload{PFail: []string{"peer2"}})
	assert.True(t, dirty)
	assert.True(t, peer2.hasFailFlag())

	// peer1 gossips that peer2 just responded (fresh PongRecv)
	now := time.Now().UnixMilli()
	dirty = bus.ApplyGossipPayloadFrom("peer1", &GossipPayload{
		Nodes: []GossipNodeInfo{
			{ID: "peer2", Addr: "127.0.0.1:6381", PongRecv: now},
		},
	})
	assert.True(t, dirty)
	assert.False(t, peer2.hasFailFlag())
	for i := uint32(1000); i <= 2000; i++ {
		assert.Equal(t, peer2, cluster.Slots[i])
	}
	_, ok := cluster.usurpedSlots["peer2"]
	assert.False(t, ok)
}

// TestApplyGossipPayloadOwnSlotEntryArbitration verifies that a gossip entry
// claiming slots for MYSELF participates in epoch arbitration. Without this,
// a FAIL-recovered node can never correct its own polluted view (P3): the
// usurper's higher-epoch broadcast overwrote its local slot map, and the
// later "self owns" broadcast was skipped by the old `continue`.
func TestApplyGossipPayloadOwnSlotEntryArbitration(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	peer1 := NewNode("peer1", "127.0.0.1:6380")
	cluster.Nodes["peer1"] = peer1
	cluster.Nodes[cluster.Myself.ID] = cluster.Myself

	// Local view polluted by the usurper: slot 5000 currently points to peer1
	// (as if peer1's higher-epoch FAIL takeover broadcast had been applied).
	cluster.Slots[5000] = peer1
	cluster.Myself.Slots = []SlotRange{} // self lost the slot locally

	// Now a peer broadcasts that WE own slot 5000 with a higher epoch
	// (this is what recoverFailedNode's epoch bump produces on the usurper).
	peer1.SetEpoch(1)
	cluster.Myself.SetEpoch(0)
	payload := &GossipPayload{
		SlotOwners: []SlotOwnerEntry{
			{
				NodeID: cluster.Myself.ID,
				Epoch:  10,
				Ranges: []SlotOwnerRange{
					{Start: 5000, End: 5000},
				},
			},
		},
	}

	dirty := bus.ApplyGossipPayloadFrom("peer1", payload)
	assert.True(t, dirty)
	assert.Equal(t, cluster.Myself, cluster.Slots[5000])

	// Lower-epoch self entry must NOT steal a slot owned by a peer.
	cluster.Slots[6000] = peer1
	dirty = bus.ApplyGossipPayloadFrom("peer1", &GossipPayload{
		SlotOwners: []SlotOwnerEntry{
			{
				NodeID: cluster.Myself.ID,
				Epoch:  1, // lower than peer1's epoch
				Ranges: []SlotOwnerRange{
					{Start: 6000, End: 6000},
				},
			},
		},
	})
	assert.False(t, dirty)
	assert.Equal(t, peer1, cluster.Slots[6000])
}

// TestApplyGossipPayloadStalePongNoRecovery verifies that a stale PongRecv in
// gossip does NOT trigger recovery (keeps FAIL flag and usurped slots).
func TestApplyGossipPayloadStalePongNoRecovery(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	peer1 := NewNode("peer1", "127.0.0.1:6380")
	peer2 := NewNode("peer2", "127.0.0.1:6381")
	cluster.Nodes["peer1"] = peer1
	cluster.Nodes["peer2"] = peer2

	for i := uint32(1000); i <= 2000; i++ {
		cluster.Slots[i] = peer2
	}
	peer2.AddSlotRange(1000, 2000)
	cluster.Myself.Slots = []SlotRange{{Start: 0, End: 999}, {Start: 2001, End: 16383}}

	// FAIL promotion (local PFAIL detection + single peer report, P5)
	peer2.MarkPFail()
	dirty := bus.ApplyGossipPayloadFrom("peer1", &GossipPayload{PFail: []string{"peer2"}})
	assert.True(t, dirty)

	// Stale PongRecv (older than failTimeout) must not recover the node
	stale := time.Now().UnixMilli() - failTimeout.Milliseconds() - 1000
	dirty = bus.ApplyGossipPayloadFrom("peer1", &GossipPayload{
		Nodes: []GossipNodeInfo{
			{ID: "peer2", Addr: "127.0.0.1:6381", PongRecv: stale},
		},
	})
	assert.False(t, dirty)
	assert.True(t, peer2.hasFailFlag())
	for i := uint32(1000); i <= 2000; i++ {
		assert.Equal(t, cluster.Myself, cluster.Slots[i])
	}
}

// TestApplyGossipPayloadPreservesMigrationOnUnownedClaim 回归：
// 对端在同一 epoch 也自称拥有全部槽位（新启动节点默认如此）时，它的 gossip
// 不能清掉本节点正在进行的 MIGRATING 状态——否则迁移期间写围栏失效，
// 并发写会覆盖 seed 并被 Phase-1 拷到目标节点（TestClusterMigrateSlotUnderLoad）。
func TestApplyGossipPayloadPreservesMigrationOnUnownedClaim(t *testing.T) {
	t.Parallel()
	cluster, cleanup := setupTestCluster(t)
	defer cleanup()

	bus := NewClusterBus(t.Context(), cluster)

	peer := NewNode("peer", "127.0.0.1:6380")
	cluster.Nodes["peer"] = peer

	const slot = uint32(1234)
	cluster.SetSlotMigrating(slot, "peer")
	assert.True(t, cluster.IsMigratingSlot(slot))

	// 同 epoch 的“对端拥有全部槽位”声明：仲裁不通过（owner 不变），不得清 MIGRATING
	dirty := bus.ApplyGossipPayloadFrom("peer", &GossipPayload{
		SlotOwners: []SlotOwnerEntry{{
			NodeID: "peer",
			Epoch:  0,
			Ranges: []SlotOwnerRange{{Start: 0, End: SlotCount - 1}},
		}},
	})
	assert.False(t, dirty)
	assert.True(t, cluster.IsMigratingSlot(slot))

	// 更高 epoch 真正改变 owner 的声明：仍应清掉 MIGRATING
	peer.SetEpoch(5)
	dirty = bus.ApplyGossipPayloadFrom("peer", &GossipPayload{
		SlotOwners: []SlotOwnerEntry{{
			NodeID: "peer",
			Epoch:  5,
			Ranges: []SlotOwnerRange{{Start: slot, End: slot}},
		}},
	})
	assert.True(t, dirty)
	assert.Equal(t, peer, cluster.Slots[slot])
	assert.False(t, cluster.Myself.IsMigratingSlot(slot))
}
