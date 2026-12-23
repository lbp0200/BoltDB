package integration

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/cluster"
	"github.com/lbp0200/BoltDB/internal/server"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/redis/go-redis/v9"
	"github.com/zeebo/assert"
)

const (
	clusterSoakDefaultDuration = 5 * time.Minute
	clusterSoakMaxDuration     = 48 * time.Hour
	clusterSoakDefaultNodes    = 3
	clusterSoakDefaultWriters  = 10
	clusterSoakMaxAttempts     = 3
)

func getClusterSoakDuration() time.Duration {
	s := os.Getenv("SOAK_CLUSTER_DURATION")
	if s == "" {
		return clusterSoakDefaultDuration
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return clusterSoakDefaultDuration
	}
	if d > clusterSoakMaxDuration {
		return clusterSoakMaxDuration
	}
	return d
}

func getClusterSoakNodes() int {
	s := os.Getenv("SOAK_CLUSTER_NODES")
	if s == "" {
		return clusterSoakDefaultNodes
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 2 {
		return clusterSoakDefaultNodes
	}
	if n > 10 {
		return 10
	}
	return n
}

func getClusterSoakWriters() int {
	s := os.Getenv("SOAK_CLUSTER_WRITERS")
	if s == "" {
		return clusterSoakDefaultWriters
	}
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return clusterSoakDefaultWriters
	}
	if n > 100 {
		return 100
	}
	return n
}

type clusterSoakNode struct {
	db       *store.BotreonStore
	handler  *server.Handler
	listener net.Listener
	client   *redis.Client
	nodeID   string
	port     int
	cl       *cluster.Cluster
}

type clusterSoakEnv struct {
	nodes   []*clusterSoakNode
	cleanup func()
}

func setupClusterSoak(t *testing.T, nodeCount int) *clusterSoakEnv {
	t.Helper()

	nodes := make([]*clusterSoakNode, nodeCount)

	for i := range nodeCount {
		dbPath := t.TempDir()
		db, err := store.NewBotreonStore(dbPath)
		assert.NoError(t, err)

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		assert.NoError(t, err)

		tcpAddr := ln.Addr().(*net.TCPAddr)

		cl, err := cluster.NewCluster(
			t.Context(),
			db,
			"",
			tcpAddr.String(),
		)
		assert.NoError(t, err)

		h := &server.Handler{
			Db:      db,
			Cluster: cl,
		}

		go func() { _ = h.ServeTCP(ln) }()

		err = cl.Bus.Start("127.0.0.1", tcpAddr.Port)
		assert.NoError(t, err)

		gossipCtx := t.Context()
		cl.Gossip = cluster.NewGossiper(gossipCtx, cl)
		cl.Gossip.Start()

		cli := redis.NewClient(&redis.Options{Addr: tcpAddr.String()})
		time.Sleep(100 * time.Millisecond)

		pingCtx, pingCancel := context.WithTimeout(t.Context(), 5*time.Second)
		_, err = cli.Ping(pingCtx).Result()
		pingCancel()
		assert.NoError(t, err)

		nodeID, err := cli.Do(t.Context(), "CLUSTER", "MYID").Result()
		assert.NoError(t, err)

		nodes[i] = &clusterSoakNode{
			db: db, handler: h, listener: ln, client: cli,
			nodeID: fmt.Sprintf("%v", nodeID), port: tcpAddr.Port, cl: cl,
		}
	}

	// MEET: node0 connects to all others
	for i := 1; i < nodeCount; i++ {
		_, err := nodes[0].client.Do(
			t.Context(),
			"CLUSTER",
			"MEET",
			"127.0.0.1",
			strconv.Itoa(nodes[i].port),
		).Result()
		assert.NoError(t, err)
	}

	// Wait for gossip: bus connection + initial PING/PONG + node info exchange
	time.Sleep(3 * time.Second)

	// Assign slots to each node in round-robin ranges
	for i, n := range nodes {
		// Clear default all-slots assignment
		_ = n.client.Do(t.Context(), "CLUSTER", "FLUSHSLOTS")

		start := uint32(cluster.SlotCount / nodeCount * i)
		end := uint32(cluster.SlotCount / nodeCount * (i + 1))
		if i == nodeCount-1 {
			end = cluster.SlotCount
		}
		batchAssignSlots(
			t,
			n.client,
			int(start),
			int(end),
		)
	}

	// Wait for gossip to propagate slot ownership
	time.Sleep(3 * time.Second)

	// Verify cluster view convergence: all nodes should see total assigned slots
	verifyClusterConvergence(t, nodes, nodeCount)

	cleanup := func() {
		for _, n := range nodes {
			n.client.Close()
			if n.cl.Gossip != nil {
				n.cl.Gossip.Stop()
			}
			n.cl.Bus.Stop()
			n.handler.Shutdown()
			_ = n.listener.Close()
			_ = n.db.Close()
		}
	}

	return &clusterSoakEnv{nodes: nodes, cleanup: cleanup}
}

func batchAssignSlots(t *testing.T, cli *redis.Client, start, end int) {
	t.Helper()
	batchSize := 500
	for s := start; s < end; s += batchSize {
		e := min(s+batchSize, end)
		args := []any{"CLUSTER", "ADDSLOTS"}
		for slot := s; slot < e; slot++ {
			args = append(args, strconv.Itoa(slot))
		}
		_, err := cli.Do(t.Context(), args...).Result()
		if err != nil && !strings.Contains(err.Error(), "already") {
			t.Logf(
				"ADDSLOTS %d-%d: %v",
				s,
				e-1,
				err,
			)
		}
	}
}

func verifyClusterConvergence(t *testing.T, nodes []*clusterSoakNode, expected int) {
	t.Helper()
	time.Sleep(2 * time.Second)
	for _, n := range nodes {
		info, err := n.client.Do(t.Context(), "CLUSTER", "INFO").Result()
		if err != nil {
			continue
		}
		infoStr := fmt.Sprintf("%v", info)
		if !strings.Contains(infoStr, fmt.Sprintf("cluster_known_nodes:%d", expected)) {
			t.Logf("node %s not yet converged: %s", n.nodeID[:8], infoStr)
		}
	}
}

// nodeForSlot returns the node index that should own the given slot.
func nodeForSlot(slot uint32, nodeCount int) int {
	return int(uint64(slot) * uint64(nodeCount) / uint64(cluster.SlotCount))
}

// TestClusterSoak runs a long-duration cluster stability test with
// concurrent writers, periodic slot reassignment, and node isolation.
//
// Usage:
//
//	go test -race -timeout 30m ./cmd/integration/ -run TestClusterSoak
//	SOAK_CLUSTER_DURATION=3h go test -race -timeout 4h ./cmd/integration/ -run TestClusterSoak
//	SOAK_CLUSTER_NODES=5 SOAK_CLUSTER_WRITERS=20 go test -race -timeout 30m ./cmd/integration/ -run TestClusterSoak
func TestClusterSoak(t *testing.T) {
	// Must not t.Parallel: leak check uses process-wide NumGoroutine.
	if testing.Short() {
		t.Skip("skipping cluster soak test in short mode")
	}

	nodeCount := getClusterSoakNodes()
	duration := getClusterSoakDuration()
	writers := getClusterSoakWriters()

	t.Logf(
		"soak-cluster: nodes=%d, duration=%v, writers=%d",
		nodeCount,
		duration,
		writers,
	)
	t.Logf("soak-cluster: set SOAK_CLUSTER_DURATION (e.g. 3h), SOAK_CLUSTER_NODES, SOAK_CLUSTER_WRITERS")

	env := setupClusterSoak(t, nodeCount)

	baseline := runtime.NumGoroutine()

	// Pressure monitor on the first node's DB
	pm := NewPressureMonitor(env.nodes[0].db, nil)
	pm.EnableTemporalAnalysis()
	if jdir := os.Getenv("SOAK_JSONL_DIR"); jdir != "" {
		_ = os.MkdirAll(jdir, 0755)
		jpath := jdir + fmt.Sprintf("/soak-cluster-%s.jsonl", time.Now().Format("20060102-150405"))
		_ = pm.SetJSONLPath(jpath)
	}
	soakCtx, soakCancel := context.WithTimeout(t.Context(), duration)
	defer soakCancel()
	pm.Start(soakCtx, 30*time.Second)

	errCh := make(chan error, writers*10+10)
	var wg sync.WaitGroup

	// Writer goroutines: each uses a regular client to write to all nodes
	for i := range writers {
		wg.Go(func() {
			id := i
			defer func() {
				if r := recover(); r != nil {
					errCh <- fmt.Errorf("writer %d panicked: %v", id, r)
				}
			}()
			runClusterSoakWriter(
				soakCtx,
				env,
				id,
				errCh,
			)
		})
	}

	// Slot chaos goroutine: periodically reassign slot ranges between nodes
	chaosInterval := max(duration/10, 10*time.Second)
	wg.Go(func() {
		runClusterSlotChaos(
			soakCtx,
			t,
			env,
			chaosInterval,
			errCh,
		)
	})

	// Drain errors
	var errs []error
	errsDone := make(chan struct{})
	go func() {
		for err := range errCh {
			errs = append(errs, err)
		}
		close(errsDone)
	}()

	wg.Wait()
	close(errCh)
	<-errsDone
	if len(errs) > 0 {
		t.Errorf("soak-cluster: %d errors during run (first 10 shown):", len(errs))
		for i, err := range errs {
			if i >= 10 {
				break
			}
			t.Errorf("  %v", err)
		}
	}

	// Pressure summary + degradation check
	pm.LogSummary(t)
	level := pm.CheckDegradation(t, DefaultDegradationAssertion(), baseline)
	t.Logf("soak-cluster: degradation level: %s", level)

	// Health score
	health := pm.HealthScore(baseline)
	t.Log(health.String())

	// Temporal analysis
	if ta := pm.TemporalAnalysis(); ta.Trajectory != TrajectoryInsufficientData {
		t.Log(ta.FormatReport())
	}

	// Basin analysis
	ba := pm.BasinAnalysis()
	t.Log(ba.FormatReport())

	// Stop soak context so PressureMonitor stops sampling
	soakCancel()
	pm.Wait()

	// Clean up all nodes: stop gossip/bus, shutdown handler, close DB
	env.cleanup()

	// Goroutine leak check
	time.Sleep(500 * time.Millisecond)
	final := runtime.NumGoroutine()
	leak := final - baseline
	t.Logf(
		"soak-cluster: goroutine delta=%d (baseline=%d, final=%d)",
		leak,
		baseline,
		final,
	)
	if leak > 30 {
		t.Errorf(
			"goroutine leak after soak-cluster: %d (baseline=%d, final=%d)",
			leak,
			baseline,
			final,
		)
	}
}

func runClusterSoakWriter(ctx context.Context, env *clusterSoakEnv, id int, errCh chan<- error) {
	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()+int64(id)), 0x9e3779b97f4a7c15))

	// Build initial slot→node mapping via CLUSTER SLOTS
	slotMap := refreshSlotMap(ctx, env)

	for ctx.Err() == nil {
		tag := uint32(rng.IntN(cluster.SlotCount))
		key, slot := newClusterSoakKey(tag, id, rng.Int64())
		value := fmt.Sprintf("val-%d-%d", id, rng.Int64())

		var err error
		_, slotMap, err = runClusterSoakCommand(
			ctx,
			env,
			id,
			slot,
			key,
			"SET",
			slotMap,
			func(cli *redis.Client) (string, error) {
				return "", cli.Set(ctx, key, value, 0).Err()
			},
		)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			errCh <- fmt.Errorf("SET: %w", err)
			continue
		}

		if ctx.Err() != nil {
			return
		}
		var got string
		got, slotMap, err = runClusterSoakCommand(
			ctx,
			env,
			id,
			slot,
			key,
			"GET after SET",
			slotMap,
			func(cli *redis.Client) (string, error) {
				return cli.Get(ctx, key).Result()
			},
		)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			errCh <- fmt.Errorf("GET after SET: %w", err)
		} else if got != value {
			errCh <- fmt.Errorf("value mismatch: got %q, want %q", got, value)
		}

		// Periodically refresh slot map
		if rng.IntN(100) < 5 {
			slotMap = refreshSlotMap(ctx, env)
		}

		if rng.IntN(10) < 3 {
			time.Sleep(time.Duration(rng.IntN(20)) * time.Millisecond)
		}
	}
}

func newClusterSoakKey(tag uint32, writerID int, nonce int64) (string, uint32) {
	key := fmt.Sprintf("{%d}:soak:%d:%d", tag, writerID, nonce)
	return key, cluster.Slot(key)
}

func TestClusterSoakKeyUsesActualHashSlot(t *testing.T) {
	t.Parallel()
	key, slot := newClusterSoakKey(8707, 0, 1)
	assert.Equal(t, "{8707}:soak:0:1", key)
	assert.Equal(t, uint32(10814), slot)
	assert.Equal(t, cluster.Slot(key), slot)
	assert.NotEqual(t, uint32(8707), slot)
}

func runClusterSoakCommand(
	ctx context.Context,
	env *clusterSoakEnv,
	writerID int,
	slot uint32,
	key string,
	op string,
	slotMap []int,
	command func(*redis.Client) (string, error),
) (string, []int, error) {
	initialNode := slotMap[slot]
	trace := []string{}
	var lastErr error
	for attempt := 1; attempt <= clusterSoakMaxAttempts; attempt++ {
		nodeIdx := slotMap[slot]
		if nodeIdx < 0 || nodeIdx >= len(env.nodes) {
			nodeIdx = 0
			slotMap[slot] = nodeIdx
		}
		value, err := command(env.nodes[nodeIdx].client)
		if err == nil {
			return value, slotMap, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return "", slotMap, err
		}

		event := fmt.Sprintf("attempt=%d node=%d err=%v", attempt, nodeIdx, err)
		movedAddr, moved := clusterSoakMovedAddr(err)
		if !moved {
			trace = append(trace, event)
			break
		}
		targetIdx := clusterSoakNodeByAddr(env, movedAddr)
		refreshed := refreshSlotMap(ctx, env)
		if targetIdx >= 0 {
			// The MOVED target is newer than a potentially stale CLUSTER SLOTS view.
			refreshed[slot] = targetIdx
		}
		slotMap = refreshed
		event += fmt.Sprintf(" moved=%s next-node=%d", movedAddr, slotMap[slot])
		trace = append(trace, event)
	}

	finalNode := -1
	if int(slot) < len(slotMap) {
		finalNode = slotMap[slot]
	}
	return "", slotMap, fmt.Errorf(
		"%s key=%q slot=%d writer=%d initial-node=%d final-node=%d attempts=%d trace=[%s] cluster-slots=%s: %w",
		op,
		key,
		slot,
		writerID,
		initialNode,
		finalNode,
		len(trace),
		strings.Join(trace, "; "),
		clusterSoakSlotSnapshot(ctx, env, slot),
		lastErr,
	)
}

func clusterSoakMovedAddr(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	fields := strings.Fields(err.Error())
	if len(fields) < 3 || fields[0] != "MOVED" {
		return "", false
	}
	return fields[2], true
}

func TestClusterSoakMovedAddr(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		addr string
		ok   bool
	}{
		{name: "nil", err: nil, addr: "", ok: false},
		{name: "moved", err: errors.New("MOVED 42 127.0.0.1:7001"), addr: "127.0.0.1:7001", ok: true},
		{name: "ask is not moved", err: errors.New("ASK 42 127.0.0.1:7001"), addr: "", ok: false},
		{name: "other error", err: errors.New("ERR no such key"), addr: "", ok: false},
		{name: "truncated", err: errors.New("MOVED 42"), addr: "", ok: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, ok := clusterSoakMovedAddr(tt.err)
			assert.Equal(t, tt.addr, addr)
			assert.Equal(t, tt.ok, ok)
		})
	}
}

type clusterSoakSlotsHook struct {
	response any
}

func (h clusterSoakSlotsHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h clusterSoakSlotsHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "cluster" {
			if resp, ok := cmd.(*redis.Cmd); ok {
				resp.SetVal(h.response)
				return nil
			}
		}
		return next(ctx, cmd)
	}
}

func (h clusterSoakSlotsHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func newClusterSoakCommandTestEnv(t *testing.T) *clusterSoakEnv {
	t.Helper()
	env := &clusterSoakEnv{nodes: make([]*clusterSoakNode, 2)}
	ports := make([]int64, 2)
	for i := range env.nodes {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		assert.NoError(t, err)
		ports[i] = int64(listener.Addr().(*net.TCPAddr).Port)
		client := redis.NewClient(&redis.Options{Addr: listener.Addr().String()})
		env.nodes[i] = &clusterSoakNode{listener: listener, client: client}
	}
	response := []any{[]any{
		int64(0),
		int64(cluster.SlotCount - 1),
		[]any{"127.0.0.1", ports[1], "node-1"},
	}}
	for _, node := range env.nodes {
		node.client.AddHook(clusterSoakSlotsHook{response: response})
	}
	t.Cleanup(func() {
		for _, node := range env.nodes {
			_ = node.client.Close()
			_ = node.listener.Close()
		}
	})
	return env
}

func TestClusterSoakCommandMovedRetry(t *testing.T) {
	t.Run("success after redirect", func(t *testing.T) {
		env := newClusterSoakCommandTestEnv(t)
		slotMap := make([]int, cluster.SlotCount)
		attempts := 0
		usedNode := -1
		value, updated, err := runClusterSoakCommand(
			t.Context(),
			env,
			7,
			42,
			"{42}:key",
			"GET",
			slotMap,
			func(cli *redis.Client) (string, error) {
				attempts++
				if cli == env.nodes[1].client {
					usedNode = 1
					return "value", nil
				}
				return "", errors.New("MOVED 42 " + env.nodes[1].listener.Addr().String())
			},
		)
		assert.NoError(t, err)
		assert.Equal(t, "value", value)
		assert.Equal(t, 2, attempts)
		assert.Equal(t, 1, usedNode)
		assert.Equal(t, 1, updated[42])
	})

	t.Run("continuous redirect is bounded and diagnostic", func(t *testing.T) {
		env := newClusterSoakCommandTestEnv(t)
		slotMap := make([]int, cluster.SlotCount)
		attempts := 0
		_, _, err := runClusterSoakCommand(
			t.Context(),
			env,
			8,
			42,
			"{42}:key",
			"GET after SET",
			slotMap,
			func(cli *redis.Client) (string, error) {
				attempts++
				return "", errors.New("MOVED 42 " + env.nodes[1].listener.Addr().String())
			},
		)
		assert.Error(t, err)
		assert.Equal(t, clusterSoakMaxAttempts, attempts)
		assert.True(t, strings.Contains(err.Error(), "attempts=3"))
		assert.True(t, strings.Contains(err.Error(), "slot=42"))
		assert.True(t, strings.Contains(err.Error(), "cluster-slots="))
	})
}

func clusterSoakNodeByAddr(env *clusterSoakEnv, addr string) int {
	for i, node := range env.nodes {
		if node.listener.Addr().String() == addr {
			return i
		}
	}
	return -1
}

func clusterSoakSlotSnapshot(ctx context.Context, env *clusterSoakEnv, slot uint32) string {
	slots, err := env.nodes[0].client.Do(ctx, "CLUSTER", "SLOTS").Result()
	if err != nil {
		return fmt.Sprintf("query failed: %v", err)
	}
	entries, ok := slots.([]any)
	if !ok {
		return fmt.Sprintf("unexpected response %T", slots)
	}
	matched := []string{}
	for _, raw := range entries {
		entry, ok := raw.([]any)
		if !ok || len(entry) < 3 {
			continue
		}
		start, startOK := entry[0].(int64)
		end, endOK := entry[1].(int64)
		if startOK && endOK && start >= 0 && end >= start &&
			slot >= uint32(start) && slot <= uint32(end) {
			matched = append(matched, fmt.Sprintf("%v", entry))
		}
	}
	if len(matched) == 0 {
		return "no owner entry"
	}
	return strings.Join(matched, "; ")
}

func refreshSlotMap(ctx context.Context, env *clusterSoakEnv) []int {
	m := make([]int, cluster.SlotCount)
	for i := range m {
		m[i] = -1
	}

	slots, err := env.nodes[0].client.Do(ctx, "CLUSTER", "SLOTS").Result()
	if err != nil || slots == nil {
		// Fallback: round-robin
		for i := range m {
			m[i] = i * len(env.nodes) / cluster.SlotCount
		}
		return m
	}

	slotsStr := fmt.Sprintf("%v", slots)
	_ = slotsStr

	// CLUSTER SLOTS format: [[start, end, [host, port, id]], ...]
	// Use go-redis type assertion
	switch v := slots.(type) {
	case []any:
		for _, entry := range v {
			if arr, ok := entry.([]any); ok && len(arr) >= 3 {
				start, _ := arr[0].(int64)
				end, _ := arr[1].(int64)
				if nodeInfo, ok := arr[2].([]any); ok && len(nodeInfo) >= 2 {
					host, _ := nodeInfo[0].(string)
					port, _ := nodeInfo[1].(int64)
					addr := fmt.Sprintf("%s:%d", host, port)
					nodeIdx := -1
					for i, n := range env.nodes {
						if n.listener.Addr().String() == addr {
							nodeIdx = i
							break
						}
					}
					if nodeIdx >= 0 {
						for s := start; s <= end; s++ {
							m[int(s)] = nodeIdx
						}
					}
				}
			}
		}
	}

	// Fill any unmapped slots with fallback
	for i := range m {
		if m[i] < 0 {
			m[i] = i * len(env.nodes) / cluster.SlotCount
		}
	}
	return m
}

func runClusterSlotChaos(
	ctx context.Context,
	t *testing.T,
	env *clusterSoakEnv,
	interval time.Duration,
	errCh chan<- error,
) {
	t.Helper()
	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0x9e3779b97f4a7c15))
	nodeCount := len(env.nodes)

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}

		// Pick a random slot range to move between nodes
		slotStart := rng.IntN(cluster.SlotCount - 100)
		slotEnd := slotStart + rng.IntN(50) + 10
		if slotEnd >= cluster.SlotCount {
			slotEnd = cluster.SlotCount - 1
		}

		// Source node (current owner) and target node
		srcIdx := nodeForSlot(uint32(slotStart), nodeCount)
		dstIdx := (srcIdx + 1 + rng.IntN(nodeCount-1)) % nodeCount

		srcNode := env.nodes[srcIdx]
		dstNode := env.nodes[dstIdx]

		t.Logf(
			"soak-cluster: reassigning slots %d-%d from node%d to node%d",
			slotStart,
			slotEnd,
			srcIdx,
			dstIdx,
		)

		// 批量 ADDSLOTS 将槽位分配给 dstNode（等价于逐槽 SETSLOT NODE 自分配，
		// 但单次 SaveConfig，避免逐槽持久化的 O(N²) 开销，TD-7）。
		if ctx.Err() != nil {
			return
		}
		addArgs := make([]any, 0, slotEnd-slotStart+3)
		addArgs = append(addArgs, "CLUSTER", "ADDSLOTS")
		for slot := slotStart; slot <= slotEnd; slot++ {
			addArgs = append(addArgs, strconv.Itoa(slot))
		}
		if _, err := dstNode.client.Do(ctx, addArgs...).Result(); err != nil {
			if ctx.Err() != nil {
				return
			}
			errCh <- fmt.Errorf("ADDSLOTS %d-%d to node%d: %w", slotStart, slotEnd, dstIdx, err)
		}

		// Wait for gossip convergence after move
		time.Sleep(2 * time.Second)

		// Write some keys to the moved slots to verify redirects work
		for slot := slotStart; slot <= slotEnd && slot < slotStart+5 && ctx.Err() == nil; slot++ {
			key := fmt.Sprintf("{%d}:chaos:%d", slot, rng.Int64())
			val := fmt.Sprintf("chaos-%d", rng.Int64())

			// Write to source (should get MOVED)
			_, err := srcNode.client.Set(
				ctx,
				key,
				val,
				0,
			).Result()
			if err != nil && strings.Contains(err.Error(), "MOVED") {
				// Correct: source redirected to destination
				// Write to destination directly (parse MOVED addr)
				if _, err := dstNode.client.Set(
					ctx,
					key,
					val,
					0,
				).Result(); err != nil {
					if strings.Contains(err.Error(), "MOVED") {
						// Gossip may not have converged; dest can still redirect.
						continue
					}
					if ctx.Err() != nil {
						return
					}
					errCh <- fmt.Errorf("SET after MOVED: %w", err)
				}
			} else if err != nil {
				if ctx.Err() != nil {
					return
				}
				errCh <- fmt.Errorf("SET to source slot %d: %w", slot, err)
			}
		}

		// 批量 ADDSLOTS 将槽位迁回 srcNode（单次 SaveConfig）。
		if ctx.Err() != nil {
			return
		}
		backArgs := make([]any, 0, slotEnd-slotStart+3)
		backArgs = append(backArgs, "CLUSTER", "ADDSLOTS")
		for slot := slotStart; slot <= slotEnd; slot++ {
			backArgs = append(backArgs, strconv.Itoa(slot))
		}
		if _, err := srcNode.client.Do(ctx, backArgs...).Result(); err != nil {
			if ctx.Err() != nil {
				return
			}
			errCh <- fmt.Errorf("ADDSLOTS %d-%d back to node%d: %w", slotStart, slotEnd, srcIdx, err)
		}

		time.Sleep(1 * time.Second)
	}
}
