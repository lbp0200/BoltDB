package cluster

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// Cluster 表示Redis集群
type Cluster struct {
	Myself     *Node               // 当前节点
	Nodes      map[string]*Node    // 所有节点，key为节点ID
	Slots      [SlotCount]*Node    // 槽位到节点的映射
	slotEpochs [SlotCount]int64    // 每个槽位独立仲裁的配置纪元
	Store      *store.BotreonStore // 数据存储
	Epoch      int64               // 当前配置纪元
	mu         sync.RWMutex        // 保护集群状态的锁
	Gossip     *Gossiper           // 节点间 gossip 协议
	Bus        *ClusterBus         // 集群总线（节点间持久 TCP 连接）

	pfailReports map[string]map[string]struct{} // nodeID → set of reporters
	// usurpedSlots: FAIL 晋升时从失败节点接管的槽位（nodeID → 槽位范围）。
	// 节点恢复时按此清单归还槽位，避免视图永久错位（P3）。
	usurpedSlots map[string][]SlotRange
}

// NewCluster 创建新集群
func NewCluster(ctx context.Context, store *store.BotreonStore, nodeID, addr string) (*Cluster, error) {
	if nodeID == "" {
		// 尝试从持久化配置恢复节点 ID，确保重启后 ID 不变
		persistedID := loadPersistedNodeID(store.GetDB(), addr)
		if persistedID != "" {
			nodeID = persistedID
		} else {
			// 首次启动：生成随机节点 ID
			var err error
			nodeID, err = generateNodeID()
			if err != nil {
				return nil, fmt.Errorf("failed to generate node ID: %w", err)
			}
		}
	}

	myself := NewNode(nodeID, addr)
	myself.SetMyself()
	myself.EnsureMasterFlag()
	// shardID 首启生成（40 hex，独立于 nodeID）；若存在持久化配置，LoadConfig 会恢复覆盖。
	if sid, err := generateNodeID(); err == nil {
		myself.SetShardID(sid)
	}

	cluster := &Cluster{
		Myself:       myself,
		Nodes:        make(map[string]*Node),
		Store:        store,
		Epoch:        0,
		pfailReports: make(map[string]map[string]struct{}),
		usurpedSlots: make(map[string][]SlotRange),
	}
	cluster.Nodes[nodeID] = myself

	// 从持久化配置恢复（如果存在）
	found, err := cluster.LoadConfig()
	if err != nil {
		logger.Logger.Warn().Err(err).Msg("NewCluster: failed to load persisted config, starting fresh")
	}
	if found {
		// 恢复完持久化配置后，确保当前节点始终在节点表中
		if _, exists := cluster.Nodes[nodeID]; !exists {
			cluster.Nodes[nodeID] = myself
		}
	} else {
		// 初始化时，当前节点负责所有槽位
		for i := range uint32(SlotCount) {
			cluster.Slots[i] = myself
		}
		myself.AddSlotRange(0, SlotCount-1)

		// 首次启动立即持久化，确保重启后节点 ID 和槽位配置可恢复
		if err := cluster.SaveConfig(); err != nil {
			logger.Logger.Warn().Err(err).Msg("NewCluster: failed to persist initial config")
		}
	}

	// 初始化 gossip（使用传入的 context，由 main.go 提供可取消 ctx → shutdown 时干净退出）
	cluster.Gossip = NewGossiper(ctx, cluster)

	// 初始化 cluster bus
	cluster.Bus = NewClusterBus(ctx, cluster)

	return cluster, nil
}

// generateNodeID 生成40字符的十六进制节点ID
func generateNodeID() (string, error) {
	bytes := make([]byte, 20)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

// GetMyShardID 返回当前节点所属 shard 的 ID。
// replica 继承其 master 的 shardID（若已知）；否则返回自身 shardID。
func (c *Cluster) GetMyShardID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.Myself.IsSlave() {
		if mid := c.Myself.GetMasterID(); mid != "" {
			if m := c.Nodes[mid]; m != nil {
				if sid := m.GetShardID(); sid != "" {
					return sid
				}
			}
		}
	}
	return c.Myself.GetShardID()
}

// FailoverToMaster 在当前节点（replica）上执行 CLUSTER FAILOVER 的拓扑切换：
// 接管其 master 的全部槽、本节点提升为 master、旧 master 降级为本节点 replica，
// epoch+1 并持久化。
// 边界：这是**拓扑层**切换，不做数据 offset 对齐（数据层主从由独立 server 层
// REPLICAOF 承担，见 docs/plans/cluster-depth-myshardid-slotstats-failover.md §6）。
func (c *Cluster) FailoverToMaster() error {
	masterID := c.Myself.GetMasterID()
	c.mu.Lock()
	master := c.Nodes[masterID]
	if master == nil {
		c.mu.Unlock()
		return fmt.Errorf("ERR Unknown master node %s", masterID)
	}
	newEpoch := c.Epoch + 1
	c.Epoch = newEpoch
	for i := range uint32(SlotCount) {
		if c.Slots[i] == master {
			c.setSlotOwnerLocked(i, c.Myself, newEpoch)
		}
	}
	c.Myself.SetRoleAsMaster()
	c.Myself.SetEpoch(newEpoch)
	master.DemoteToReplicaOf(c.Myself.ID)
	master.SetEpoch(newEpoch)
	c.mu.Unlock()

	if err := c.SaveConfig(); err != nil {
		logger.Logger.Warn().Err(err).Msg("CLUSTER FAILOVER: failed to persist config")
	}
	return nil
}

// GetNodeBySlot 根据槽位获取负责该槽位的节点
func (c *Cluster) GetNodeBySlot(slot uint32) *Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if slot >= SlotCount {
		return nil
	}
	return c.Slots[slot]
}

// GetNodeByID 根据节点ID获取节点
func (c *Cluster) GetNodeByID(nodeID string) *Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Nodes[nodeID]
}

// AddNode 添加节点到集群
func (c *Cluster) AddNode(node *Node) {
	c.mu.Lock()
	c.Nodes[node.ID] = node
	c.mu.Unlock()
	if err := c.SaveConfig(); err != nil {
		logger.Logger.Warn().Err(err).Str("nodeID", node.ID).Msg("AddNode: failed to persist config")
	}
}

// RemoveNode 从集群中移除节点
func (c *Cluster) RemoveNode(nodeID string) {
	c.mu.Lock()
	delete(c.Nodes, nodeID)
	c.Epoch++
	c.Myself.SetEpoch(c.Epoch)
	// 将该节点负责的槽位重新分配给当前节点
	for i := range uint32(SlotCount) {
		if c.Slots[i] != nil && c.Slots[i].ID == nodeID {
			c.setSlotOwnerLocked(i, c.Myself, c.Epoch)
		}
	}
	c.mu.Unlock()
	if err := c.SaveConfig(); err != nil {
		logger.Logger.Warn().Err(err).Str("nodeID", nodeID).Msg("RemoveNode: failed to persist config")
	}
}

// usurpFailedNodeSlots 在 FAIL 晋升时接管失败节点的槽位，并记录接管清单，
// 以便节点恢复后归还（P3：避免视图永久错位）。
// 调用者必须持有 c.mu 写锁。
func (c *Cluster) usurpFailedNodeSlots(failedNodeID string) {
	taken := []uint32{}
	nextEpoch := c.Epoch + 1
	for i := range uint32(SlotCount) {
		if c.Slots[i] != nil && c.Slots[i].ID == failedNodeID {
			c.setSlotOwnerLocked(i, c.Myself, nextEpoch)
			taken = append(taken, i)
		}
	}
	if len(taken) > 0 {
		c.Epoch = nextEpoch
		c.Myself.SetEpoch(nextEpoch)
		c.usurpedSlots[failedNodeID] = mergeConsecutiveSlots(taken)
	}
}

// HasUsurpedSlots 报告本节点是否仍持有指定节点的 usurp 槽位清单。
// 用于重启后归还：usurpedSlots 从持久化恢复，但若节点从未被标 FAIL
// （无 FAIL 清除事件），归还不会自动触发——只要 PONG 新鲜即应归还。
func (c *Cluster) HasUsurpedSlots(nodeID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.usurpedSlots[nodeID]
	return ok
}

// recoverFailedNode 处理 FAIL 节点恢复：清除 FAIL/PFAIL 标记，
// 并将 FAIL 晋升时接管的槽位归还给该节点。
// 调用者必须持有 c.mu 写锁。返回 true 表示视图发生了变化（需要持久化）。
func (c *Cluster) recoverFailedNode(nodeID string) bool {
	node, ok := c.Nodes[nodeID]
	if !ok {
		return false
	}
	dirty := false
	if node.ClearFailFlag() {
		dirty = true
		logger.Logger.Info().
			Str("node", nodeID).
			Str("addr", node.Addr).
			Msg("cluster gossip: FAIL node recovered, clearing fail flag")
	}
	delete(c.pfailReports, nodeID)

	ranges, taken := c.usurpedSlots[nodeID]
	if !taken {
		return dirty
	}
	delete(c.usurpedSlots, nodeID)

	nextEpoch := c.Epoch + 1
	for _, r := range ranges {
		for i := r.Start; i <= r.End; i++ {
			// 仅归还仍由本节点持有的槽位；已被迁移/改指其他节点的槽位不动
			if c.Slots[i] != nil && c.Slots[i].ID == c.Myself.ID {
				c.setSlotOwnerLocked(i, node, nextEpoch)
				dirty = true
			}
		}
	}
	if dirty {
		// 提升恢复节点的 epoch，使归还通过 gossip 的 epoch 仲裁传播到所有节点
		c.Epoch = nextEpoch
		node.SetEpoch(nextEpoch)
		logger.Logger.Info().
			Str("node", nodeID).
			Str("addr", node.Addr).
			Int("ranges", len(ranges)).
			Msg("cluster gossip: FAIL node recovered, slots returned")
	}
	return dirty
}

// setSlotOwnerLocked updates the owner map, per-slot epoch and both nodes'
// advertised ranges as one invariant. Callers must hold c.mu for writing.
func (c *Cluster) setSlotOwnerLocked(slot uint32, owner *Node, epoch int64) bool {
	previous := c.Slots[slot]
	changed := previous != owner || c.slotEpochs[slot] != epoch
	if previous != nil && previous != owner {
		previous.RemoveSlot(slot)
	}
	c.Slots[slot] = owner
	c.slotEpochs[slot] = epoch
	if owner != nil && previous != owner {
		owner.AddSlotRange(slot, slot)
	}
	return changed
}

// slotEpochLocked returns the per-slot epoch, falling back to the legacy
// node-wide epoch for configs written before per-slot epochs were persisted.
func (c *Cluster) slotEpochLocked(slot uint32) int64 {
	if epoch := c.slotEpochs[slot]; epoch > 0 {
		return epoch
	}
	if owner := c.Slots[slot]; owner != nil {
		return owner.GetEpoch()
	}
	return 0
}

// AssignSlot 将槽位分配给指定节点
func (c *Cluster) AssignSlot(slot uint32, nodeID string) error {
	c.mu.Lock()

	if slot >= SlotCount {
		c.mu.Unlock()
		return fmt.Errorf("slot %d out of range", slot)
	}

	node, exists := c.Nodes[nodeID]
	if !exists {
		c.mu.Unlock()
		return fmt.Errorf("node %s not found", nodeID)
	}

	c.Epoch++
	node.SetEpoch(c.Epoch)
	c.setSlotOwnerLocked(slot, node, c.Epoch)

	// 清除当前节点的迁移状态（如果这个 slot 正在被迁移或导入）
	c.Myself.ClearSlotMigration(slot)

	c.mu.Unlock()

	return c.SaveConfig()
}

// AssignSlotRange 将槽位范围分配给指定节点
func (c *Cluster) AssignSlotRange(start, end uint32, nodeID string) error {
	c.mu.Lock()

	if start >= SlotCount || end >= SlotCount || start > end {
		c.mu.Unlock()
		return fmt.Errorf("invalid slot range: %d-%d", start, end)
	}

	node, exists := c.Nodes[nodeID]
	if !exists {
		c.mu.Unlock()
		return fmt.Errorf("node %s not found", nodeID)
	}

	c.Epoch++
	node.SetEpoch(c.Epoch)
	for i := start; i <= end; i++ {
		c.setSlotOwnerLocked(i, node, c.Epoch)
	}
	c.mu.Unlock()

	return c.SaveConfig()
}

// AssignSlots 批量将多个槽位分配给指定节点，只持久化一次配置。
// 逐槽调用 AssignSlot 会触发 N 次 SaveConfig（每次全量序列化 16384 个槽 epoch），
// CLUSTER ADDSLOTS 大批量下退化为 O(N²)；本方法一次锁内分配 + 单次 SaveConfig。
func (c *Cluster) AssignSlots(slots []uint32, nodeID string) error {
	c.mu.Lock()

	node, exists := c.Nodes[nodeID]
	if !exists {
		c.mu.Unlock()
		return fmt.Errorf("node %s not found", nodeID)
	}

	c.Epoch++
	node.SetEpoch(c.Epoch)
	for _, slot := range slots {
		if slot >= SlotCount {
			c.mu.Unlock()
			return fmt.Errorf("slot %d out of range", slot)
		}
		c.setSlotOwnerLocked(slot, node, c.Epoch)
		c.Myself.ClearSlotMigration(slot)
	}
	c.mu.Unlock()

	return c.SaveConfig()
}

// RemoveSlot 移除槽位分配
func (c *Cluster) RemoveSlot(slot uint32) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if slot >= SlotCount {
		return fmt.Errorf("slot %d out of range", slot)
	}

	if c.Slots[slot] == nil {
		return nil
	}
	c.setSlotOwnerLocked(slot, nil, 0)
	return c.saveConfigLocked()
}

// RemoveSlotRange 批量移除槽位分配（单次 SaveConfig，避免逐槽持久化的 O(N²)）。
// 与 RemoveSlot 一致：不主动 bump epoch，由 setSlotOwnerLocked(slot,nil,0) 置零。
func (c *Cluster) RemoveSlotRange(start, end uint32) error {
	c.mu.Lock()
	if start >= SlotCount || end >= SlotCount || start > end {
		c.mu.Unlock()
		return fmt.Errorf("invalid slot range: %d-%d", start, end)
	}
	for i := start; i <= end; i++ {
		if c.Slots[i] != nil {
			c.setSlotOwnerLocked(i, nil, 0)
		}
	}
	c.mu.Unlock()

	return c.SaveConfig()
}

// GetSlotOwner 获取槽位的所有者节点
func (c *Cluster) GetSlotOwner(slot uint32) *Node {
	return c.GetNodeBySlot(slot)
}

// IsSlotLocal 检查槽位是否属于当前节点
func (c *Cluster) IsSlotLocal(slot uint32) bool {
	node := c.GetNodeBySlot(slot)
	return node != nil && node.ID == c.Myself.ID
}

// GetClusterNodes 获取所有节点的字符串表示（用于CLUSTER NODES命令）
func (c *Cluster) GetClusterNodes() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	result := make([]string, 0, len(c.Nodes))
	for _, node := range c.Nodes {
		line := c.formatNodeLine(node)
		result = append(result, line)
	}
	return result
}

// formatNodeLine 格式化节点行为CLUSTER NODES格式
func (c *Cluster) formatNodeLine(node *Node) string {
	node.mu.RLock()
	flags := ""
	if len(node.Flags) > 0 {
		flags = node.Flags[0]
		var flagsSb strings.Builder
		for i := 1; i < len(node.Flags); i++ {
			flagsSb.WriteString("," + node.Flags[i])
		}
		flags += flagsSb.String()
	}

	masterID := "-"
	if node.MasterID != "" {
		masterID = node.MasterID
	}

	slots := ""
	if len(node.Slots) > 0 {
		slotStrs := []string{}
		for _, r := range node.Slots {
			if r.Start == r.End {
				slotStrs = append(slotStrs, strconv.FormatUint(uint64(r.Start), 10))
			} else {
				slotStrs = append(slotStrs, fmt.Sprintf("%d-%d", r.Start, r.End))
			}
		}
		// Redis 标准 CLUSTER NODES 槽位为空格分隔、无方括号（如 "0-5460"）。
		// Go %v 会输出 [0-5460]，redis-benchmark 会把 '[' 当作 migrating/importing
		// 语法解析后忽略，导致 "master node has no slots"。
		slots = " " + strings.Join(slotStrs, " ")
	}

	pingSent := node.PingSent
	pongRecv := node.PongRecv
	epoch := node.Epoch
	node.mu.RUnlock()

	return fmt.Sprintf(
		"%s %s %s %s %d %d %d connected%s",
		node.ID,
		node.Addr,
		flags,
		masterID,
		pingSent,
		pongRecv,
		epoch,
		slots,
	)
}

// GetClusterSlots 获取槽位分配信息（用于CLUSTER SLOTS命令）
func (c *Cluster) GetClusterSlots() [][]any {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// 合并连续的槽位范围
	ranges := c.mergeSlotRanges()

	result := make([][]any, 0, len(ranges))
	for _, r := range ranges {
		node := c.Slots[r.Start]
		if node == nil {
			continue
		}

		// 格式: [start, end, [ip, port, nodeid], ...]
		// port 必须是整数（标准 Redis 返回整数），字符串会导致
		// 严格客户端（如 redis-benchmark --cluster）解析失败。
		host, portStr, err := node.GetHostPort()
		if err != nil {
			continue
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			continue
		}

		slotInfo := []any{
			int64(r.Start),
			int64(r.End),
			[]any{host, int64(port), node.ID},
		}

		// 追加该 master 的 replica 节点信息（Redis CLUSTER SLOTS 格式：
		// [start, end, master, replica1, replica2, ...]）。
		// 遍历节点表，找 masterID 指向该节点且带 slave 标志的从节点。
		for _, candidate := range c.Nodes {
			if candidate == node || candidate.ID == node.ID {
				continue
			}
			if !candidate.IsSlave() || candidate.GetMasterID() != node.ID {
				continue
			}
			rHost, rPortStr, err := candidate.GetHostPort()
			if err != nil {
				continue
			}
			rPort, err := strconv.Atoi(rPortStr)
			if err != nil {
				continue
			}
			slotInfo = append(slotInfo, []any{rHost, int64(rPort), candidate.ID})
		}

		result = append(result, slotInfo)
	}

	return result
}

// mergeSlotRanges 合并连续的槽位范围
func (c *Cluster) mergeSlotRanges() []SlotRange {
	// 按节点分组槽位
	nodeSlots := make(map[string][]uint32)
	for i := range uint32(SlotCount) {
		if c.Slots[i] != nil {
			nodeID := c.Slots[i].ID
			nodeSlots[nodeID] = append(nodeSlots[nodeID], i)
		}
	}

	// 为每个节点合并连续的槽位
	allRanges := []SlotRange{}
	for _, slots := range nodeSlots {
		ranges := mergeConsecutiveSlots(slots)
		allRanges = append(allRanges, ranges...)
	}

	return allRanges
}

// mergeConsecutiveSlots 合并连续的槽位
// 入参无需保证有序：内部先排序，避免调用方（如持久化恢复路径）传入
// 乱序槽位时产生错误的非连续范围（原实现假设已排序）。
func mergeConsecutiveSlots(slots []uint32) []SlotRange {
	if len(slots) == 0 {
		return nil
	}
	sorted := make([]uint32, len(slots))
	copy(sorted, slots)
	slices.Sort(sorted)

	ranges := []SlotRange{}
	start := sorted[0]
	end := sorted[0]

	for i := 1; i < len(sorted); i++ {
		if sorted[i] == end+1 {
			end = sorted[i]
		} else {
			ranges = append(ranges, SlotRange{Start: start, End: end})
			start = sorted[i]
			end = sorted[i]
		}
	}
	ranges = append(ranges, SlotRange{Start: start, End: end})

	return ranges
}

// GetMyself 获取当前节点
func (c *Cluster) GetMyself() *Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Myself
}

// IncrementEpoch 增加配置纪元
func (c *Cluster) IncrementEpoch() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Epoch++
	return c.Epoch
}

// GetEpoch 获取当前配置纪元
func (c *Cluster) GetEpoch() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Epoch
}

// SetConfigEpoch 设置集群配置纪元（CLUSTER SET-CONFIG-EPOCH）。
func (c *Cluster) SetConfigEpoch(epoch int64) error {
	c.mu.Lock()
	c.Epoch = epoch
	err := c.saveConfigLocked()
	c.mu.Unlock()
	return err
}

// UpdateNodeEpoch 更新节点的配置纪元
func (c *Cluster) UpdateNodeEpoch(nodeID string, epoch int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if node, exists := c.Nodes[nodeID]; exists {
		node.SetEpoch(epoch)
		if epoch > c.Epoch {
			c.Epoch = epoch
		}
	}
}

// SlotMigrationState 槽位迁移状态
type SlotMigrationState struct {
	Slot       uint32
	SourceNode string
	TargetNode string
	State      string // "migrating" | "importing" | "stable"
}

// ImportingSlotInfo 导入中的槽信息
type ImportingSlotInfo struct {
	Slot       uint32
	SourceNode string
}

// MigratingSlotInfo 迁移中的槽信息
type MigratingSlotInfo struct {
	Slot       uint32
	TargetNode string
}

// IsImportingSlot 检查槽位是否正在导入到当前节点。
// 不要求本节点已是 slot owner：Redis 语义下 IMPORTING 目标在 AssignSlot 前并不拥有 slot。
func (c *Cluster) IsImportingSlot(slot uint32) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Myself.IsImportingSlot(slot)
}

// IsMigratingSlot 检查槽位是否正在从当前节点迁移出去
func (c *Cluster) IsMigratingSlot(slot uint32) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if node := c.Slots[slot]; node != nil && node.ID == c.Myself.ID {
		// 检查当前节点是否标记为正在迁移此槽
		return c.Myself.IsMigratingSlot(slot)
	}
	return false
}

// GetImportingSlots 获取所有正在导入到当前节点的槽
func (c *Cluster) GetImportingSlots() []ImportingSlotInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Myself.GetImportingSlots()
}

// GetMigratingSlots 获取所有正在从当前节点迁移的槽
func (c *Cluster) GetMigratingSlots() []MigratingSlotInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Myself.GetMigratingSlots()
}

// SetSlotImporting 设置槽位正在导入
func (c *Cluster) SetSlotImporting(slot uint32, sourceNodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if node, exists := c.Nodes[sourceNodeID]; exists {
		c.Myself.SetImportingSlot(slot, node.Addr)
		_ = c.saveConfigLocked()
	}
}

// SetSlotMigrating 设置槽位正在迁移
func (c *Cluster) SetSlotMigrating(slot uint32, targetNodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if node, exists := c.Nodes[targetNodeID]; exists {
		c.Myself.SetMigratingSlot(slot, node.Addr)
		_ = c.saveConfigLocked()
	}
}

// MarkNodePFail 标记一个节点为 PFAIL
func (c *Cluster) MarkNodePFail(nodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n, ok := c.Nodes[nodeID]; ok && n.ID != c.Myself.ID {
		n.MarkPFail()
	}
}

// GetPFailReports 获取 PFAIL 报告计数（用于测试）
func (c *Cluster) GetPFailReports(nodeID string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	reports, ok := c.pfailReports[nodeID]
	if !ok {
		return 0
	}
	return len(reports)
}

// ClearSlotMigration 清除槽位迁移状态
func (c *Cluster) ClearSlotMigration(slot uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.Myself.ClearSlotMigration(slot)
	_ = c.saveConfigLocked()
}

// MigrateSlotExternal 为不经过 server 命令门的直接调用方持外部写门后
// 调用 MigrateSlot。server/EXEC 路径直接调用 MigrateSlot（外层已持门）。
func (c *Cluster) MigrateSlotExternal(slot uint32, targetNodeID string, copyKeys bool) error {
	c.Store.BeginExternalReplWrite()
	defer c.Store.EndExternalReplWrite()
	return c.MigrateSlot(slot, targetNodeID, copyKeys)
}

// MigrateSlot 迁移一个槽位的所有 key 到目标节点。
// 自动从源节点读取所有属于该槽位的 key，通过 DUMP/RESTORE 传输到目标节点，
// 迁移完成后更新 slot 归属到目标节点。
func (c *Cluster) MigrateSlot(slot uint32, targetNodeID string, copyKeys bool) error {
	// 已弃用：请使用 MigrateSlotCrashSafe（migration_journal.go），带有两阶段提交 + 日志恢复。
	// 本方法没有日志回滚机制，连接中断或进程崩溃可能导致数据丢失。
	// 保留仅用于向后兼容简单一次性迁移场景。
	// 删除源端 key 是外部写：server CLUSTER/EXEC 或 MigrateSlotExternal
	// 必须已持 repl 策略读锁，避免嵌套 RLock。
	logger.Logger.Warn().
		Uint32("slot", slot).
		Str("target", targetNodeID).
		Msg("DEPRECATED: use MigrateSlotCrashSafe() for crash-safe migration")
	if slot >= SlotCount {
		return fmt.Errorf("slot %d out of range", slot)
	}

	// 验证 slot 在当前节点处于 MIGRATING 状态
	if !c.IsMigratingSlot(slot) {
		return fmt.Errorf("slot %d is not in MIGRATING state", slot)
	}

	// 找目标节点
	c.mu.RLock()
	targetNode, exists := c.Nodes[targetNodeID]
	c.mu.RUnlock()
	if !exists || targetNode == nil {
		return fmt.Errorf("target node %s not found", targetNodeID)
	}

	logger.Logger.Info().
		Uint32("slot", slot).
		Str("target", targetNodeID).
		Str("target_addr", targetNode.Addr).
		Bool("copy", copyKeys).
		Msg("MigrateSlot: starting slot migration")

	// 收集所有属于该 slot 的 key
	keys := []string{}
	err := c.Store.IterateRawKeys(func(rawKey string) bool {
		if Slot(rawKey) == slot {
			keys = append(keys, rawKey)
		}
		return true
	})
	if err != nil {
		return fmt.Errorf("iterate keys for slot %d: %w", slot, err)
	}

	logger.Logger.Info().
		Uint32("slot", slot).
		Int("key_count", len(keys)).
		Msg("MigrateSlot: collected keys to migrate")

	// 连接目标节点
	conn, err := net.DialTimeout("tcp", targetNode.Addr, 10*time.Second)
	if err != nil {
		return fmt.Errorf("connect to target %s: %w", targetNode.Addr, err)
	}
	defer func() { _ = conn.Close() }()

	reader := bufio.NewReader(conn)
	migratedKeys := []string{}

	// 逐个迁移 key
	for _, key := range keys {
		// DUMP key
		data, err := c.Store.Dump(key)
		if err != nil {
			if strings.Contains(err.Error(), "no such key") {
				continue
			}
			_ = conn.Close()
			return fmt.Errorf("dump key %s: %w", key, err)
		}

		askingCmd := &proto.Array{Args: [][]byte{[]byte("ASKING")}}
		if err := proto.WriteRESP(conn, askingCmd); err != nil {
			_ = conn.Close()
			return fmt.Errorf("write ASKING for key %s: %w", key, err)
		}
		if _, err := proto.ReadRESP(reader); err != nil {
			_ = conn.Close()
			return fmt.Errorf("read ASKING response for key %s: %w", key, err)
		}

		// 构建 RESTORE 命令
		restoreCmd := &proto.Array{
			Args: [][]byte{
				[]byte("RESTORE"),
				[]byte(key),
				[]byte("0"),
				data,
				[]byte("REPLACE"),
			},
		}

		if err := proto.WriteRESP(conn, restoreCmd); err != nil {
			_ = conn.Close()
			return fmt.Errorf("write RESTORE for key %s: %w", key, err)
		}

		// 读取响应
		resp, err := proto.ReadRESP(reader)
		if err != nil {
			_ = conn.Close()
			return fmt.Errorf("read RESTORE response for key %s: %w", key, err)
		}

		// 检查错误响应（RESTORE 失败时服务器返回 -ERR）
		if len(resp.Args) > 0 && len(resp.Args[0]) > 0 && resp.Args[0][0] == 'E' {
			_ = conn.Close()
			return fmt.Errorf("target error for key %s: %s", key, string(resp.Args[0]))
		}

		migratedKeys = append(migratedKeys, key)
	}

	// 如果未指定 COPY，删除本地 key
	if !copyKeys {
		for _, key := range migratedKeys {
			if _, delErr := c.Store.Del(key); delErr != nil {
				logger.Logger.Warn().
					Err(delErr).
					Str("key", key).
					Msg("MigrateSlot: failed to delete local key after migration")
			}
		}
	}

	// 清理迁移状态并更新 slot 归属
	c.ClearSlotMigration(slot)
	_ = c.AssignSlot(slot, targetNodeID)

	// 通知目标节点清除 IMPORTING 状态（通过现有的 TCP 连接）
	if !copyKeys {
		c.notifySlotStable(conn, slot)
	}

	logger.Logger.Info().
		Uint32("slot", slot).
		Str("target", targetNodeID).
		Int("migrated", len(migratedKeys)).
		Msg("MigrateSlot: slot migration completed")

	return nil
}

// GetAskRedirect 获取ASK重定向信息
func (c *Cluster) GetAskRedirect(key string) *RedirectError {
	slot := Slot(key)

	// 如果槽属于当前节点，检查是否正在导入
	if c.IsSlotLocal(slot) && c.IsImportingSlot(slot) {
		// 返回ASK重定向到源节点
		importingSlots := c.GetImportingSlots()
		for _, info := range importingSlots {
			if info.Slot == slot {
				return NewAskError(slot, info.SourceNode)
			}
		}
	}

	return nil
}

// notifySlotStable asks the migration target to clear IMPORTING state.
func (c *Cluster) notifySlotStable(conn net.Conn, slot uint32) {
	stableCmd := &proto.Array{
		Args: [][]byte{
			[]byte("CLUSTER"),
			[]byte("SETSLOT"),
			[]byte(strconv.FormatUint(uint64(slot), 10)),
			[]byte("STABLE"),
		},
	}
	// 不检查响应——连接将在函数返回时关闭
	_ = proto.WriteRESP(conn, stableCmd)
}
