package cluster

import (
	"fmt"
	"maps"
	"net"
	"slices"
	"sync"
	"time"
)

// 集群节点标志常量
const (
	FlagMaster = "master"
	FlagSlave  = "slave"
	FlagMyself = "myself"
	FlagFail   = "fail"
	FlagPFail  = "pfail"
)

// Node 表示集群中的一个节点
type Node struct {
	ID       string      // 节点ID（40字符的十六进制字符串）
	Addr     string      // 节点地址，格式: "host:port"
	BusAddr  string      // 集群总线地址；为空时按 Addr 端口 + BusPortOffset 推导
	Flags    []string    // 节点标志，如: FlagMaster, FlagSlave, FlagMyself, FlagFail
	MasterID string      // 如果是slave，指向master的ID
	ShardID  string      // 节点所属 shard 的 40 hex ID；master 自生成，replica 继承 master
	PingSent int64       // 最后一次ping发送时间（Unix时间戳，毫秒）
	PongRecv int64       // 最后一次pong接收时间（Unix时间戳，毫秒）
	Epoch    int64       // 配置纪元（config epoch）
	Slots    []SlotRange // 该节点负责的槽位范围
	mu       sync.RWMutex
	// 发现时间（首次加入集群的时间戳，毫秒），用于判定无响应节点的清理
	DiscoveredAt int64
	// 槽位迁移状态
	importingSlots map[uint32]string // 正在导入的槽 -> 源节点地址
	migratingSlots map[uint32]string // 正在迁移的槽 -> 目标节点地址
}

// SlotRange 表示槽位范围
type SlotRange struct {
	Start uint32 // 起始槽位（包含）
	End   uint32 // 结束槽位（包含）
}

// NewNode 创建新节点
func NewNode(id, addr string) *Node {
	return &Node{
		ID:             id,
		Addr:           addr,
		Flags:          []string{},
		Slots:          []SlotRange{},
		PingSent:       0,
		PongRecv:       0,
		Epoch:          0,
		DiscoveredAt:   time.Now().UnixMilli(),
		importingSlots: make(map[uint32]string),
		migratingSlots: make(map[uint32]string),
	}
}

// AddSlotRange 添加槽位范围
func (n *Node) AddSlotRange(start, end uint32) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Merge with last range if adjacent or overlapping (common case for sequential calls)
	if len(n.Slots) > 0 {
		last := &n.Slots[len(n.Slots)-1]
		if start >= last.Start && start <= last.End+1 {
			if end > last.End {
				last.End = end
			}
			return
		}
	}

	n.Slots = append(n.Slots, SlotRange{Start: start, End: end})
}

// RemoveSlot removes one slot from the node's advertised ownership ranges.
func (n *Node) RemoveSlot(slot uint32) {
	n.mu.Lock()
	defer n.mu.Unlock()
	updated := make([]SlotRange, 0, len(n.Slots))
	for _, r := range n.Slots {
		if slot < r.Start || slot > r.End {
			updated = append(updated, r)
			continue
		}
		if r.Start == r.End {
			continue
		}
		if slot > r.Start {
			updated = append(updated, SlotRange{Start: r.Start, End: slot - 1})
		}
		if slot < r.End {
			updated = append(updated, SlotRange{Start: slot + 1, End: r.End})
		}
	}
	n.Slots = updated
}

// HasSlot 检查节点是否负责指定的槽位
func (n *Node) HasSlot(slot uint32) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, r := range n.Slots {
		if slot >= r.Start && slot <= r.End {
			return true
		}
	}
	return false
}

// GetSlotRanges 获取所有槽位范围
func (n *Node) GetSlotRanges() []SlotRange {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ranges := make([]SlotRange, len(n.Slots))
	copy(ranges, n.Slots)
	return ranges
}

// IsMaster 检查节点是否是master
func (n *Node) IsMaster() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return slices.Contains(n.Flags, FlagMaster)
}

// IsSlave 检查节点是否是slave
func (n *Node) IsSlave() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return slices.Contains(n.Flags, FlagSlave)
}

// IsMyself 检查节点是否是当前节点
func (n *Node) IsMyself() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return slices.Contains(n.Flags, FlagMyself)
}

// SetMyself 设置节点为当前节点
func (n *Node) SetMyself() {
	n.mu.Lock()
	defer n.mu.Unlock()
	newFlags := []string{}
	for _, flag := range n.Flags {
		if flag != FlagMyself {
			newFlags = append(newFlags, flag)
		}
	}
	newFlags = append(newFlags, FlagMyself)
	n.Flags = newFlags
}

// GetPongRecv 返回最后一次pong接收时间
func (n *Node) GetPongRecv() int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.PongRecv
}

// SetPongRecv 设置pong接收时间（用于测试）
func (n *Node) SetPongRecv(t int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.PongRecv = t
}

// UpdatePong 更新pong接收时间
func (n *Node) UpdatePong() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.PongRecv = time.Now().UnixMilli()
}

// MergeGossipState updates epoch/pong from gossip when the payload is newer.
func (n *Node) MergeGossipState(epoch, pongRecv int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if epoch > n.Epoch {
		n.Epoch = epoch
	}
	if pongRecv > n.PongRecv {
		n.PongRecv = pongRecv
	}
}

// MarkPFail adds the PFAIL flag when the node is not already marked failed.
func (n *Node) MarkPFail() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.hasFailFlag() {
		return
	}
	n.Flags = append(n.Flags, FlagPFail)
}

// GetEpoch returns the node config epoch.
func (n *Node) GetEpoch() int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.Epoch
}

// GetMasterID returns the master node ID when this node is a replica.
func (n *Node) GetMasterID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.MasterID
}

// GetShardID returns the shard ID this node belongs to.
func (n *Node) GetShardID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.ShardID
}

// SetShardID sets the shard ID this node belongs to.
func (n *Node) SetShardID(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.ShardID = id
}

// SetEpoch sets the node config epoch.
func (n *Node) SetEpoch(epoch int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Epoch = epoch
}

// SetRoleAsSlave configures the node as a replica of masterID.
func (n *Node) SetRoleAsSlave(masterID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.MasterID = masterID
	n.Flags = []string{FlagSlave, FlagMyself}
}

// DemoteToReplicaOf 将节点标记为 masterID 的 replica（FAILOVER 时旧 master 降级）。
// 与 SetRoleAsSlave 不同：不改写 myself flag，仅去 master、加 slave、设 MasterID。
func (n *Node) DemoteToReplicaOf(masterID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.MasterID = masterID
	flags := make([]string, 0, len(n.Flags)+1)
	for _, f := range n.Flags {
		if f == FlagMaster {
			continue
		}
		flags = append(flags, f)
	}
	if !slices.Contains(flags, FlagSlave) {
		flags = append(flags, FlagSlave)
	}
	n.Flags = flags
}

// SetRoleAsMaster clears replica state and marks the node as master.
func (n *Node) SetRoleAsMaster() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.MasterID = ""
	n.Flags = []string{FlagMaster, FlagMyself}
}

// ClearSlots removes all slot ranges owned by the node.
func (n *Node) ClearSlots() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Slots = []SlotRange{}
}

// SetSlots replaces all slot ranges owned by the node.
func (n *Node) SetSlots(ranges []SlotRange) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Slots = make([]SlotRange, len(ranges))
	copy(n.Slots, ranges)
}

// PersistSnapshot returns a copy of node metadata for config persistence.
func (n *Node) PersistSnapshot() (flags []string, masterID string, epoch int64) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return copyFlags(n.Flags), n.MasterID, n.Epoch
}

// EnsureMasterFlag adds the master flag when absent.
func (n *Node) EnsureMasterFlag() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if slices.Contains(n.Flags, FlagMaster) {
		return
	}
	n.Flags = append(n.Flags, FlagMaster)
}

// LoadFromPersisted restores node metadata from persisted cluster state.
func (n *Node) LoadFromPersisted(flags []string, masterID string, epoch int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Flags = copyFlags(flags)
	n.MasterID = masterID
	n.Epoch = epoch
}

// NewNodeFromGossipOptions holds parameters for NewNodeFromGossip.
type NewNodeFromGossipOptions struct {
	ID       string
	Addr     string
	BusAddr  string
	Flags    []string
	Epoch    int64
	PingSent int64
	PongRecv int64
}

// NewNodeFromGossip builds a node from a gossip section entry.
func NewNodeFromGossip(opts NewNodeFromGossipOptions) *Node {
	id := opts.ID
	addr := opts.Addr
	flags := opts.Flags
	epoch := opts.Epoch
	pingSent := opts.PingSent
	pongRecv := opts.PongRecv
	node := NewNode(id, addr)
	node.mu.Lock()
	node.BusAddr = opts.BusAddr
	node.Flags = copyFlags(flags)
	node.Epoch = epoch
	node.PingSent = pingSent
	node.PongRecv = pongRecv
	node.mu.Unlock()
	return node
}

// ClearFailFlag 清除节点的 FAIL / PFAIL 标记。
// 返回 true 表示之前确实存在 FAIL 或 PFAIL 标记（节点已恢复）。
func (n *Node) ClearFailFlag() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	cleaned := make([]string, 0, len(n.Flags))
	hadFail := false
	for _, f := range n.Flags {
		if f == FlagFail || f == FlagPFail {
			hadFail = true
			continue
		}
		cleaned = append(cleaned, f)
	}
	n.Flags = cleaned
	return hadFail
}

// PromotePFailToFail promotes PFAIL to FAIL. Returns true when promotion happened.
// 只检查是否已是 FAIL：本地已 MarkPFail（PFAIL）是晋升的正常前置状态，
// 旧实现用 hasFailFlag()（FAIL 或 PFAIL）判断会让 PFAIL 节点永远无法晋升（P5）。
func (n *Node) PromotePFailToFail() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if slices.Contains(n.Flags, FlagFail) {
		return false
	}
	n.Flags = append(n.Flags, FlagFail)
	cleaned := make([]string, 0, len(n.Flags))
	for _, f := range n.Flags {
		if f != FlagPFail {
			cleaned = append(cleaned, f)
		}
	}
	n.Flags = cleaned
	return true
}

// UpdatePing 更新ping发送时间
func (n *Node) UpdatePing() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.PingSent = time.Now().UnixMilli()
}

// HasFailFlag 检查节点是否已有 FAIL 或 PFAIL 标记（线程安全）
func (n *Node) HasFailFlag() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.hasFailFlag()
}

// hasFailFlag 检查节点是否已有 FAIL 或 PFAIL 标记（不加锁，调用者需持有锁）
func (n *Node) hasFailFlag() bool {
	for _, flag := range n.Flags {
		if flag == FlagFail || flag == FlagPFail {
			return true
		}
	}
	return false
}

// IsFailed 检查节点是否失败
// GetFlags returns a copy of the node flags under the node lock.
func (n *Node) GetFlags() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return copyFlags(n.Flags)
}

func (n *Node) IsFailed() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if slices.Contains(n.Flags, FlagFail) {
		return true
	}
	// 如果超过一定时间没有收到pong，认为节点失败
	if n.PongRecv > 0 {
		elapsed := time.Now().UnixMilli() - n.PongRecv
		if elapsed > 5000 { // 5秒超时
			return true
		}
	}
	return false
}

// String 返回节点的字符串表示
func (n *Node) String() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return fmt.Sprintf("%s %s", n.ID, n.Addr)
}

// SetBusAddr sets the advertised cluster bus address.
func (n *Node) SetBusAddr(addr string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.BusAddr = addr
}

// GetBusAddr 返回节点集群总线地址；未显式设置时由数据端口推导。
func (n *Node) GetBusAddr() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return nodeBusAddrLocked(n.BusAddr, n.Addr)
}

// GetHostPort 解析地址，返回host和port
func (n *Node) GetHostPort() (string, string, error) {
	host, port, err := net.SplitHostPort(n.Addr)
	if err != nil {
		return "", "", err
	}
	return host, port, nil
}

// IsImportingSlot 检查槽位是否正在导入
func (n *Node) IsImportingSlot(slot uint32) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	_, exists := n.importingSlots[slot]
	return exists
}

// IsMigratingSlot 检查槽位是否正在迁移
func (n *Node) IsMigratingSlot(slot uint32) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	_, exists := n.migratingSlots[slot]
	return exists
}

// SetImportingSlot 设置槽位正在导入
func (n *Node) SetImportingSlot(slot uint32, sourceNodeAddr string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.importingSlots[slot] = sourceNodeAddr
}

// SetMigratingSlot 设置槽位正在迁移
func (n *Node) SetMigratingSlot(slot uint32, targetNodeAddr string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.migratingSlots[slot] = targetNodeAddr
}

// ClearSlotMigration 清除槽位迁移状态
func (n *Node) ClearSlotMigration(slot uint32) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.importingSlots, slot)
	delete(n.migratingSlots, slot)
}

// GetMigratingSlotsMap 返回所有正在迁移的 slot → 目标地址 映射的快照
func (n *Node) GetMigratingSlotsMap() map[uint32]string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	result := make(map[uint32]string, len(n.migratingSlots))
	maps.Copy(result, n.migratingSlots)
	return result
}

// GetImportingSlotsMap 返回所有正在导入的 slot → 源地址 映射的快照
func (n *Node) GetImportingSlotsMap() map[uint32]string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	result := make(map[uint32]string, len(n.importingSlots))
	maps.Copy(result, n.importingSlots)
	return result
}

// GetImportingSlots 获取所有正在导入的槽信息
func (n *Node) GetImportingSlots() []ImportingSlotInfo {
	n.mu.RLock()
	defer n.mu.RUnlock()

	result := make([]ImportingSlotInfo, 0, len(n.importingSlots))
	for slot, sourceNode := range n.importingSlots {
		result = append(result, ImportingSlotInfo{
			Slot:       slot,
			SourceNode: sourceNode,
		})
	}
	return result
}

// GetMigratingSlots 获取所有正在迁移的槽信息
func (n *Node) GetMigratingSlots() []MigratingSlotInfo {
	n.mu.RLock()
	defer n.mu.RUnlock()

	result := make([]MigratingSlotInfo, 0, len(n.migratingSlots))
	for slot, targetNode := range n.migratingSlots {
		result = append(result, MigratingSlotInfo{
			Slot:       slot,
			TargetNode: targetNode,
		})
	}
	return result
}

// GetImportingSlotSource 获取槽的源节点地址
func (n *Node) GetImportingSlotSource(slot uint32) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.importingSlots[slot]
}

// GetMigratingSlotTarget 获取槽的目标节点地址
func (n *Node) GetMigratingSlotTarget(slot uint32) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.migratingSlots[slot]
}
