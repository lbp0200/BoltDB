package cluster

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// ClusterCommands 处理CLUSTER命令
type ClusterCommands struct {
	cluster *Cluster
}

// NewClusterCommands 创建CLUSTER命令处理器
func NewClusterCommands(cluster *Cluster) *ClusterCommands {
	return &ClusterCommands{cluster: cluster}
}

// HandleCommand 处理CLUSTER命令
func (cc *ClusterCommands) HandleCommand(args []string) (any, error) {
	if len(args) == 0 {
		return nil, errors.New("ERR wrong number of arguments for 'cluster' command")
	}

	subcommand := strings.ToUpper(args[0])
	subArgs := args[1:]

	switch subcommand {
	case "NODES":
		return cc.handleNodes(subArgs)
	case "SLOTS":
		return cc.handleSlots(subArgs)
	case "SLOT-STATS":
		return cc.handleSlotStats(subArgs)
	case "SHARDS":
		return cc.handleShards(subArgs)
	case "INFO":
		return cc.handleInfo(subArgs)
	case "KEYSLOT":
		return cc.handleKeySlot(subArgs)
	case "GETKEYSINSLOT":
		return cc.handleGetKeysInSlot(subArgs)
	case "SETSLOT":
		return cc.handleSetSlot(subArgs)
	case "MEET":
		return cc.handleMeet(subArgs)
	case "FORGET":
		return cc.handleForget(subArgs)
	case "REPLICATE":
		return cc.handleReplicate(subArgs)
	case "FAILOVER":
		return cc.handleFailover(subArgs)
	case "SAVECONFIG":
		return cc.handleSaveConfig(subArgs)
	case "ADDSLOTS":
		return cc.handleAddSlots(subArgs)
	case "ADDSLOTSRANGE":
		return cc.handleAddSlotsRange(subArgs)
	case "DELSLOTS":
		return cc.handleDelSlots(subArgs)
	case "DELSLOTSRANGE":
		return cc.handleDelSlotsRange(subArgs)
	case "FLUSHSLOTS":
		return cc.handleFlushSlots(subArgs)
	case "COUNTKEYSINSLOT":
		return cc.handleCountKeysInSlot(subArgs)
	case "MYID":
		return cc.handleMyID(subArgs)
	case "MYSHARDID":
		return cc.handleMyShardID(subArgs)
	case "EPOCH":
		return cc.handleEpoch(subArgs)
	case "SLAVES", "REPLICAS":
		// REPLICAS 是 SLAVES 的别名（Redis 7.0 起）。
		return cc.handleSlaves(subArgs)
	case "SET-CONFIG-EPOCH":
		return cc.handleSetConfigEpoch(subArgs)
	case "HELP":
		return clusterHelpLines(), nil
	case "RESET":
		return cc.handleReset(subArgs)
	case "CALLS":
		return cc.handleCalls(subArgs)
	case "TOTALKEYS":
		return cc.handleTotalKeys(subArgs)
	case "BUMPEPOCH":
		return cc.handleBumpEpoch(subArgs)
	case "COUNT-FAILURE-REPORTS":
		return cc.handleCountFailureReports(subArgs)
	case "LINKS":
		return cc.handleLinks(subArgs)
	case "MIGRATESLOT":
		return cc.handleMigrateSlot(subArgs)
	case "DELKEYSINSLOT":
		return cc.handleDelKeysInSlot(subArgs)
	default:
		return nil, fmt.Errorf("ERR unknown subcommand '%s'. Try CLUSTER HELP.", subcommand)
	}
}

// handleNodes 处理CLUSTER NODES命令
func (cc *ClusterCommands) handleNodes(args []string) (string, error) {
	nodes := cc.cluster.GetClusterNodes()
	return strings.Join(nodes, "\n"), nil
}

// handleSlots 处理CLUSTER SLOTS命令
func (cc *ClusterCommands) handleSlots(args []string) (any, error) {
	slots := cc.cluster.GetClusterSlots()
	return slots, nil
}

// handleShards 返回 CLUSTER SHARDS（Redis 7 标准格式，redis-benchmark --cluster 依赖）。
// 格式：[[ "slots", [start,end,...], "nodes", [ [id,..,port(int),..,role,..,health,..], ... ] ], ...]
// 当前无副本拓扑，每个 shard 只含 master 节点；node 为 key/value 扁平数组。
func (cc *ClusterCommands) handleShards(args []string) (any, error) {
	cc.cluster.mu.RLock()
	defer cc.cluster.mu.RUnlock()

	// 按节点分组槽位
	nodeSlots := make(map[string][]uint32)
	for i := range uint32(SlotCount) {
		if cc.cluster.Slots[i] != nil {
			nodeSlots[cc.cluster.Slots[i].ID] = append(nodeSlots[cc.cluster.Slots[i].ID], i)
		}
	}

	shards := [][]any{}
	for nodeID, slotList := range nodeSlots {
		node := cc.cluster.Nodes[nodeID]
		if node == nil {
			continue
		}
		host, portStr, err := node.GetHostPort()
		if err != nil {
			continue
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			continue
		}

		// slots: [start, end, start, end, ...]
		ranges := mergeConsecutiveSlots(slotList)
		slotsArr := make([]any, 0, len(ranges)*2)
		for _, r := range ranges {
			slotsArr = append(slotsArr, int64(r.Start), int64(r.End))
		}

		nodeArr := []any{
			"id", node.ID,
			"port", int64(port),
			"ip", host,
			"endpoint", host,
			"role", "master",
			"replication-offset", int64(0),
			"health", "online",
		}

		shards = append(shards, []any{
			"slots", slotsArr,
			"nodes", []any{nodeArr},
		})
	}
	return shards, nil
}

// handleInfo 处理CLUSTER INFO命令
func (cc *ClusterCommands) handleInfo(args []string) (string, error) {
	myself := cc.cluster.GetMyself()
	epoch := cc.cluster.GetEpoch()

	cc.cluster.mu.RLock()
	totalNodes := len(cc.cluster.Nodes)
	assignedSlots := 0
	okSlots := 0
	clusterSize := 0
	for _, node := range cc.cluster.Nodes {
		if node.IsMaster() && !node.HasFailFlag() {
			clusterSize++
		}
	}
	// Redis 语义：slots_assigned/slots_ok 是"全集群"已分配槽数，
	// 不是本节点拥有的槽数（客户端据此判断集群是否完整）。
	for i := range uint32(SlotCount) {
		if cc.cluster.Slots[i] != nil {
			assignedSlots++
			if !cc.cluster.Slots[i].HasFailFlag() {
				okSlots++
			}
		}
	}
	state := "ok"
	if assignedSlots < SlotCount {
		state = "fail"
	}
	cc.cluster.mu.RUnlock()

	info := fmt.Sprintf(
		`cluster_state:%s
cluster_slots_assigned:%d
cluster_slots_ok:%d
cluster_slots_pfail:0
cluster_slots_fail:0
cluster_known_nodes:%d
cluster_size:%d
cluster_current_epoch:%d
cluster_my_epoch:%d
cluster_stats_messages_sent:0
cluster_stats_messages_received:0`,
		state,
		assignedSlots,
		okSlots,
		totalNodes,
		clusterSize,
		epoch,
		myself.Epoch,
	)

	return info, nil
}

// handleKeySlot 处理CLUSTER KEYSLOT命令
func (cc *ClusterCommands) handleKeySlot(args []string) (int64, error) {
	if len(args) != 1 {
		return 0, errors.New("ERR wrong number of arguments for 'cluster|keyslot' command")
	}
	key := args[0]
	slot := Slot(key)
	return int64(slot), nil
}

// handleGetKeysInSlot 处理CLUSTER GETKEYSINSLOT命令
func (cc *ClusterCommands) handleGetKeysInSlot(args []string) ([]string, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'cluster|getkeysinslot' command")
	}

	slot, err := strconv.ParseUint(args[0], 10, 32)
	if err != nil {
		return nil, errors.New("ERR value is not an integer or out of range")
	}

	count, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || count < 0 {
		return nil, errors.New("ERR value is not an integer or out of range")
	}

	if slot >= uint64(SlotCount) {
		return nil, errors.New("ERR Invalid slot")
	}

	keys := []string{}
	err = cc.cluster.Store.IterateRawKeys(func(rawKey string) bool {
		if Slot(rawKey) == uint32(slot) {
			keys = append(keys, rawKey)
			if len(keys) >= int(count) {
				return false
			}
		}
		return true
	})
	if err != nil {
		return nil, err
	}

	return keys, nil
}

// handleSetSlot 处理CLUSTER SETSLOT命令
func (cc *ClusterCommands) handleSetSlot(args []string) (string, error) {
	if len(args) < 2 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|setslot' command")
	}

	slot, err := strconv.ParseUint(args[0], 10, 32)
	if err != nil || slot >= SlotCount {
		return "", errors.New("ERR Invalid or out of range slot")
	}

	subcommand := strings.ToUpper(args[1])
	subArgs := args[2:]

	switch subcommand {
	case "IMPORTING":
		if len(subArgs) < 1 {
			return "", errors.New("ERR wrong number of arguments for 'cluster|setslot' command")
		}
		cc.cluster.SetSlotImporting(uint32(slot), subArgs[0])
		logger.Logger.Info().Uint32("slot", uint32(slot)).Str("source", subArgs[0]).Msg("cluster SETSLOT IMPORTING")
		return "OK", nil
	case "MIGRATING":
		if len(subArgs) < 1 {
			return "", errors.New("ERR wrong number of arguments for 'cluster|setslot' command")
		}
		cc.cluster.SetSlotMigrating(uint32(slot), subArgs[0])
		logger.Logger.Info().Uint32("slot", uint32(slot)).Str("target", subArgs[0]).Msg("cluster SETSLOT MIGRATING")
		return "OK", nil
	case "STABLE":
		// 清除槽位迁移状态（MIGRATING 和 IMPORTING）
		cc.cluster.ClearSlotMigration(uint32(slot))
		logger.Logger.Info().Uint32("slot", uint32(slot)).Msg("cluster SETSLOT STABLE")
		return "OK", nil
	case "NODE":
		// 设置槽位所属节点
		if len(subArgs) < 1 {
			return "", errors.New("ERR wrong number of arguments")
		}
		nodeID := subArgs[0]
		err := cc.cluster.AssignSlot(uint32(slot), nodeID)
		if err != nil {
			return "", err
		}
		return "OK", nil
	default:
		return "", errors.New("ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP")
	}
}

// handleMigrateSlot 处理CLUSTER MIGRATESLOT命令
// 将指定槽位的所有 key 从当前节点迁移到目标节点
// 语法: CLUSTER MIGRATESLOT <slot> <targetNodeID> [COPY]
func (cc *ClusterCommands) handleMigrateSlot(args []string) (string, error) {
	if len(args) < 2 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|migrateslot' command")
	}

	slot, err := strconv.ParseUint(args[0], 10, 32)
	if err != nil {
		return "", errors.New("ERR invalid slot number")
	}

	if slot >= SlotCount {
		return "", errors.New("ERR Invalid or out of range slot")
	}
	targetNodeID := args[1]
	copyKeys := len(args) >= 3 && strings.EqualFold(args[2], "COPY")

	// server CLUSTER/EXEC 已在外层持 repl 策略读锁；调用无门实现，
	// 避免迁移过程在 writer 排队时嵌套 RLock 自死锁。
	if err := cc.cluster.migrateSlotCrashSafe(uint32(slot), targetNodeID, copyKeys); err != nil {
		return "", fmt.Errorf("ERR %v", err)
	}

	return "OK", nil
}

// handleDelKeysInSlot deletes all keys that hash to the given slot.
// Used for Phase-1 abort cleanup on the IMPORTING target (orphan RESTORE keys).
// Syntax: CLUSTER DELKEYSINSLOT <slot>
// Returns the number of keys deleted as a RESP integer (via HandleCommand int path).
func (cc *ClusterCommands) handleDelKeysInSlot(args []string) (any, error) {
	if len(args) < 1 {
		return nil, errors.New("ERR wrong number of arguments for 'cluster|delkeysinslot' command")
	}
	slot, err := strconv.ParseUint(args[0], 10, 32)
	if err != nil || slot >= SlotCount {
		return nil, errors.New("ERR Invalid or out of range slot")
	}
	n, err := cc.cluster.DelKeysInSlot(uint32(slot))
	if err != nil {
		return nil, fmt.Errorf("ERR %v", err)
	}
	return int64(n), nil
}

// handleMeet 处理CLUSTER MEET命令
// 2 个参数（ip, port）：用户发起的 MEET，连接到目标节点并交换信息
// 3 个参数（ip, port, peerNodeID）：其他节点发起的内部 MEET，添加该节点到本地表
func (cc *ClusterCommands) handleMeet(args []string) (string, error) {
	if len(args) < 2 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|meet' command")
	}

	ip := args[0]
	portStr := args[1]
	if _, err := strconv.Atoi(portStr); err != nil {
		return "", fmt.Errorf("ERR Invalid base port specified: %s", portStr)
	}

	addr := net.JoinHostPort(ip, portStr)

	// Internal MEET from another node: 3 args (ip, port, peerNodeID)
	if len(args) >= 3 {
		peerNodeID := args[2]
		node := NewNode(peerNodeID, addr)
		node.EnsureMasterFlag()
		cc.cluster.AddNode(node)
		logger.Logger.Info().
			Str("peer", peerNodeID).
			Str("addr", addr).
			Msg("cluster MEET: added peer from internal handshake")

		// Establish reverse bus connection to the peer
		if cc.cluster.Bus != nil {
			busAddr := node.GetBusAddr()
			if err := cc.cluster.Bus.Connect(busAddr, peerNodeID); err != nil {
				logger.Logger.Warn().
					Err(err).
					Str("peer", peerNodeID).
					Str("bus", busAddr).
					Msg("cluster MEET: reverse bus connect failed")
			}
		}

		// Return our own node ID so the caller can update its node table
		return cc.cluster.Myself.ID, nil
	}

	// User-facing MEET: connect to target and perform handshake
	// First, add a placeholder node for the target
	nodeID, err := generateNodeID()
	if err != nil {
		return "", err
	}
	placeholder := NewNode(nodeID, addr)
	placeholder.EnsureMasterFlag()
	cc.cluster.AddNode(placeholder)

	// Connect to the target and send handshake
	myIP, myPort, err := cc.cluster.Myself.GetHostPort()
	if err != nil {
		// Fallback: keep placeholder, no handshake
		logger.Logger.Warn().Err(err).Msg("cluster MEET: failed to parse own address, skipping handshake")
		return "OK", nil
	}

	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		logger.Logger.Warn().Err(err).Str("target", addr).Msg("cluster MEET: failed to connect to target")
		return "OK", nil
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	// Send: CLUSTER MEET <myIP> <myPort> <myNodeID>
	myNodeID := cc.cluster.Myself.ID
	cmd := fmt.Sprintf(
		"*5\r\n$7\r\nCLUSTER\r\n$4\r\nMEET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
		len(myIP),
		myIP,
		len(myPort),
		myPort,
		len(myNodeID),
		myNodeID,
	)
	if _, err := conn.Write([]byte(cmd)); err != nil {
		logger.Logger.Warn().Err(err).Str("target", addr).Msg("cluster MEET: handshake write failed")
		return "OK", nil
	}

	// Read response: expect bulk string with target's node ID
	reader := bufio.NewReader(conn)
	resp, err := proto.ReadRESP(reader)
	if err != nil {
		logger.Logger.Warn().Err(err).Str("target", addr).Msg("cluster MEET: handshake read failed")
		return "OK", nil
	}

	if len(resp.Args) >= 1 {
		realNodeID := string(resp.Args[0])
		if realNodeID != "" && realNodeID != nodeID {
			// Update node table with the real node ID from the target
			cc.cluster.mu.Lock()
			delete(cc.cluster.Nodes, nodeID)
			if existing, ok := cc.cluster.Nodes[realNodeID]; ok {
				existing.UpdatePong()
			} else {
				node := NewNode(realNodeID, addr)
				node.EnsureMasterFlag()
				node.UpdatePong()
				cc.cluster.Nodes[realNodeID] = node
			}
			node := cc.cluster.Nodes[realNodeID]
			cc.cluster.mu.Unlock()

			// Clean up any stale bus connection under the old placeholder ID
			if cc.cluster.Bus != nil {
				cc.cluster.Bus.Disconnect(nodeID)
			}

			if err := cc.cluster.SaveConfig(); err != nil {
				logger.Logger.Warn().Err(err).Msg("cluster MEET: failed to persist config")
			}

			// Establish persistent bus connection
			if cc.cluster.Bus != nil {
				busAddr := node.GetBusAddr()
				if err := cc.cluster.Bus.Connect(busAddr, realNodeID); err != nil {
					logger.Logger.Warn().Err(err).Str("peer", realNodeID).Str("bus", busAddr).Msg("cluster MEET: bus connect failed")
				}
			}

			logger.Logger.Info().
				Str("peer", realNodeID).
				Str("addr", addr).
				Msg("cluster MEET: handshake complete")
		}
	}

	return "OK", nil
}

// handleForget 处理CLUSTER FORGET命令
func (cc *ClusterCommands) handleForget(args []string) (string, error) {
	if len(args) != 1 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|forget' command")
	}

	nodeID := args[0]

	cc.cluster.mu.Lock()
	defer cc.cluster.mu.Unlock()

	if nodeID == cc.cluster.Myself.ID {
		return "", errors.New("ERR I can't forget myself")
	}
	if cc.cluster.Nodes[nodeID] == nil {
		return "", fmt.Errorf("ERR Unknown node %s", nodeID)
	}

	delete(cc.cluster.Nodes, nodeID)
	cc.cluster.Epoch++
	cc.cluster.Myself.SetEpoch(cc.cluster.Epoch)
	for i := range uint32(SlotCount) {
		if cc.cluster.Slots[i] != nil && cc.cluster.Slots[i].ID == nodeID {
			cc.cluster.setSlotOwnerLocked(i, cc.cluster.Myself, cc.cluster.Epoch)
		}
	}

	return "OK", nil
}

// handleReplicate 处理CLUSTER REPLICATE命令
func (cc *ClusterCommands) handleReplicate(args []string) (string, error) {
	if len(args) < 1 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|replicate' command")
	}

	masterID := args[0]

	cc.cluster.mu.Lock()

	master := cc.cluster.Nodes[masterID]
	if master == nil {
		cc.cluster.mu.Unlock()
		return "", fmt.Errorf("ERR Unknown node %s", masterID)
	}

	cc.cluster.Myself.SetRoleAsSlave(masterID)

	cc.cluster.Epoch++
	master.SetEpoch(cc.cluster.Epoch)
	for i := range uint32(SlotCount) {
		if cc.cluster.Slots[i] == cc.cluster.Myself {
			cc.cluster.setSlotOwnerLocked(i, master, cc.cluster.Epoch)
		}
	}
	cc.cluster.Myself.ClearSlots()
	cc.cluster.mu.Unlock()

	if err := cc.cluster.SaveConfig(); err != nil {
		logger.Logger.Warn().Err(err).Msg("CLUSTER SETSLOT: failed to persist config")
	}
	return "OK", nil
}

// handleSaveConfig 处理CLUSTER SAVECONFIG命令
func (cc *ClusterCommands) handleSaveConfig(args []string) (string, error) {
	if len(args) != 0 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|saveconfig' command")
	}
	if err := cc.cluster.SaveConfig(); err != nil {
		return "", fmt.Errorf("ERR saving cluster config: %v", err)
	}
	return "OK", nil
}

// handleAddSlots 处理CLUSTER ADDSLOTS命令
func (cc *ClusterCommands) handleAddSlots(args []string) (string, error) {
	if len(args) == 0 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|addslots' command")
	}

	slots := make([]uint32, 0, len(args))
	for _, arg := range args {
		slot, err := strconv.ParseUint(arg, 10, 32)
		if err != nil || slot >= uint64(SlotCount) {
			return "", errors.New("ERR Invalid or out of range slot")
		}
		slots = append(slots, uint32(slot))
	}

	// 批量分配 + 单次 SaveConfig，避免逐槽持久化的 O(N²) 开销。
	if err := cc.cluster.AssignSlots(slots, cc.cluster.Myself.ID); err != nil {
		return "", err
	}

	return "OK", nil
}

// handleAddSlotsRange 处理CLUSTER ADDSLOTSRANGE <start> <end>命令
// 将连续范围内的所有槽位分配给当前节点
func (cc *ClusterCommands) handleAddSlotsRange(args []string) (string, error) {
	if len(args) < 2 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|addslotsrange' command")
	}

	start, err := strconv.ParseUint(args[0], 10, 32)
	if err != nil || start >= SlotCount {
		return "", errors.New("ERR Invalid or out of range slot")
	}

	end, err := strconv.ParseUint(args[1], 10, 32)
	if err != nil || end >= SlotCount {
		return "", errors.New("ERR Invalid or out of range slot")
	}

	if start > end {
		return "", fmt.Errorf("ERR start slot %d is greater than end slot %d", start, end)
	}

	if err := cc.cluster.AssignSlotRange(uint32(start), uint32(end), cc.cluster.Myself.ID); err != nil {
		return "", err
	}

	return "OK", nil
}

// handleDelSlotsRange 处理 CLUSTER DELSLOTSRANGE <start> <end>（与 ADDSLOTSRANGE 对称）。
func (cc *ClusterCommands) handleDelSlotsRange(args []string) (string, error) {
	if len(args) < 2 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|delslotsrange' command")
	}

	start, err := strconv.ParseUint(args[0], 10, 32)
	if err != nil || start >= SlotCount {
		return "", errors.New("ERR Invalid or out of range slot")
	}

	end, err := strconv.ParseUint(args[1], 10, 32)
	if err != nil || end >= SlotCount {
		return "", errors.New("ERR Invalid or out of range slot")
	}

	if start > end {
		return "", fmt.Errorf("ERR start slot %d is greater than end slot %d", start, end)
	}

	if err := cc.cluster.RemoveSlotRange(uint32(start), uint32(end)); err != nil {
		return "", err
	}

	return "OK", nil
}

// handleSetConfigEpoch 处理 CLUSTER SET-CONFIG-EPOCH <epoch>。
func (cc *ClusterCommands) handleSetConfigEpoch(args []string) (string, error) {
	if len(args) != 1 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|set-config-epoch' command")
	}
	epoch, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || epoch < 0 {
		return "", errors.New("ERR Invalid epoch")
	}
	if err := cc.cluster.SetConfigEpoch(epoch); err != nil {
		return "", err
	}
	return "OK", nil
}

// clusterHelpLines 返回 CLUSTER HELP 子命令清单。
func clusterHelpLines() []string {
	return []string{
		"CLUSTER <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
		"ADDSLOTS <slot> [slot ...]",
		"ADDSLOTSRANGE <start-slot> <end-slot>",
		"BUMPEPOCH",
		"COUNT-FAILURE-REPORTS <node-id>",
		"COUNTKEYSINSLOT <slot>",
		"DELKEYSINSLOT <slot>",
		"DELSLOTS <slot> [slot ...]",
		"DELSLOTSRANGE <start-slot> <end-slot>",
		"FAILOVER [FORCE|TAKEOVER]",
		"FLUSHSLOTS",
		"FORGET <node-id>",
		"GETKEYSINSLOT <slot> <count>",
		"HELP",
		"INFO",
		"KEYSLOT <key>",
		"LINKS",
		"MEET <ip> <port> [cluster-bus-port]",
		"MIGRATESLOT <slot> <target-node-id> [COPY]",
		"MYID",
		"MYSHARDID",
		"NODES",
		"REPLICAS <node-id>",
		"REPLICATE <node-id>",
		"RESET [HARD|SOFT]",
		"SAVECONFIG",
		"SET-CONFIG-EPOCH <epoch>",
		"SETSLOT <slot> IMPORTING|MIGRATING|STABLE|NODE <node-id>",
		"SHARDS",
		"SLAVES <node-id>",
		"SLOT-STATS SLOTSRANGE <start-slot> <end-slot>",
		"SLOTS",
	}
}

// handleDelSlots 处理CLUSTER DELSLOTS命令
func (cc *ClusterCommands) handleDelSlots(args []string) (string, error) {
	if len(args) == 0 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|delslots' command")
	}

	for _, arg := range args {
		slot, err := strconv.ParseUint(arg, 10, 32)
		if err != nil || slot >= uint64(SlotCount) {
			return "", errors.New("ERR Invalid or out of range slot")
		}

		if err := cc.cluster.RemoveSlot(uint32(slot)); err != nil {
			return "", err
		}
	}

	return "OK", nil
}

// handleFlushSlots 处理CLUSTER FLUSHSLOTS命令
func (cc *ClusterCommands) handleFlushSlots(args []string) (string, error) {
	if len(args) != 0 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|flushslots' command")
	}
	cc.cluster.mu.Lock()
	defer cc.cluster.mu.Unlock()

	for i := range uint32(SlotCount) {
		if cc.cluster.Slots[i] == cc.cluster.Myself {
			cc.cluster.setSlotOwnerLocked(i, nil, 0)
		}
	}
	cc.cluster.Myself.ClearSlots()

	return "OK", nil
}

// handleCountKeysInSlot 处理CLUSTER COUNTKEYSINSLOT命令
func (cc *ClusterCommands) handleCountKeysInSlot(args []string) (int64, error) {
	if len(args) != 1 {
		return 0, errors.New("ERR wrong number of arguments for 'cluster|countkeysinslot' command")
	}

	slot, err := strconv.ParseUint(args[0], 10, 32)
	if err != nil {
		return 0, errors.New("ERR value is not an integer or out of range")
	}

	if slot >= uint64(SlotCount) {
		return 0, errors.New("ERR Invalid slot")
	}

	var count int64
	err = cc.cluster.Store.IterateRawKeys(func(rawKey string) bool {
		if Slot(rawKey) == uint32(slot) {
			count++
		}
		return true
	})
	if err != nil {
		return 0, err
	}

	return count, nil
}

// handleSlotStats 处理CLUSTER SLOT-STATS SLOTSRANGE <start> <end>：
// 返回本节点负责的、落在 [start,end] 内各槽的使用统计（当前仅 key-count），
// 格式 [[slot, ["key-count", n]], ...]（含 0 key 的负责槽，与 Redis 一致）。
func (cc *ClusterCommands) handleSlotStats(args []string) (any, error) {
	if len(args) != 3 || !strings.EqualFold(args[0], "SLOTSRANGE") {
		return nil, errors.New("ERR wrong number of arguments for 'cluster|slot-stats' command")
	}
	start, err1 := strconv.ParseUint(args[1], 10, 32)
	end, err2 := strconv.ParseUint(args[2], 10, 32)
	if err1 != nil || err2 != nil {
		return nil, errors.New("ERR value is not an integer or out of range")
	}
	if start > end || end >= uint64(SlotCount) {
		return nil, errors.New("ERR Invalid slot range")
	}

	cc.cluster.mu.RLock()
	owned := make(map[uint32]bool)
	for i := start; i <= end; i++ {
		if cc.cluster.Slots[i] == cc.cluster.Myself {
			owned[uint32(i)] = true
		}
	}
	cc.cluster.mu.RUnlock()

	counts := make(map[uint32]int64)
	err := cc.cluster.Store.IterateRawKeys(func(rawKey string) bool {
		s := Slot(rawKey)
		if owned[s] {
			counts[s]++
		}
		return true
	})
	if err != nil {
		return nil, err
	}

	result := make([]any, 0, len(owned))
	for i := start; i <= end; i++ {
		s := uint32(i)
		if owned[s] {
			result = append(result, []any{int64(s), []any{"key-count", counts[s]}})
		}
	}
	return result, nil
}

// handleMyID 处理CLUSTER MYID命令
func (cc *ClusterCommands) handleMyID(args []string) (string, error) {
	if len(args) != 0 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|myid' command")
	}
	return cc.cluster.Myself.ID, nil
}

// handleMyShardID 处理CLUSTER MYSHARDID命令：返回本节点所属 shard 的 40 hex ID。
// replica 继承其 master 的 shardID（Cluster.GetMyShardID）。
func (cc *ClusterCommands) handleMyShardID(args []string) (string, error) {
	if len(args) != 0 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|myshardid' command")
	}
	return cc.cluster.GetMyShardID(), nil
}

// handleEpoch 处理CLUSTER EPOCH命令
func (cc *ClusterCommands) handleEpoch(args []string) (int64, error) {
	return cc.cluster.GetEpoch(), nil
}

// handleSlaves 处理CLUSTER SLAVES命令
func (cc *ClusterCommands) handleSlaves(args []string) ([]string, error) {
	if len(args) < 1 {
		return nil, errors.New("ERR wrong number of arguments for 'cluster|slaves' command")
	}

	nodeID := args[0]

	cc.cluster.mu.RLock()
	defer cc.cluster.mu.RUnlock()

	master := cc.cluster.Nodes[nodeID]
	if master == nil {
		return nil, fmt.Errorf("ERR Unknown node %s", nodeID)
	}

	slaves := []string{}
	for _, node := range cc.cluster.Nodes {
		if node.GetMasterID() == nodeID {
			slaves = append(slaves, cc.cluster.formatNodeLine(node))
		}
	}

	return slaves, nil
}

// handleReset 处理CLUSTER RESET命令
func (cc *ClusterCommands) handleReset(args []string) (string, error) {
	// 默认使用SOFT重置；仅接受可选 HARD/SOFT，其余报 syntax error。
	hard := false
	if len(args) > 1 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|reset' command")
	}
	for _, arg := range args {
		if strings.EqualFold(arg, "HARD") {
			hard = true
		} else if !strings.EqualFold(arg, "SOFT") {
			return "", errors.New("ERR syntax error")
		}
	}

	cc.cluster.mu.Lock()
	defer cc.cluster.mu.Unlock()

	// 清除所有节点（除了自己）
	cc.cluster.Nodes = make(map[string]*Node)
	cc.cluster.Nodes[cc.cluster.Myself.ID] = cc.cluster.Myself

	// 重置槽位分配
	if hard {
		// HARD: 清除所有槽位
		for i := range uint32(SlotCount) {
			cc.cluster.setSlotOwnerLocked(i, nil, 0)
		}
		cc.cluster.Myself.ClearSlots()
	} else {
		// SOFT: 保留当前节点的槽位
		for i := range uint32(SlotCount) {
			if cc.cluster.Slots[i] != cc.cluster.Myself {
				cc.cluster.setSlotOwnerLocked(i, nil, 0)
			}
		}
		// 重新计算自己的槽位范围
		mySlots := []uint32{}
		for i := range uint32(SlotCount) {
			if cc.cluster.Slots[i] == cc.cluster.Myself {
				mySlots = append(mySlots, i)
			}
		}
		ranges := mergeConsecutiveSlots(mySlots)
		cc.cluster.Myself.SetSlots(ranges)
	}

	cc.cluster.Myself.SetRoleAsMaster()

	// 增加纪元
	cc.cluster.Epoch++

	return "OK", nil
}

// clusterStats 用于存储集群调用统计（保留供回退读取，真实统计由
// SetCallsStatsProvider 注入的 provider 提供）。
type clusterStats struct {
	CommandsProcessed int64
	NetInputBytes     int64
	NetOutputBytes    int64
}

var globalClusterStats = &clusterStats{
	CommandsProcessed: 0,
	NetInputBytes:     0,
	NetOutputBytes:    0,
}

// callsStatsProvider 由 server 层注入（SetCallsStatsProvider），返回本节点
// 真实命令统计。nil 时 handleCalls 回退 globalClusterStats（恒 0，假实现）。
var callsStatsProvider func() (processed int64, inputBytes int64, outputBytes int64)

// SetCallsStatsProvider 注册真实统计源。server 层在启动时注入
// （TotalCommandsProcessed / TotalInputBytes / TotalOutputBytes），
// 使 CLUSTER CALLS 返回本节点实际处理的命令与字节量。
func SetCallsStatsProvider(fn func() (int64, int64, int64)) {
	callsStatsProvider = fn
}

// handleCalls 处理CLUSTER CALLS命令
func (cc *ClusterCommands) handleCalls(args []string) ([]any, error) {
	cc.cluster.mu.RLock()
	defer cc.cluster.mu.RUnlock()

	processed := globalClusterStats.CommandsProcessed
	inputBytes := globalClusterStats.NetInputBytes
	outputBytes := globalClusterStats.NetOutputBytes
	if callsStatsProvider != nil {
		processed, inputBytes, outputBytes = callsStatsProvider()
	}

	result := make([]any, 0, 4*len(cc.cluster.Nodes))
	for _, node := range cc.cluster.Nodes {
		result = append(result, node.ID)
		result = append(result, processed)
		result = append(result, inputBytes)
		result = append(result, outputBytes)
	}

	return result, nil
}

// handleTotalKeys 处理CLUSTER TOTALKEYS命令
func (cc *ClusterCommands) handleTotalKeys(args []string) (int64, error) {
	// Redis 7.4+ 语法：CLUSTER TOTALKEYS（无参数），返回数据库键总数。
	if len(args) != 0 {
		return 0, errors.New("ERR wrong number of arguments for 'cluster|totalkeys' command")
	}
	// 复用 IterateRawKeys 全量遍历（与 COUNTKEYSINSLOT/GETKEYSINSLOT
	// 同一迭代器路径），统计用户键数量。
	var total int64
	err := cc.cluster.Store.IterateRawKeys(func(rawKey string) bool {
		total++
		return true
	})
	if err != nil {
		return 0, err
	}
	return total, nil
}

// handleBumpEpoch 处理CLUSTER BUMPEPOCH命令
func (cc *ClusterCommands) handleBumpEpoch(args []string) (string, error) {
	if len(args) != 0 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|bumpepoch' command")
	}
	// Increment the cluster epoch
	cc.cluster.IncrementEpoch()
	return "BUMPED", nil
}

// handleCountFailureReports 处理CLUSTER COUNT-FAILURE-REPORTS命令
// handleFailover 处理CLUSTER FAILOVER [FORCE|TAKEOVER]：在 replica 上手动提升为 master。
// master 上执行报错（与 Redis 一致）。FORCE/TAKEOVER 在本简化拓扑模型下仅作参数接受。
func (cc *ClusterCommands) handleFailover(args []string) (string, error) {
	if len(args) > 1 {
		return "", errors.New("ERR wrong number of arguments for 'cluster|failover' command")
	}
	if len(args) == 1 {
		switch strings.ToUpper(args[0]) {
		case "FORCE", "TAKEOVER":
			// 简化拓扑模型下仅接受参数；是否要求 master 在线不在本模型强制。
		default:
			return "", errors.New("ERR unknown option for CLUSTER FAILOVER")
		}
	}
	if !cc.cluster.Myself.IsSlave() || cc.cluster.Myself.GetMasterID() == "" {
		return "", errors.New("ERR You should send CLUSTER FAILOVER to a replica")
	}
	if err := cc.cluster.FailoverToMaster(); err != nil {
		return "", err
	}
	return "OK", nil
}

func (cc *ClusterCommands) handleCountFailureReports(args []string) (int64, error) {
	if len(args) != 1 {
		return 0, errors.New("ERR wrong number of arguments for 'cluster|count-failure-reports' command")
	}
	cc.cluster.mu.RLock()
	node := cc.cluster.Nodes[args[0]]
	cc.cluster.mu.RUnlock()
	if node == nil {
		return 0, fmt.Errorf("ERR Unknown node %s", args[0])
	}
	// Simplified: return 0 (no failure tracking in BoltDB)
	return 0, nil
}

// handleLinks 处理CLUSTER LINKS命令
func (cc *ClusterCommands) handleLinks(args []string) ([][]string, error) {
	if len(args) != 0 {
		return nil, errors.New("ERR wrong number of arguments for 'cluster|links' command")
	}
	// Return inter-node connection info
	// Simplified: return empty array (no persistent cluster bus connections tracked)
	return [][]string{}, nil
}
