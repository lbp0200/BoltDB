# CLUSTER 集群深度实施方案：MYSHARDID / SLOT-STATS / FAILOVER

> 状态：待执行（交给 fast 模型）。规划日期 2026-12-23，基于 HEAD `a77bc49`。
> 执行环境约束见文末「强制工程纪律」。

## 1. 背景与目标

命令面完整性差分（`docs/audits/command-surface-differential-2026-12-23.md`）已收口顶层命令与
多数容器子命令，CLUSTER 仅剩 3 个未实现子命令：`MYSHARDID`、`SLOT-STATS`、`FAILOVER`。
本方案按**由小到大、独立可交付**拆为三个阶段，每阶段独立测试、独立提交。

- **MYSHARDID**（小）：返回本节点所属 shard 的 40 字符十六进制 ID。
- **SLOT-STATS**（中）：返回本节点各槽位的使用统计（当前仅 `key-count`）。
- **FAILOVER**（大，需拆子阶段）：在 replica 上手动提升为 master 的**拓扑切换**。

## 2. 现状架构盘点（已实测核对）

### 2.1 Cluster / Node 结构（`internal/cluster/cluster.go`、`node.go`）

```go
type Cluster struct {
    Myself  *Node
    Nodes   map[string]*Node
    Slots   [SlotCount]*Node      // 槽 → owner
    slotEpochs [SlotCount]int64
    Store   *store.BotreonStore
    Epoch   int64
    Gossip  *Gossiper
    Bus     *ClusterBus
    pfailReports map[string]map[string]struct{}
    usurpedSlots map[string][]SlotRange // FAIL 晋升接管的槽，用于恢复归还
}
type Node struct {
    ID string            // 40 hex，loadPersistedNodeID 持久化
    Addr, BusAddr string
    Flags []string       // master/slave/myself/fail...
    MasterID string       // slave → master
    Epoch int64
    Slots []SlotRange
    // 无 shardID 字段
}
```

- `NewCluster` 中 `loadPersistedNodeID(store.GetDB(), addr)` 已演示**节点级 ID 的持久化恢复**，
  MYSHARDID 的 shardID 持久化可复用同一模式（见 §3.2）。
- `SetRoleAsSlave(masterID)`、`EnsureMasterFlag()`、`PromotePFailToFail()`、`MarkNodePFail` 已存在。
- `usurpFailedNodeSlots`（自动 FAIL 时接管槽）与 `recoverFailedNode`（恢复归还）是 FAILOVER
  可复用的槽接管逻辑参照。

### 2.2 复制拓扑 vs 数据复制（关键边界）

`handleReplicate`（commands.go）只做：设置 `Myself.SetRoleAsSlave(masterID)` → 把本节点槽转给
master → `ClearSlots()` → `SaveConfig()`。**全函数没有任何 `StartSlaveReplication` 调用**。

结论：BoltDB cluster 的 replica 是**拓扑角色**，数据复制由 server 层独立的 `REPLICAOF`
（`internal/replication/psync.go: StartSlaveReplication`）承担，两者不自动联动。
→ FAILOVER 只能实现**拓扑切换**，不得冒充 Redis 的 offset 对齐数据级故障转移（见 §6 边界）。

### 2.3 槽位 key 计数（SLOT-STATS 复用）

`handleCountKeysInSlot`（commands.go）已用 `cc.cluster.Store.IterateRawKeys(...)` 按槽计数；
`handleTotalKeys`、`DelKeysInSlot` 也在。SLOT-STATS 直接复用该计数能力。

### 2.4 子命令注册点

- dispatch：`internal/cluster/commands.go` 的 `switch`（现有 NODES/SLOTS/.../HELP）。
- ACL catalog：`internal/server/acl_command_metadata_generated.go` 含 `cluster|myshardid`?
  ——执行时先 `rg 'myshardid|slot-stats|failover' internal/server/acl_command_metadata_generated.go`
  确认是否已注册；缺则补（参考 `cluster|myid` 行：`{Categories: []string{"slow"}, KeySpecs: nil}`）。

## 3. Redis 8.2.1 参考语义（本机 cluster 实测）

### 3.1 MYSHARDID

```
> CLUSTER MYSHARDID  → "5a7b9fe84f20a43f49e968e323a044b6ace61d3c"
> CLUSTER MYID       → "89e5f4667e07769e66b605055f6bf64aa079dc7a"   # 与 shardID 不同！
```
- shardID 是**独立的 40 hex ID**，不等于 nodeID；节点首次成为 master 时生成并持久化。
- replica 的 shardID == 其 master 的 shardID（继承）。
- 无参数；多参数报错。

### 3.2 SLOT-STATS

```
> CLUSTER SLOT-STATS                       → ERR wrong number of arguments ...
> CLUSTER SLOT-STATS SLOTSRANGE 0 100      → (空数组，无槽时)
# 分配 0,1,2 后：
> CLUSTER SLOT-STATS SLOTSRANGE 0 100
  0) 0  1) "key-count"  2) 0
  3) 1  4) "key-count"  5) 0
  6) 2  7) "key-count"  8) 0
> CLUSTER SLOT-STATS SLOT 0                → ERR unknown subcommand ...
```
- 仅支持 `SLOTSRANGE <start> <end>`（Redis 也支持 `SLOT <n>` 的较新版本，本机 8.2.1 报 unknown，
  故**只实现 SLOTSRANGE**）。
- 返回**扁平数组**：`[slot, "key-count", count, slot, "key-count", count, ...]`，仅含本节点负责的、
  落在 [start,end] 内的槽。本机 Redis 仅输出 `key-count` 一种 metric。
- 注意：RESP 下是嵌套 `[[slot, ["key-count", count]], ...]`，redis-cli 展平显示。

### 3.3 FAILOVER

```
> CLUSTER FAILOVER            → ERR You should send CLUSTER FAILOVER to a replica   # master 上
> CLUSTER FAILOVER FORCE      → 同上（master 报错）
> CLUSTER FAILOVER TAKEOVER   → 同上
```
- 语法 `CLUSTER FAILOVER [FORCE|TAKEOVER]`，仅在 replica 上有效。
- FORCE：不等待 master 确认即切换（master 可能已失联）；TAKEOVER：更激进，跳过 offset 检查。
- 本方案 FAILOVER 只实现**拓扑切换 + 错误路径**，数据 offset 语义声明为边界（§6）。

## 4. 分阶段实施

### 阶段 1：MYSHARDID

**改动**
1. `internal/cluster/node.go`：`Node` 增加 `ShardID string` 字段（含读写锁访问器，仿现有字段）。
2. `internal/cluster/cluster.go`：
   - 新增 `loadOrCreateShardID(store, addr) string`，复用 `loadPersistedNodeID` 的持久化模式
     （新持久化 key，如 `cluster:shardid:<addr>`；生成用现有 `generateNodeID()` 同款 40 hex 随机）。
   - `NewCluster`：为 `Myself` 设置 shardID（master 用自己的）。
3. `internal/cluster/commands.go`：dispatch 增 `case "MYSHARDID": return cc.cluster.Myself.GetShardID()`；
   replica 时返回 `Nodes[MasterID].ShardID`（继承 master）。
4. gossip 同步（如 replica 需感知 master shardID）：在 node 交换信息中带 shardID；
   **若阶段 1 只做 master/单机场景，可先把 replica 继承标注为后续，先返回自身 shardID**。

**测试**：`internal/cluster/cluster_test.go` 增 `TestClusterMyShardID`——shardID 为 40 hex、
与 MYID 不同、重启持久化不变、replica 继承 master。

**验收**：单节点 `CLUSTER MYSHARDID` 返回稳定 40 hex；与 MYID 不同。

### 阶段 2：SLOT-STATS

**改动** `internal/cluster/commands.go`：
- dispatch 增 `case "SLOT-STATS"` → `handleSlotStats`。
- `handleSlotStats(args)`：解析 `SLOTSRANGE start end`（缺参/非法报错，与参考一致）；
  遍历本节点 `Myself.Slots`（或 `Cluster.Slots[i]==Myself`）落在范围内的槽，逐槽复用
  CountKeysInSlot 的计数逻辑，组装嵌套数组 `[[slot, ["key-count", n]], ...]`。
- 注意返回类型要走 RESP 嵌套数组（参考 GETKEYSANDFLAGS 的 `proto.NestedArray` 组装方式，
  见 `internal/server/command_info.go`）。

**测试**：`TestClusterSlotStats`——分配若干槽、写入已知槽内 key（用 `CLUSTER KEYSLOT` 选 key），
断言返回 `key-count` 正确、范围过滤正确、缺参/非法参数报错与参考一致。

**验收**：与 Redis 同语料（SLOTSRANGE 各区间）输出一致。

### 阶段 3：FAILOVER（拆 3a/3b）

**3a 错误路径 + 参数解析（先行，小）**
- dispatch 增 `case "FAILOVER"` → `handleFailover`。
- master 上执行返回 `ERR You should send CLUSTER FAILOVER to a replica`（与参考一致）。
- 解析可选 `FORCE`/`TAKEOVER`，非法选项报错。
- 测试：master 上报错、参数解析。

**3b replica 拓扑切换（核心，需谨慎）**
- replica 上 `CLUSTER FAILOVER [FORCE|TAKEOVER]`：
  1. 校验 `Myself` 是 slave 且有 `MasterID`；FORCE/TAKEOVER 决定是否要求 master 在线。
  2. 接管 master 的全部槽：参考 `usurpFailedNodeSlots` 的槽接管 + `AssignSlots` 的批量持久化
     （TD-7 已把 ADDSLOTS 优化为单次 SaveConfig，复用批量模式避免 O(N²)）。
  3. `Myself` 转 master（`EnsureMasterFlag`、清 MasterID）、`Epoch++`、更新 `slotEpochs`。
  4. 旧 master 标为 slave 指向新 master（拓扑互换）。
  5. `SaveConfig()` 一次 + gossip 广播新配置（复用现有 gossip 配置传播）。
- **明确声明**：本切换是拓扑层，**不做数据 offset 对齐**；数据一致性依赖独立的 server 层
  `REPLICAOF` 配置（§6）。FORCE/TAKEOVER 在本简化模型下仅影响是否校验 master 在线。
- 测试：`TestClusterFailover*`——replica 提升后槽归属/角色/epoch 正确、旧 master 降级、
  配置持久化、重启后视图一致。

**验收**：三节点集群（1 主 1 从）执行 FAILOVER 后，`NODES`/`SLOTS` 视图正确切换；错误路径与参考一致。

## 5. 测试与差分要求

- 每阶段先写**判别测试**（必要时 pre-fix 红→post-fix 绿）。
- 起本机 Redis cluster（`--cluster-enabled yes`，参考 §3 命令）做输出差分：MYSHARDID 格式、
  SLOT-STATS SLOTSRANGE 输出、FAILOVER 错误路径逐字节对齐。
- 新增子命令补进 ACL catalog（若缺失）与 `TestCommandRegistryCount` 类计数测试**不受影响**
  （CLUSTER 子命令非顶层命令，但需确认 catalog 注册）。

## 6. 架构边界（必须在代码注释与报告中声明）

- **FAILOVER 是拓扑切换，非数据级故障转移**：BoltDB cluster replica 不自动复制数据
  （`handleReplicate` 不调用 `StartSlaveReplication`），故 FAILOVER 不做 Redis 的 replication
  offset 对齐/暂停写/PSYNC 协调。数据层主从需独立 `REPLICAOF`。不得以此冒充完整 failover。
- **MYSHARDID 的 replica 继承**依赖 gossip 传播 shardID；若分阶段实现，先支持 master/单机，
  replica 继承作为后续子项并标注。
- **SLOT-STATS 仅 key-count**：本机 Redis 8.2.1 亦仅输出 key-count；不虚构 cpu-usec 等指标。

## 7. 强制工程纪律（执行必须遵守）

- **所有 Go 测试在 118 编译容器**：`ssh -p 2222 -i ~/.ssh/id_rsa root@10.1.4.118`，
  工作区 `/root/agent-workspaces/BoltDB`，env `GOTOOLCHAIN=go1.27.5 GOTMPDIR=/root/tmp/BoltDB
  GOGC=100 GOMEMLIMIT=4GiB`；多包 `-p=1`；先 rsync 源码；测前后清理 `/root/tmp/BoltDB` 残留。
- **2.16 只部署不测试**。本机不跑 `go test`。
- **静态门禁逐项确认退出码**：gofmt / 生产+测试 golangci-lint / `go fix -diff`(须 0) / `go vet` /
  govulncheck，**不得被序列最后命令的 exit 0 掩盖**（用 `>log 2>&1; ec=$?` 取真实码）。
- **不主动 commit/push 之外的破坏操作**；完成后提交推送并汇报证据（哪些包绿、最后一行日志）。
- 全量门禁：`go test -race -timeout 3600s -p=1 ./internal/... ./cmd/integration/...` 绿后方可称完成。

## 8. 交付物清单（每阶段）

1. 生产代码 + 回归测试（118 绿）。
2. 更新 `docs/plans/TODO.md` 审计历史表（附证据）。
3. 报告 `docs/audits/cluster-depth-<cmd>-2026-12-24.md`（参考语义、差分结果、边界声明）。
4. 分阶段提交（MYSHARDID / SLOT-STATS / FAILOVER 各一 commit，或按需合并）。
