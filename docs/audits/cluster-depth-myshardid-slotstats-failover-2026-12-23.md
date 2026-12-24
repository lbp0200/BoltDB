# CLUSTER 集群深度：MYSHARDID / SLOT-STATS / FAILOVER（2026-12-23）

按方案 `docs/plans/cluster-depth-myshardid-slotstats-failover.md` 分三阶段实现，
补齐命令面差分中仅剩的 3 个 CLUSTER 子命令。

## 阶段 1：MYSHARDID

- `Node` 新增 `ShardID` 字段（40 hex，独立于 nodeID）+ `GetShardID/SetShardID`。
- `NewCluster` 首启用 `generateNodeID()` 生成 shardID；`persistedClusterState`/`persistedNode`
  增加 `shard_id` 字段持久化，`loadState` 恢复（**仅非空时覆盖**，避免旧版 config 无 shard_id
  时覆盖首启生成值）。
- `Cluster.GetMyShardID()`：replica 继承其 master 的 shardID，未知时回退自身。
- 差分：BoltDB `MYSHARDID` 返回 40 hex 且 ≠ `MYID`，与 Redis 8.2.1 行为一致（值随机不同属预期）。

## 阶段 2：SLOT-STATS

- `handleSlotStats`：解析 `SLOTSRANGE <start> <end>`（缺参/非整数/非法范围/未知形式均报错，
  与 Redis 一致）；遍历本节点负责且落在范围内的槽，一次 `IterateRawKeys` 统计各槽 `key-count`，
  返回 `[[slot, ["key-count", n]], ...]`（含 0 key 的负责槽）。
- 差分：`FLUSHSLOTS` 对齐初始无槽后，`ADDSLOTS 0 1 2` → `SLOTSRANGE 0 100` 双方均只返回
  0,1,2；写入槽内 key 后 `key-count` 正确（=1）；无参数双方报同一错误。
- **架构差异（声明）**：BoltDB cluster 首启 `myself` 负责全部 16384 槽，Redis cluster 首启无槽。
  故未 FLUSHSLOTS 时 SLOT-STATS 返回全部负责槽——这是首启槽分配策略差异，非 SLOT-STATS 语义偏差。

## 阶段 3：FAILOVER

- **3a 错误路径**：master 上执行返回 `ERR You should send CLUSTER FAILOVER to a replica`
  （含 FORCE/TAKEOVER，与 Redis 逐字节一致）；非法选项报 `ERR unknown option`。
- **3b 拓扑切换**：`Cluster.FailoverToMaster()` 接管 master 全部槽（复用 `setSlotOwnerLocked`）、
  本节点 `SetRoleAsMaster`、旧 master 经新增的 `DemoteToReplicaOf` 降级（**去 master、加 slave、
  不改 myself flag**，区别于 `SetRoleAsSlave` 会误加 myself）、`epoch+1`、`SaveConfig` 持久化。
- **架构边界（声明）**：FAILOVER 是**拓扑层**切换，**不做数据 offset 对齐**。BoltDB cluster 的
  replica 仅拓扑角色（`handleReplicate` 不驱动 server 层数据复制），数据层主从由独立
  server 层 `REPLICAOF` 承担。FORCE/TAKEOVER 在本简化模型下仅作参数接受，不强制 master 在线校验。
  不以此冒充 Redis 的完整数据级故障转移。

## 测试与验证

- 新增 6 个守卫（118 `-race` 全 PASS）：
  `TestClusterMyShardID`、`TestClusterShardIDPersistence`（重启 shardID 不变）、
  `TestClusterShardIDReplicaInherit`、`TestClusterSlotStats`（key-count/范围/参数）、
  `TestClusterFailoverMasterRejected`、`TestClusterFailoverReplicaPromote`
  （接管槽/角色互换/epoch/二次执行报错）。
- 本机差分：MYSHARDID 格式、SLOT-STATS SLOTSRANGE 输出、FAILOVER master 报错均与 Redis 8.2.1 一致。
- 全量门禁与静态门禁：见提交记录（118 全量 `-race -p=1`、gofmt/lint/go fix/vet/govulncheck）。

## 交付物

- `internal/cluster/node.go`（ShardID、DemoteToReplicaOf）
- `internal/cluster/cluster.go`（shardID 生成、GetMyShardID、FailoverToMaster）
- `internal/cluster/persistence.go`（shard_id 持久化）
- `internal/cluster/commands.go`（MYSHARDID/SLOT-STATS/FAILOVER case + handler + HELP）
- 测试：`shardid_test.go`、`slotstats_test.go`、`failover_test.go`
