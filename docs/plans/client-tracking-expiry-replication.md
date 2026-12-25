# C1b：CLIENT TRACKING 正确性收口（过期 / 复制 / NO-EVICT）

> 日期：2026-12-25　基线：`ec79b5c`（C1 核心链路 + 资源上限行为对齐 Redis 已实现）
> 关联：`docs/plans/client-tracking-invalidation.md`（C1 主方案）、
> `docs/plans/TODO.md` 的「下一步实施路线 / C1b」
> 参考语义：Redis 8.2.1 本机实测（探针见 `scripts/probes/`）+ Redis 源码
> `trackingLimitUsedSlots` / `trackingInvalidateKey` 语义。

## 1. 为什么需要 C1b

C1 已实现默认/OPTIN/OPTOUT/BCAST 读追踪、写路径失效广播、NOLOOP、REDIRECT、
EXEC/Lua 合并失效、FLUSHDB null 失效、上限淘汰+通知、背压断连，且与 Redis 8.2.1
差分 0/9 场景差异。但仍有两条路径会**绕过 server `processRequest` 钩子**，导致
客户端本地缓存可能永久陈旧：

1. **副本复制 apply**：`internal/replication/reconnect.go` 的数据命令路径与
   `handleFeedEntry`（REPLLOG feed）直接 `executeReplicatedCommand` → `store.WriteCommand`，
   不经过 `processRequest` 的 tracking 钩子；`LoadRDB`（FULLRESYNC）整体替换数据集
   也没有推送全库失效。
2. **TTL 自然过期**：Badger TTL 主要依赖判活（读路径检查过期）+ 压缩回收，没有统一的
   主动过期通知；客户端启用本地缓存后命中缓存根本不会再读服务器，因此即使到期也收不到
   失效。

此外，C1 的背压断连（队列满 128 → 关闭连接，对齐 Redis 输出缓冲超限）尚未与
`CLIENT NOEVICT ON`（输出缓冲超限豁免）做交互差分，需要先实测 Redis 行为再定实现。

## 2. 工作包 A：复制 apply 失效（已实现）

### 2.1 设计

复制层不认识 server 层，因此用**回调接口**解耦（`internal/replication/replication.go`）：

```go
// ApplyObserver 在副本成功应用主节点命令或替换数据集后收到通知。
// args 为完整命令参数（args[0] 为命令名）；仅在成功 apply 后回调。
type ApplyObserver interface {
    OnReplicatedCommand(args [][]byte)
    OnDatasetReplaced()
}

func (rm *ReplicationManager) SetApplyObserver(obs ApplyObserver) // nil 清除，并发安全
```

通知点（**只有成功 apply 才通知**；失败、跳过（transient `key not found`）、
NOOP 墓碑、PING/REPLCONF/SELECT 都不通知）：

| 路径 | 位置 | 调用 |
|---|---|---|
| 普通复制命令 | `reconnect.go` `readCommandLoop` `executeReplicatedCommand` 成功后 | `rm.notifyReplicatedCommand(req.Args)` |
| REPLLOG feed | `reconnect.go` `handleFeedEntry` 成功后 | `rm.notifyReplicatedCommand(feedCmdBytes)` |
| FULLRESYNC RDB | `rdb_loader.go` `LoadRDB` 完成 `loadRDBEntries` 后 | `rm.notifyDatasetReplaced()` |

server 层（`internal/server/tracking_handler.go`）：

```go
type trackingApplyObserver struct{ h *Handler }

func (o trackingApplyObserver) OnReplicatedCommand(args [][]byte) {
    // cmd = ToUpper(args[0])
    // FLUSHDB / FLUSHALL → invalidate(null)（全库失效）
    // 其余 → writeKeysForTracking(cmd, args[1:]) → invalidate(keys, nil, false)
}
func (o trackingApplyObserver) OnDatasetReplaced() {
    // invalidate(nil, nil, true)（invalidate + null）
}
```

- **key 提取复用 ACL 唯一命令目录** `writeKeysForTracking`（与主节点写路径同源），
  不另造规则。
- **origin = nil**：主节点写入源不是副本上的任何客户端连接；NOLOOP 客户端在副本上
  也应收到主节点写入的失效（对齐 Redis：副本 apply 的「写者」是主连接，不是 NOLOOP 客户端本人）。
- 副本不因此再次传播写命令（`executeReplicatedCommand` 直写 store，不经过 `propagateCommandResult`）。
- **安装时机**：`Handler.handleConnection` 开头调用 `installReplicationApplyObserver()`
  （`sync.Once` 保护；`Replication == nil` 时不消耗 Once）。`main.go` 与集成测试的
  `&server.Handler{...}` 字面量构造都能自动覆盖；运行时 `REPLICAOF`/`FAILOVER TO`
  复用同一 `ReplicationManager`，回调已注册。

### 2.2 验证

- **pre-fix 红**：`cmd/integration/tracking_replication_test.go`
  `TestClientTrackingReplicaLiveInvalidation` 在 `ec79b5c` + 仅测试提交上失败
  （`expected invalidate push for "c1b:repl:key", got read error: i/o timeout`）。
- **post-fix 绿**：
  - 集成：副本 RESP3 tracking 客户端收到主节点 SET/DEL 的 `invalidate` push；
    未追踪 key 的写不推送；随后写已追踪 key 仍推送（通道正常）。
  - 单元（`internal/replication/apply_observer_test.go`）：
    `TestApplyObserverFeedCommand`（NOOP 不回调 / 成功 SET 回调一次且参数完整 /
    失败命令不回调）、`TestApplyObserverDatasetReplaced`（`LoadRDB` → 只回调
    `OnDatasetReplaced`）。
  - 全包：`internal/replication` `-race` PASS、`internal/server` `-race` PASS；
    复制回归三件套 + 复制集成用例（见提交记录）。
- **附带清理**：删除 `tracking.go` 中遗留的调试 `println`（ec79b5c 引入）。

### 2.3 已知边界

- 副本 apply 失效的 `dirtyByOther` 不标记（origin=nil），NOLOOP 语义只有主节点写
  路径的「自己写不推」这一层；副本上 NOLOOP 客户端收到主节点失效已对齐。
- **FULLRESYNC 全库失效** 的实现已在 `LoadRDB` 通知，本轮集成测试未覆盖真实断线
  重连触发 FULLRESYNC 后收 `invalidate null` 的场景（后续补，或由阶段 B 的集成测试一并覆盖）。

## 3. 工作包 B：TTL 自然过期失效（已实现）

目标：客户端追踪一个带 TTL 的 key 后**不再访问服务器**，到期时仍收到一次
`invalidate <key>`（对齐 Redis 过期删除触发 `invalidate` 的语义）。

实现（`internal/server/tracking_expiry.go`）：

- **按 key 定时器**（`time.AfterFunc` + seq 代际），无常驻 goroutine、不扫描全库。
- **只在有 tracking 客户端时**由读写钩子登记：
  - 读路径 `trackingReadKeys` 追踪 key 后 `refreshTrackingExpiry(keys)`；
  - 写路径 `trackingInvalidateWrite` 推失效后 `refreshTrackingExpiry(keys)`
    （SET 带 TTL / EXPIRE 改期 → 按新 TTL 重排；SET 无 TTL / PERSIST / DEL → 取消）；
  - 副本 apply observer 同样刷新（副本被追踪 key 过期也推失效）。
- **只对有追踪兴趣的 key 调度**（`keyHasTrackingInterest`：byKey 有追踪者，或匹配某个
  BCAST 客户端前缀）；无追踪兴趣的 key 取消旧定时器。
- **到期回调 `fire`**：代际校验 → 重新 `Exists(key)` 判活：
  - key 已不存在 → `invalidate([key], nil, false)`（origin=nil → NOLOOP 客户端也收到，
    过期不是它自己的写）；
  - 仍存活（秒级粒度/时钟边界）→ 按剩余 TTL 重排；无 TTL 不再跟踪。
- **清理**：`FLUSHDB`/`FLUSHALL`/`OnDatasetReplaced` → `clearTrackingExpiry()`；
  最后一个 tracking 客户端注销 → clear；`Handler.Shutdown` → `stopTrackingExpiry()`
  （取消全部定时器并拒绝后续登记）。
- 无 tracking 客户端时读写钩子不调用（`hasClients` 快速路径），零开销。

边界：
- BCAST 客户端的过期调度来自「其活跃期间发生/读取过的 key」；开启 BCAST 之前就存在且
  从未被访问的 TTL key 不扫描（不做主动过期全库扫描，Badger 过期仍由判活/压缩承担）。
- 未接线的剩余项：NO-EVICT 背压交互（工作包 C）。

验证（pre-fix 红 → post-fix 绿，`internal/server/tracking_expiry_test.go`）：
- pre-fix 红：`TestTrackingTTLExpiryInvalidates`、`TestTrackingTTLExpiryReschedule`、
  `TestTrackingTTLExpiryBCAST` 均在到期后等不到 push。
- post-fix 绿（7 测试 `-race`）：到期推一次且 NOLOOP 收到；覆写无 TTL / PERSIST 取消旧定时器；
  DEL 立即推送后到期不重复；改长 TTL 旧到期点不推、新 TTL 到期推一次；FLUSHDB 清空调度。
- 全包：`internal/server` `-race` PASS（28s）；复制 tracking 集成 +
  复制回归/PASS 不受影响；静态门禁 GOFMT/PROD_LINT/TEST_LINT/GOFIX/VET 全 0。

## 4. 工作包 C：NO-EVICT 背压交互（已实测并收口，无需 outbox）

**Redis 8.2.1 实测（先测后改）**：

- 源码：`checkClientOutputBufferLimits` / `closeClientOnOutputBufferLimitReached`
  **不检查** `CLIENT_NO_EVICT`；该标志只用于 `maxmemory-clients` 的客户端驱逐
  （`evictClients`）。
- 实测：Redis 6399，`client-output-buffer-limit normal 200000 0 0`；BCAST+TRACKING 读方
  `CLIENT NO-EVICT ON` 后不读，2 万个唯一 key 写（≈7MB）灌失效；结果 noevict 关/开
  **两次都 EOF**，Redis 日志 `flags=tBe ... scheduled to be closed as ASAP for overcoming
  of output buffer limits`，`client_output_buffer_limit_disconnections` 递增；
  `CLIENT INFO` 实测 NO-EVICT 标志字母为 `e`（无 tracking=`e`，有 tracking=`te`）。
- 结论：tracking 背压断连（队列 128 满 → 关连接）**本来就对齐 Redis**（NO-EVICT 不豁免），
  不需要可增长 outbox。

**由此发现并修复 BoltDB 既有偏离**：

1. `exceedsOutputBufferLimit(tracked, outputBytes, noEvict)` 此前在 `noEvict=true` 时
   放行（普通写响应 + Pub/Sub + MONITOR 循环），与 Redis 不符 → 去掉 `noEvict` 参数/豁免，
   所有客户端一律受 `client-output-buffer-limit` 约束。
2. `CLIENT LIST` flags 此前把 NO-EVICT 显示为 `O` → 改为 Redis 的 `e`（`e` / `te` / `Pe`）。
3. `CLIENT NO-EVICT ON/OFF` 仅记录标志（`CLIENT LIST flags=e`），不再声称影响输出缓冲断连；
   待 `maxmemory-clients`（客户端驱逐）立项后才产生运行期效果。

**边界**：`CLIENT NO-EVICT` 只与 `maxmemory-clients` 客户端驱逐相关，**不是** maxmemory
写入 OOM 豁免（C2.1 的 OOM 拒绝逻辑不得复用此标志）。

验证（pre-fix 红 → post-fix 绿，`internal/server/noevict_semantics_test.go` +
`handler_coverage4_test.go`）：
- pre-fix 红：`TestExceedsOutputBufferLimitNoEvictNotExempt`（noEvict=true 未断连）、
  `TestClientListRESP_NoEvict_Coverage`（flags=O 非 e）。
- post-fix 绿：超限对 noEvict 客户端仍断连；flags=e / Pe；新增
  `TestTrackingBackpressureClosesEvenWithNoEvict`（NO-EVICT ON 的 tracking 客户端队列满仍断连）；
  `internal/server` 全包 `-race` PASS；静态门禁全 0。

## 5. 测试与门禁（每个工作包）

- Go 测试固定在 118 编译容器：`GOTOOLCHAIN=go1.27.5 GOTMPDIR=/root/tmp/BoltDB GOGC=100 GOMEMLIMIT=4GiB`。
- 至少覆盖 `internal/server`、`internal/replication`（包 A）与相应集成回归。
- 静态门禁逐项真实退出码：GOFMT / PROD_LINT / TEST_LINT / GOFIX / VET。
- 不自动发版；发版由用户决定。
