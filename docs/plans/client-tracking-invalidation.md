# CLIENT TRACKING 缓存失效通知（C1）实施方案

> 状态：**方案已评审，待实施**（2026-12-25 编写，等待 v8.64.0 发版后启动）。
> 参考语义：Redis 8.2.1 本机实测（探针 `scripts/probes/client_tracking_probe.py`、`scripts/probes/client_tracking_modes_probe.py`（实测输出见 §1））。
> 现状：`CLIENT TRACKING ON/OFF` 仅保存标志位（`connState.tracking*`），`TRACKINGINFO`/`GETREDIR` 可见，
> **但 key 被修改时不推送任何失效消息**，`INFO clients` 的 `tracking_clients` 硬编码 0。
> 风险：go-redis / Lettuce / Redisson 等客户端的本地缓存一旦启用 tracking 就会**读到陈旧数据且永不失效**。

## 1. Redis 8.2.1 实测语义（方案锚点）

### 1.1 推送形态

| 场景 | 实测 |
|------|------|
| RESP3 + `TRACKING ON`（无 REDIRECT） | 本连接收到 `>2\r\n$10\r\ninvalidate\r\n*1\r\n$2\r\nk1\r\n` |
| RESP2 + `TRACKING ON`（无 REDIRECT） | **不推送**（RESP2 无 push 帧） |
| RESP2 发起方 + `REDIRECT <RESP3 目标 id>` | **目标**收到 `>2 invalidate`，发起方不收到 |
| RESP2 目标 | **不推送**（REDIRECT 目标必须 RESP3，否则静默丢弃） |
| 多 key 写（`DEL k1 k2`） | 一条 push 携带全部 key：`invalidate [k1,k2]` |
| `EXEC`（两条 SET） | **合并为一条** push：`invalidate [user:11,user:12]` |
| `RENAME a b` | 一条 push 携带源+目标：`invalidate [a,b]` |
| `FLUSHDB` | `invalidate` + **null**（表示全库失效，客户端清空全部缓存） |
| 惰性过期（过期后首次 GET 判活删除） | 推送 `invalidate [key]` |
| `EXPIRE key 1` | 推送 `invalidate [key]` |
| `DEL` 不存在的 key | **不推送** |
| `COPY a b` | 只推目标 `[b]` |
| `GETDEL` / `GETEX EX` | 推送 |
| `SET` 相同值覆盖 | **仍推送**（第一次 SET 后立即再 SET 同值会推；§3.2 有去重说明） |

### 1.2 模式

| 模式 | 行为 |
|------|------|
| 默认（非 BCAST） | **按 key 追踪**：本连接执行**读命令**（GET/MGET/HGETALL/EXISTS…，含不存在的 key）时把 key 记入追踪表；该 key 之后被任何客户端写 → 推送 |
| `OPTIN` | 只有前一条命令是 `CLIENT CACHING YES` 时，紧随其后的读命令才追踪 |
| `OPTOUT` | 默认追踪所有读；前一条 `CLIENT CACHING NO` 的读不追踪 |
| `BCAST [PREFIX p ...]` | 不按 key 追踪；匹配前缀的 key **被写时**广播给所有 BCAST 客户端（无需先读）。无 PREFIX = 空前缀（全 key） |
| `NOLOOP` | 本连接自己的写不通知自己；**但若该 key 先被其他客户端改过，本连接再写仍会收到**（因为本地缓存可能还是旧值——Redis 只有「收到过失效」才清除待通知标记） |

### 1.3 可观测性

| 指标 | 实测 |
|------|------|
| `INFO clients` `tracking_clients` | tracking ON 的连接数（含 RESP2 无 REDIRECT 的——它们计入但不收推送） |
| `INFO memory` `tracking_total_keys` | 追踪表中 key 数（默认/OPTIN/OPTOUT 模式的 key→clients 表） |
| `tracking_total_items` | key→client 映射条数（同 key 多客户端各计 1） |
| `tracking_total_prefixes` | BCAST 前缀表条目数 |
| `TRACKING OFF` 后 | `tracking_clients` 立即减 1；`tracking_total_keys/items` 实测**未立即清零**（Redis 惰性回收，无强一致要求） |
| `tracking-table-max-keys` | 默认 1,000,000（超出后 Redis 开始随机淘汰追踪表条目） |

## 2. BoltDB 现状与差距

已存在（`internal/server/client_commands.go`、`handler_core.go`）：
- `CLIENT TRACKING ON|OFF [REDIRECT id] [OPTIN|OPTOUT|BCAST|NOLOOP] [PREFIX p ...]` 全参数解析 +
  REDIRECT 目标存在性校验 + `TRACKINGINFO`/`GETREDIR`/`CLIENT CACHING`/`resetClientTracking`。
- `connState` 已有全部模式字段（`tracking`/`trackingRedirect` 为 atomic，其余普通字段）。
- `proto.Push` 类型已存在；pubsub 已有「单 writer + select 消息通道」的推送范式
  （`pubsub_lifecycle.go`）可借鉴。
- `commandCatalog.keyRequirements`（`acl_catalog.go`）已能提取命令的 key 及读写角色，
  `GetKeyArgs`/keyflags 复用同一目录——**key 提取不需要新造轮子**。

差距：
1. 无 key→clients 追踪表、无前缀表、无失效推送路径。
2. `INFO clients tracking_clients` 硬编码 0；`INFO memory` 无 tracking_* 指标。
3. 主命令循环是「同步处理一条命令→写响应」，没有异步推送入口（pubsub 走独立循环）。

## 3. 设计

### 3.1 总体结构

新增 `internal/server/tracking.go`：

```go
// trackingRegistry 管理所有连接的 key 追踪与失效广播。单实例挂 Handler。
type trackingRegistry struct {
    mu       sync.RWMutex
    byKey    map[string]map[*trackedClient]struct{} // 默认/OPTIN/OPTOUT：key → 追踪它的客户端
    byClient map[*trackedClient]map[string]struct{} // 反向索引：断开/OFF 时 O(keys) 清理
    bcast    map[*trackedClient][]string            // BCAST：客户端 → 前缀表（空前缀=全 key）
    prefixes map[string]map[*trackedClient]struct{} // 前缀 → 客户端（INFO 计数 + 快速匹配）
}

type trackedClient struct {
    id       int64
    state    *connState     // 模式/RESP 版本/NOLOOP 标记
    out      chan *proto.Push // 失效推送队列（容量 128，见 §3.4 背压）
    redirect *trackedClient  // REDIRECT 目标（nil = 推给本连接）
    done     chan struct{}   // 连接关闭信号
}
```

注册/注销时机：
- `CLIENT TRACKING ON`：加入 `bcast`（BCAST）或仅登记 client（默认模式按需建 byKey 条目）。
- `CLIENT TRACKING OFF` / 连接关闭 / `RESET`：从所有表摘除（用 byClient 反索引，避免全表扫描）。
- 默认模式读命令：命中条件时 `trackRead(client, keys...)`。

### 3.2 读路径追踪（默认/OPTIN/OPTOUT）

在 `processRequest` 完成、命令**非写且成功**后调用：

```go
if tr := h.tracking; tr != nil && state.tracking.Load() && !isWriteCommand(cmd) {
    if shouldTrackRead(state, cmd) { // 默认 true；OPTIN 需 state.trackingCaching>0；OPTOUT 排除 caching-no
        keys := readKeysOf(cmd, args) // 复用 keyRequirements 的 NeedRead 部分
        tr.track(clientOf(state), keys)
    }
}
```

要点：
- **不存在的 key 也追踪**（实测：GET 不存在 key → 之后 SET 该 key 会收到失效）。
- `CLIENT CACHING YES/NO` 是「对下一条命令生效」的一次性标志：现有 `trackingCaching` 字段在每次
  命令处理完后清零（现状是设置后不清零——需改为一次性语义，Redis 实测如此）。
- 读 key 提取复用 `commandCatalog.keyRequirements` 中 `NeedRead` 的 key（MGET 多 key、
  SORT BY/GET 派生 key 不追踪——与 ACL 一致声明）。
- 追踪表条目上限：`tracking-table-max-keys`（新增 config，默认 1,000,000，接受 CONFIG SET/GET/REWRITE）。
  达到上限时**淘汰一个已有条目并给其追踪者推 `invalidate`** 再为新 key 腾位（对齐 Redis
  `trackingLimitUsedSlots` → `trackingInvalidateKey(NULL,key,0)`），计数 `tracking_table_evictions`。

### 3.3 写路径失效广播

新增 `h.tracking.invalidate(keys [][]byte, origin *connState, flushAll bool)`，调用点：

| 调用点 | keys | 说明 |
|--------|------|------|
| `processRequest` 写命令成功后（与 `propagateCommandResult` 同处） | `keyRequirements` 的 NeedWrite key | 含多 key（DEL/MSET/RENAME 源+目标） |
| EXEC 结束（`handleExec`） | 事务内所有写 key **合并为一条** | 对齐实测 |
| Lua 脚本结束（EVAL/FCALL） | 脚本内 redis.call 写 key 合并一条 | 与 EXEC 同理 |
| `FLUSHDB`/`FLUSHALL` | `flushAll=true` → push `invalidate` + null | |
| 过期删除（判活/主动过期循环） | 被删 key | origin=nil（无写者连接） |
| 复制 apply 路径（slave 重放写命令） | 同上 | **slave 上 tracking 的客户端也必须收到**（Redis 如此） |

匹配逻辑：
1. BCAST：对每个 key 匹配 `prefixes`（空前缀恒中）→ 推给对应客户端；`flushAll` 推给全部 BCAST。
2. 默认/OPTIN/OPTOUT：查 `byKey[key]`。
3. **NOLOOP 过滤**：若 `client.state == origin` **且**该 client 自上次收到关于此 key 的失效后没有
   「他人写入」标记，则跳过；实现简化为——每条失效消息对每个 client 记录 `pendingFromOther`：
    origin==self 且无 pendingFromOther → 跳过；否则推送并清标记。（对齐 §1.2 NOLOOP 实测）
4. **REDIRECT**：`redirect != nil` 时推给 redirect 的 `out`；目标非 RESP3 则丢弃（不推、不报错）。
5. 本连接 RESP3 且 redirect==nil → 推本连接；RESP2 无 redirect → 丢弃（但 client 仍计入 tracking_clients）。

**去重**：同一命令/事务的 keys 先 `map[string]struct{}` 去重再匹配，避免重复 key 产生重复 push。
不同命令连续写同 key 产生多条 push 是允许的（Redis 也如此）；客户端本就幂等处理失效。

### 3.4 推送通道与背压

- 每个 `trackedClient` 一个 `out chan *proto.Push`（容量 128）+ `done`。
- **队列满**：`select { case out <- push: default: }` 命中时**断开该客户端连接**（对齐 Redis 输出缓冲
  超限 "scheduled to be closed ASAP"：不静默丢失效，客户端重连后缓存重建），计数
  `tracking_backpressure_closed`。
- 消费端：复用现有连接写循环，增加一个 case：
  主命令循环目前是「读一条→处理→写响应」的同步结构，需要为 tracking 连接增加
  「等待推送」的唤醒——方案：**与 pubsub 相同范式**，当 `state.tracking.Load()` 且本连接是
  失效接收方（RESP3 或有 redirect 目标是自己）时，读循环改为 `select { req / pushMsg / ctx.Done }`，
  收到 push 直接 `proto.WriteRESP(writer, push)` + Flush（命令响应与 push 交错合法，Redis 实测如此）。
  无 tracking 的连接保持现有快路径，**零开销**。
- `RESET`：清 tracking 注册并 drain 本连接 out 队列。

### 3.5 配置与 INFO

新增配置项（`config_commands.go` + `config_rewrite.go` + TOML `[server]`）：
- `tracking-table-max-keys`（int，默认 1000000）。

INFO：
- `INFO clients`：`tracking_clients` 真实计数（registry 中 client 数）。
- `INFO memory`：`tracking_total_keys`（len(byKey)）、`tracking_total_items`（Σ len(clients)）、
  `tracking_total_prefixes`（len(prefixes)）。
- `INFO stats`：`tracking_total_keys/items/prefixes`（Redis 同段）+ `tracking_backpressure_closed`
  （背压断连）、`tracking_table_evictions`（超限淘汰）。

### 3.6 不做 / 边界声明

| 项 | 决策 |
|----|------|
| `tracking-table-max-keys` 超限策略 | 随机的淘汰一只旧条目 + 通知其追踪者（对齐 Redis） |
| 背压 | 队列满断连（对齐 Redis 输出缓冲超限） |
| `tracking_total_keys/items` 在 OFF 后的回收时机 | 注销即清（比 Redis 更及时，兼容） |
| BCAST 前缀数 / 单前缀长度 | 上限 128 前缀、512B/前缀（防滥用，与 ACL 限值风格一致） |
| 集群（MOVED/ASK）下 tracking | 沿用本节点 key 语义；重定向客户端的缓存一致性由客户端处理 |
| `CLIENT TRACKING` 在 MULTI 内 | 与 Redis 一致：可入队，EXEC 时生效（现状已支持，不变） |

## 4. 分阶段实施

**阶段 1（核心链路）**：trackingRegistry + byKey/bcast 注册注销 + 默认模式读追踪 + 写路径失效 +
RESP3 push 输出 + REDIRECT + NOLOOP + INFO 计数。
**阶段 2（模式补全）**：OPTIN/OPTOUT + CACHING 一次性语义 + PREFIX 匹配 + FLUSHDB null 失效 +
EXEC/Lua 合并失效。
**阶段 3（边界与硬化）**：过期删除失效 + slave apply 失效 + 上限/背压 + 并发压力（soak 场景可复用）
+ 三客户端差分套件补 tracking 用例。

## 5. 测试与验收

1. **差分探针**（复用 `scripts/probes/client_tracking_*.py`，改双端对比 Redis 8.2.1 vs BoltDB）：
   覆盖 §1.1 全部推送形态 × §1.2 全部模式 × RESP2/RESP3 × REDIRECT 组合，断言帧级一致。
2. **server 单测**（`tracking_test.go`）：
   - 读追踪（含不存在 key、MGET 多 key、OPTIN/OPTOUT/CACHING 一次性）；
   - 写失效（SET/DEL 多 key/RENAME/COPY/GETDEL/EXPIRE/FLUSHDB null）；
   - NOLOOP（自写不推；他人写后自写仍推）；
   - REDIRECT（目标 RESP3 收、RESP2 丢、发起方不收）；
   - 断开/OFF/RESET 清理（无泄漏，registry 计数归零）；
   - EXEC/Lua 合并单条；
   - 背压丢弃计数、上限拒绝计数；
   - INFO 指标正确。
3. **回归守卫**：`TestCLIENTTracking_*` 进 RESP Shape Contract Suite（push 帧形态）。
4. **集成**：go-redis 本地缓存示例（`NewClient` + tracking）端到端验证「写后读不到旧值」。
5. **性能**：无 tracking 连接的基准（`BenchmarkACLGate_*` 同法）证明零回归；
   有 tracking 时广播开销可量化。
6. 118 `-race` 全量 + 三客户端兼容套件。

## 6. 风险

| 风险 | 缓解 |
|------|------|
| 主循环改 select 引入回归 | 仅 tracking 连接走新路径；无 tracking 零改动；全量集成测试背书 |
| key 提取遗漏导致漏失效 | 复用 ACL keyRequirements 唯一目录（已差分审计过），加随机命令差分 |
| 内存增长（byKey 表） | 上限 + 反索引 O(keys) 注销 + INFO 暴露指标 |
| 与 pubsub 推送通道竞争 writer | 同一 writer 同一 goroutine 写（select 循环内），无并发写 |
