# maxmemory 淘汰策略（LRU/random/TTL，已实现）

> 日期：2026-12-25　状态：**已实现并验证**（C2 阶段 2 P2 完成，见 §8「实现与验证记录」；
> C2 阶段 2 第二优先，排在
> `docs/plans/maxmemory-clients.md` 之后；见 `docs/plans/backlog-by-demand.md` C2）
> 关联：C2.1 `docs/plans/maxmemory-noeviction.md`（已完成：`maxmemory` 生效 + `noeviction`
> OOM 判定 + `oomExemptWriteCommands` + MULTI/EXEC/Lua/副本边界）
> 参考语义：Redis 8.2.1（本机 6399 实测 + 源码）

## 1. 目标

在 C2.1 基础上让 `maxmemory-policy` 真正支持淘汰，超限时**先淘汰再执行写命令**，写命令在
可腾出足够内存时成功（而不是 OOM）：

| 策略 | 行为 |
|---|---|
| `noeviction`（已有） | 不淘汰，超限拒绝 `denyoom` 写（C2.1 已实现） |
| `allkeys-lru` | 全部 key 中按近似 LRU 淘汰最久未访问的 |
| `volatile-lru` | 仅带 TTL 的 key 中按近似 LRU 淘汰 |
| `allkeys-random` | 全部 key 随机淘汰 |
| `volatile-random` | 仅带 TTL 的 key 随机淘汰 |
| `volatile-ttl` | 仅带 TTL 的 key 中优先淘汰剩余 TTL 最短的 |

**明确不做**：`allkeys-lfu` / `volatile-lfu`（需要 per-key LFU 计数与衰减，后置；`CONFIG SET`
继续明确报错不支持，不静默伪装）；精确 LRU 链表（用近似采样，对齐 Redis 自身也近似）。

## 2. Redis 8.2.1 基线：开工前置实测

不得凭策略名推断，开工第一件事在本地 Redis 8.2.1（6399）跑探针并记录到本方案：

1. **写成功语义**：超限 + `allkeys-lru` 时 `SET` 是否先淘汰后成功（返回 `+OK`），一次淘汰
   多少 key（是否降到上限以下即停）；`evicted_keys` 递增；`maxmemory` 设到低于底噪时是否
   仍 OOM（淘汰无可淘汰）。
2. **volatile-* 无可用 key**：`volatile-lru` 但库中无带 TTL key → 写命令是否 OOM（预期是）。
3. **淘汰触发点**：是每条 `denyoom` 写前执行，还是仅超限时；读命令是否触发淘汰（预期不触发）。
4. **复制**：主节点淘汰的 key 是否传播到副本（`DEL`？还是 RDB 级联？）；用本地 master/slave
   删前设低 `maxmemory` + `allkeys-lru`，观察副本是否同步消失（**本方案最关键的外部行为**）。
5. **淘汰粒度/上限**：单次 `performEvictions` 的循环上限（Redis 有 `EVICT_RUN` 常量与
   `maxmemory-samples` 默认 5 的采样）；样本数是否影响命中质量。
6. **与 TTL/过期**：`volatile-ttl` 是否只看剩余 TTL 最小的存活 key；`expired_keys` 是否
   不计入 `evicted_keys`（预期不计）。
7. **CLIENT TRACKING 交互**：被淘汰 key 是否像 `DEL` 一样向追踪客户端推 invalidate（预期是，
   BoltDB 需显式发）。
8. **策略值校验文案**：非法策略名 / `allkeys-lfu` 在支持范围内时的 `CONFIG SET` 错误文案。
9. `maxmemory-samples` 配置项是否被接受（Redis 有）；BoltDB 是否暴露/默认值。

## 3. 设计（BoltDB）

### 3.1 配置

- `CONFIG SET maxmemory-policy`：放开 5 个新策略（`allkeys-lru`、`volatile-lru`、
  `allkeys-random`、`volatile-random`、`volatile-ttl`）；`noeviction` 保持；其余（含
  `*-lfu`、未知值）继续显式报错（对齐 C2.1 的「不静默伪装」）。启动配置非支持策略：
  告警并回退 `noeviction`（保持 C2.1 行为，报错文案/回退策略按第 2 节实测微调）。
- 可选 `maxmemory-samples`（默认 5，范围 1–64，`CONFIG GET/SET/REWRITE`）；
  是否纳入本期按实测决定，先按固定默认 5 实现也可（文档声明）。
- `CONFIG REWRITE` / 启动 TOML：已有 `maxmemory-policy` 字段，无需新增字段；若有
  `maxmemory-samples` 需同步 `ServerConfig` 与 `gatherEffectiveConfigWrites`。

### 3.2 候选采样（store 层轮转游标有界采样）

现状：`RANDOMKEY` 是 `store.RandomKey()` 用**全量遍历蓄水池采样 O(N)**（`internal/store/scan.go:317`），
在内存压力下逐次淘汰调用 O(N) 不可接受。新增低成本采样 API：

```go
// SampleKeys 返回至多 n 个存活 key；跨调用轮转游标扫 TYPE_ 键空间，预算 O(1024..8192) 个原始键。
func (s *BotreonStore) SampleKeys(n int, volatileOnly bool) ([]string, error)
```

- 采样源用 `TYPE_` 前缀（覆盖全部 key 类型）。**实现改为持久化轮转游标**（从上次位置向
  后扫，到尾部回绕到前缀，完成一圈后清空）：单次预算 `min(max(n*8,1024),8192)` 原始键，
  跳过过期/不存活 key；volatileOnly 逐候选读值键 `ExpiresAt` 过滤。
  早期实现的「随机 8 字节前缀 Seek」在真实 key 分布（如 `feature:data:...`）下起点几乎总在
  key 区间之外，退化为总扫字典序最前一段；该段被过期 TTL 残留 TYPE_ 死键占满后永久返回
  0 候选，超限写持续 OOM（2026-12-26 1h feature soak 暴露，详见审计报告 §2.6）。
- **volatile 过滤**：候选逐个判 TTL。现有存储没有 TTL 索引（`INFO keyspace` 的 `expires=0`
  是硬编码），每次候选读 TYPE_ 值键取 `ExpiresAt`（O(1) 两次 Get）；采样到非 volatile 候选
  就跳过继续采，直到凑够 n 个 volatile 候选或预算/一圈结束。若后续发现命中有率太差，
  再加内存 TTL 集合索引（本期先不做，列为观察项）。
- **TTL 值**：`volatile-ttl` 候选用 `TTL(key)` 剩余秒取最小者（同秒时随机/先到先得均可）。

### 3.3 近似 LRU（有界热键环，不建全量 map）

Redis 的 LRU 是在对象里存 24-bit 时钟（零额外内存）；BoltDB 没有 per-entry 元数据，
**不建全量 `map[key]clock`**（1 亿 key 时 map 自身上百 MB，反噬内存）：

- 维护有界「热键环」：分片哈希表/环形缓冲，容量固定（如 10 万条，≈几 MB 固定开销），
  记录最近被读写访问的 `key → 24-bit 时钟`；读写钩子更新（`trackingReadKeys`/
  `trackingInvalidateWrite` 已有 key 提取位置可复用，或 store 层 `Touch` 钩子）。
  - 命中策略：未在热键环中的 key 视为最冷（clock=0，优先被淘汰）；环内取 clock 最小者。
  - 环满时按「最旧 clock 替换」（近似 CLOCK）；被挤出环的 key 退回「冷」——这是
    **有意的近似**（声明偏差，类似 Redis 采样淘汰本身也是近似）。
  - 写/删/过期时 synced；并发用分片锁（避免全局锁争用写路径）。
- 淘汰候选选择：采样 n 个（`maxmemory-samples`，默认 5）→ 按策略筛选（volatile）→
  LRU 取热键环 clock 最小 / random 取随机 / ttl 取剩余 TTL 最小。

### 3.4 淘汰执行与锁顺序（核心风险点）

C2.1 的 OOM 判定在 `prepareCommandExecution`（`executeCommand` 内），而 `processRequest`
在写命令外层持有 `SnapshotMuRLock` 跨 `executeCommand`（FULLRESYNC 快照一致性屏障）。
**淘汰写（DEL）不能在持有 `SnapshotMuRLock` 时执行**（需要写/一致性，且避免死锁）。

设计：

1. **触发点（同步，写命令入口）**：`processRequest` 的写命令分支在取 `SnapshotMuRLock`
   **之前**：若 `maxmemory > 0` 且当前策略非 `noeviction` 且 `memoryOverLimit()`（阈值可
   预留余量避免抖动）→ 调 `h.evictIfNeeded()`。
   - `evictIfNeeded` 由 `evictMu` 串行化（singleflight：同一时刻一个淘汰者，其他写命令等待或
     快速跳过；等淘汰完成后再继续写），内部循环：采样 → 选中 victim → 删 key（store.Del +
     传播 + tracking 失效 + 清理热键环/过期调度）→ 重新估算 `memoryOverLimit()` → 直到不再
     超限 / 无可淘汰 / 本轮采样耗尽。
   - 删除后若 `Alloc` 未立即下降（Go GC 未回收，C2.1 声明的口径限制）：循环有**上限**
     （按策略与采样次数封顶，如 Redis 的 `EVICT_RUN` 对应值，按实测），避免无限循环；
     超限且写命令仍会被 C2.1 的 `checkOOMCommand` 拦下（最终兜底不回归 noeviction 正确性）。
2. **其他写路径**：
   - `EXEC`：入队期沿用 C2.1 判定（队列里写命令在入队时就报 OOM，与 Redis 一致——需在
     实测确认 Redis 在淘汰策略下 `MULTI` 入队是否直接拒绝还是入队成功待 EXEC 淘汰）。
     EXEC 实际执行前的写检查沿用现有 `handleEXEC` 重检点，入口处同样尝试一次
     `evictIfNeeded`（在 `executeCommand` 锁层之外：可在 `processRequest` 识别 `EXEC`
     提前触发）。
   - **Lua**：`EVAL` 在 `processRequest` 入口（非写命令也会提交写）——若脚本内 `redis.call`
     是写命令且超限：`executeCommand` 在脚本执行期间被 `scriptMu` 串行化且外层持
     `SnapshotMuRLock`（写命令才加锁？以现有实现为准核对）；在 `executeCommand` 入口
     针对 `EVAL`/`FCALL` 触发一次 `evictIfNeeded`。脚本内 `redis.call` 最终仍由 C2.1 的
     `checkOOMCommand` 兜底（若淘汰后仍超限则脚本收到 OOM 错误，不阻塞其他逻辑）。
   - 副本 apply：走 store 直写路径，不触发淘汰、不检查 OOM（C2.1 已对齐）。
3. **传播**：主节点淘汰删除的 key 必须让副本同步删除——按第 2 节实测的 Redis 行为，用现有
   传播通道（`store.Del` 的 REPLLOG 帧 + `propagateCommandResult("DEL", ...)` 显式送入
   backlog/feed；细节与 replication_helper 的覆盖范围在实现时对齐，注意 `shouldPropagateCommand`
   对 DEL 的处理与 EXEC/Lua 效果复制的既有模式）。**守卫测试**：master/slave 集成测试，
   主节点低 `maxmemory`+`allkeys-lru` 触发淘汰后副本对应 key 消失。
4. **CLIENT TRACKING**：淘汰删除走既有失效路径（`trackingInvalidateWrite` 或统一 DEL 钩子）
   推 `invalidate`；加单测。
5. **过期热键/过期调度**：删除/C1b TTL 调度清理（`tracking_expiry`）在 key 删除时可复用现有
   清理钩子（避免已淘汰 key 的过期定时器残留）。
6. **命中率/观测**：`evicted_keys` 已有 atomic 计数器（INFO stats 早已输出，现恒 0）——实现
   后递增；`INFO memory` 的 `maxmemory_policy` 已返回生效策略。

### 3.4.1 并发准入修正（2026-12-26）

feature soak 暴露：初次淘汰返回后，其他连接分配可能把 `Alloc` 推过上限；持
`SnapshotMuRLock` 后若再按实时 MemStats 判 OOM，会把本可通过淘汰恢复的命令误拒。

最终边界：

1. `admitCommandMemory` 在取快照读锁前统一完成准入；超限时持 `keyEvictMu` 同步淘汰，
   淘汰后仍超限且命令受 denyoom 约束才拒绝。
2. 淘汰策略下 `checkOOMCommand` 不再按实时 MemStats 复判；拒绝在认证/ACL 后生效，
   保持错误优先级。noeviction 保持原有实时判定。
3. EXEC 内命令与 Lua `redis.call` 用 `nestedCommandAdmission` 复用外层决定；不在持锁时
   嵌套淘汰。淘汰删除仍自行获取 `SnapshotMuRLock`，锁顺序不变。
4. 淘汰退出原因保留诊断（采样/候选/删除/上限）；删除错误不再静默折叠为 OOM。
5. **Alloc 口径包含不可淘汰干扰**：Badger 固定配置 `IndexCacheSize=100MB`、
   `BlockCacheSize=128MB`、7 memtables 及压缩/GC 临时分配均计入 `MemStats.Alloc`。
   `maxmemory` 余量必须覆盖这些非可淘汰底噪；若内部开销本身超过 maxmemory 且无
   可淘汰 key，写命令 OOM 是正确的 Redis 类语义。BGSAVE 在 `Backup` 层持
   `snapshotMu` 写栅栏（与写/淘汰读锁互斥），避免并发删除撕裂 RDB；代价是快照
   期间写命令排队，客户端需配置与快照时长匹配的超时。

### 3.5 防淘汰风暴

- `evictMu` 串行 + 其他写命令在超限时等待/重试一次（不是所有客户端各自跑一遍淘汰）。
- 淘汰循环单次上限 + 每次采样有界（O(samples) Seek），保证单次写命令延迟可控。
- 可选：`evictIfNeeded` 成功后快速路径返回（后续写直接过 C2.1 门，`memoryOverLimit` 读
  `alloc` 原子缓存在 C2.1 已是 O(1) 读取）。

## 4. 判别测试（pre-fix 红 → post-fix 绿）

`internal/server/maxmemory_eviction_test.go`（+ store 采样单测 `internal/store/sample_keys_test.go`）：

1. `TestMaxmemoryEvictionAllkeysLru`：写满超限 + `allkeys-lru` 再写 → 成功（不 OOM），
   `evicted_keys > 0`，最久未访问 key 被淘汰（设 N 个 key，访问其中若干，验证被淘汰者不在
   最近访问集合中）。pre-fix 红：策略被拒/写 OOM。
2. `TestMaxmemoryEvictionVolatileOnly`：`volatile-lru` 只淘汰带 TTL 的 key；无 TTL key 保留；
   无 volatile key 且超限 → 写 OOM（对齐实测）。
3. `TestMaxmemoryEvictionVolatileTTL`：优先淘汰剩余 TTL 最短的。
4. `TestMaxmemoryEvictionRandomPolicies`：`allkeys-random` / `volatile-random` 写成功且
   `evicted_keys` 递增。
5. `TestMaxmemoryEvictionNoevictionUnchanged`：`noeviction` 行为回归（C2.1 测试保持绿）。
6. `TestMaxmemoryEvictionReplicas`: master/slave 集成（`cmd/integration`）：主节点淘汰删除的
   key 在副本上同步消失（或按实测的 Redis 传播行为断言）。
7. `TestMaxmemoryEvictionTrackingInvalidation`：被淘汰 key 的 TRACKING 客户端收到 invalidate。
8. `TestMaxmemoryEvictionEvictsBeforeWriteLocks`: 锁顺序回归（竞争写时不死锁、不 data race，
   `-race` 下并发写 + 淘汰）。
9. `TestMaxmemoryPolicyConfig`: 5 个新策略 CONFIG SET/GET/REWRITE 往返；`allkeys-lfu` /
   未知策略仍报错；启动配置非支持策略回退告警。
10. store 采样单测：空库/单 key/多类型/过期键不入选/样本数上限/大库采样成本有界
    （时间上界断言）。

## 5. 门禁与文档

- 118 容器（唯一测试机）`-race -p=1`：`./internal/store/...`、`./internal/server/...`、
  复制相关 `./internal/replication/...`、`./cmd/integration/` 相关用例；并发淘汰压测（多写
  客户端 + 低 maxmemory）验证无死锁/无风暴。
- 静态门禁逐项：`gofmt -l .`、`golangci-lint run ./...`、
  `golangci-lint run -c .golangci-test.yml ./...`、`go fix -diff ./...`、`go vet ./...`。
- 文档：`docs/dev/compatibility.md` 新增 `Note (maxmemory-eviction, 日期)`（5 策略语义、
  近似 LRU 声明、LFU 未实现声明、实测数据）；更新 `backlog-by-demand.md`、`TODO.md`；回填
  本方案实现与验证结果；必要时给 `scripts/` 增加 Redis 8.2.1 淘汰差分探针。

## 6. 边界（明确不做）

- **不做** `allkeys-lfu` / `volatile-lfu`（需 LFU 计数衰减元数据；`CONFIG SET` 明确报错）。
- **不做**精确 LRU 链表/全量 key 元数据 map（有界热键环近似，声明偏差）。
- **不做** `maxmemory-clients`（独立方案 `docs/plans/maxmemory-clients.md`）。
- **不做**逐 key 精确内存记账（C2.1 已声明；淘汰后 Alloc 回落仍依赖 Go GC/Badger 压缩，
  用淘汰循环上限 + 兜底 OOM 处理，不承诺「删完立即可写」的精确恢复时间）。
- 不改变副本 apply 忽略 maxmemory 的既有行为（C2.1 已对齐 Redis）。

## 7. 工期预估与风险

- 估时 3–5 天（采样 API 1 天 + 近似 LRU 热键环 1 天 + 淘汰执行/锁顺序/传播 1 天 +
  测试 1–1.5 天 + 实测/文档 0.5 天）。
- 主要风险：①**锁顺序**（`SnapshotMuRLock` 与淘汰 DEL 的关系，见 §3.4；实现前先写锁顺序
  回归测试）；②淘汰传播到副本的路径需与 REPLLOG feed/backlog 一致（先实测 Redis 行为再定）；
  ③`Alloc` 口径下删 key 后内存不立即下降导致淘汰循环空转（用单次上限 + 实测阈值调参）；
  ④volatile 候选采样命中率低（TTL 无索引；本期用采样+跳过，观察后再决定是否加索引）。


## 8. 实现与验证记录（2026-12-25，完成）

### 8.1 Redis 8.2.1 实测结论（已落锤）

本机 Redis 8.2.1（6400/6401 master + 6402 replica）：

- **策略校验**：`allkeys-lfu` / `volatile-lfu` 有效但 BoltDB 不实现；未知值报
  `argument(s) must be one of the following: volatile-lru, volatile-lfu, ...`（BoltDB 用
  `argument must be one of: noeviction, allkeys-lru, volatile-lru, allkeys-random,
  volatile-random, volatile-ttl`，只列支持的）。
- **maxmemory-samples**：默认 5，范围 1–64，越界/非整数分别报错（已对齐）。
- **CONFIG SET maxmemory 立即淘汰**（不是等下一条写命令）：`allkeys-lru` 下限额从
  used 下调 ~1MB → evicted_keys=8（随机/采样数量），最近 GET 过的 key 全部保留。
- **写命令入口也淘汰**：写入把内存推高超限后，下一条写命令先淘汰后成功（SET OK）。
- **volatile-lru 无可淘汰 key** → `OOM command not allowed when used memory > 'maxmemory'.`；
  有 volatile 时只淘汰带 TTL 的 key，persistent key 全保留。
- **volatile-ttl** 优先淘汰剩余 TTL 最短的 key（采样覆盖全部候选时最短者必被淘汰）。
- **限额低于运行时底噪**：`maxmemory=1` 时淘汰所有可淘汰 key（evicted_keys=全部、DBSIZE=0），
  之后写命令仍 OOM。
- **MULTI 交互**：超限且无可淘汰时入队期 `SET` 直接 OOM（EXECABORT），GET 正常入队。
- **副本传播**：主节点 allkeys-lru 淘汰删除的 key 在副本上同步消失（master keys 20→8，
  replica keys 20→8、key 集一致，副本 evicted_keys=0）。**与实现一致（DEL 传播）**。
- **过期不计淘汰**：`expired_keys` 与 `evicted_keys` 分开计数。

### 8.2 实现

- `internal/store/sample.go`：`SampleKeys(n, volatileOnly)` 有界采样（持久化轮转游标，
  单次预算 `min(max(8n,1024),8192)` 原始键，尾部回绕、跳过过期/已删除 key；volatileOnly 经
  值键 `ExpiresAt` 过滤）。避免 RANDOMKEY 的全库 O(N) 蓄水池，也避免随机前缀 Seek 在真实
  键分布下退化为固定前缀扫描/死键饿死（2026-12-26 修复）。
- `internal/server/maxmemory_eviction.go`：
  - `evictionPolicy` 枚举（noeviction + 5 策略）与缓存原子字段；`parseEvictionPolicy`。
  - **近似 LRU 有界热键环**（16 分片 × 6250 条，不建全量 key map）：`touch` 记录 uint32
    访问时钟（`executeCommand` 成功命令后经 `writeKeysForTracking` 唯一目录提取读/写 key，
    QUEUED/错误不记录），环满任意淘汰一条旧记录（近似 CLOCK，声明偏差）。
  - `evictForMemoryLocked`：keyEvictMu 串行、单次淘汰 ≤4096 key；每轮采样
    `max(samples,batch)`、batch 指数增长至 64；按策略选 victim（random 打散取前 batch /
    LRU clock 最小 / TTL 最小）；删除后 `runtime.GC()` 使 `MemStats.Alloc` 反映释放
    （C2.1 口径边界下必需，否则淘汰循环空转），仅在该超限路径触发（不在常规写路径）。
  - `deleteEvictedKeys`：`SnapshotMuRLock` 内 `store.Del`（与写命令同级的 FULLRESYNC
    快照屏障，入口在 `processRequest` 取锁之前调用，无嵌套）；tracking 失效（含过期
    调度清理）、主节点 `DEL` 传播副本、`evicted_keys` 计数。
  - `applyMaxMemoryPolicyConfig`：策略/采样数变更后刷新缓存，淘汰策略且已超限时立即淘汰
    （对齐 Redis CONFIG SET maxmemory 行为）。
  - `maybeEvictForCommand`：`processRequest` 写命令/EXEC/Lua 入口（取 SnapshotMuRLock 之前）。
- 配置：`CONFIG SET/GET maxmemory-policy`（5 策略 + noeviction，LFU/未知报错）、
  `maxmemory-samples`（1–64，默认 5）、`CONFIG REWRITE` 与 `[server] maxmemory-samples`
  TOML 字段、`InitRuntimeConfig` 生效（非法策略/采样数告警回退）。

### 8.3 判别测试（pre-fix 红 → post-fix 绿）

- `internal/server/maxmemory_eviction_test.go`（8 例全 pre-fix 红 → 绿）：
  allkeys-lru 冷淘汰 + 最近访问保留 + 写成功、写命令入口触发、volatile-lru 只淘 volatile +
  无可淘 OOM、volatile-ttl 最短 TTL 优先、allkeys/volatile-random、配置校验（策略 +
  samples）、CLIENT TRACKING 失效、低于底噪 OOM。
- `internal/store/sample_keys_test.go`：空库/n<=0/全量覆盖/去重/数量上限/删除排除/
  volatileOnly（含 list 带 TTL）。
- `cmd/integration/maxmemory_eviction_test.go`：主从集成——主节点 allkeys-lru 淘汰删除
  的 key 在副本同步消失（key 集一致、副本 evicted_keys=0），对齐 Redis 实测。

### 8.4 验证

- 118 编译容器：`go test -race ./internal/store/`、`./internal/server/`、
  `./internal/replication/`、`./cmd/boltDB/` 全包 PASS；`cmd/integration` 配置/服务端/
  maxmemory 相关用例 PASS；复制集成（MasterSlaveBasic/DEL/tracking）PASS；
  `cmd/integration/regressions/` 复制回归三件套 PASS（87.7s）。
- 静态门禁全 0：`gofmt -l .`、`golangci-lint run ./...`、
  `golangci-lint run -c .golangci-test.yml ./...`、`go fix -diff ./...`、`go vet ./...`。
- 兼容性文档：`docs/dev/compatibility.md` `Note (maxmemory-eviction, 2026-12-25)`。

### 8.5 声明偏差与后续

- **LFU 不实现**（`allkeys-lfu`/`volatile-lfu` 明确报错）。
- **近似 LRU**：有界热键环 + 采样候选，非精确 LRU/全量对象时钟；环满近似 CLOCK 淘汰。
- **淘汰后内存回落依赖 Go GC**：`evictForMemoryLocked` 在超限路径主动 `runtime.GC()`，
  常规写路径不触发；`Alloc` 口径不含 Badger mmap/内核页缓存，非进程硬上限（仍建议
  cgroup / GOMEMLIMIT 兜底）。
- **副本自身 evicted_keys 不递增**（对齐 Redis，淘汰由主节点发起并 DEL 传播）。
