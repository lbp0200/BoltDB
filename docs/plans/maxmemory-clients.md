# maxmemory-clients + CLIENT NO-EVICT 运行期语义（规划，待确认后开工）

> 日期：2026-12-25　状态：**方案评审通过、尚未开工**（排在 C2 阶段 2 的第一优先，见
> `docs/plans/backlog-by-demand.md` C2；C2.1 maxmemory/noeviction 已完成，见
> `docs/plans/maxmemory-noeviction.md`）
> 关联：C1b-C `docs/plans/client-tracking-expiry-replication.md` §4（已确认 Redis 8.2.1
> 语义：`CLIENT NO-EVICT` 只豁免 `maxmemory-clients` 客户端驱逐，不豁免输出缓冲断连/OOM）、
> C1 背压 `docs/plans/client-tracking-invalidation.md`

## 1. 目标

实现 Redis 7+ 的 `maxmemory-clients`：限制**所有客户端连接**（输出/查询缓冲等客户端内存）
总占用，超限时按内存占用从大到小驱逐普通客户端连接，保护服务内存。完成后：

- `CLIENT NO-EVICT ON`（已存在标志，flags 字母 `e` 已对齐）获得运行期语义：该连接不被
  `maxmemory-clients` 驱逐器选中（C1b-C 的承诺闭环）。
- `INFO stats` 新增 `evicted_clients`；`INFO memory` 新增 `mem_clients_normal` /
  `mem_clients_slaves`（口径与 Redis 对齐，具体字段实测确认）。
- 与 key 数据 `maxmemory`（C2.1）**完全独立**：这是客户端连接内存，不参与 OOM 写拒绝判定；
  `maxmemory-clients` 也不是 OOM 豁免。

## 2. Redis 8.2.1 基线与开工前置实测

已在本机 Redis 8.2.1（port 6399）确认的基线：

| 项 | 实测结果 |
|---|---|
| `CONFIG GET maxmemory-clients` | 默认 `0`（禁用）；`CONFIG SET maxmemory-clients 1mb` → `CONFIG GET` 返回 `1048576`（规范化字节） |
| 百分比形式 | `CONFIG SET maxmemory-clients 5%` 接受，`CONFIG GET` 保存为 `5%` |
| 非法值 | `ERR CONFIG SET failed (possibly related to argument 'maxmemory-clients') - argument must be a memory or percent value`（`-1` / `bogus` 同样报错） |
| INFO | `INFO stats` 有 `evicted_clients`；`INFO memory` 有 `mem_clients_slaves`、`mem_clients_normal` |
| flags | `CLIENT INFO` NO-EVICT 字母 `e`（C1b-C 已对齐：`e` / `te` / `Pe`） |

**开工前必须补的实测探针**（不得凭配置名推断，沿用 C1b/C2.1 纪律）：

1. 百分比 `maxmemory-clients 5%` 的分母是什么（`used_memory`？`maxmemory`？），以及
   `0%`/`100%` 边界。
2. 驱逐哪些客户端：是否跳过 replica/master 连接（`mem_clients_slaves` 单独统计暗示跳过），
   是否跳过 `CLIENT NO-EVICT ON`、是否包含 `MONITOR`/`SUBSCRIBE` 客户端、是否会驱逐当前
   正在执行命令的客户端。
3. 单个客户端的「内存占用」Redis 计入了哪些部分（输出缓冲 + 查询缓冲 + argv/参数 + 订阅
   结构？），用于确定 BoltDB 的近似口径与误差声明。
4. 驱逐触发时机：为什么 `CONFIG SET maxmemory-clients 1mb` 后 idle 客户端没有被立即驱逐
   （依赖 `clientsCron` 周期 + 有输出缓冲/查询缓冲的客户端？）——确认「仅周期检查」还是
   「有缓冲增长时即时触发」。
5. 驱逐确认方式：连接被服务端 `CLOSE`（客户端读到 EOF/错误），是否有日志/`CLIENT KILL`
   语义差异。

## 3. 设计（BoltDB）

### 3.1 配置

- `runtimeConfigDefaults` 新增 `maxmemory-clients: "0"`（默认禁用）。
- `CONFIG SET maxmemory-clients`：接受非负整数 + `k/m/g/t`（可带 `b`，复用
  `parseMemoryBytes`）或 `N%`（0–100，保留原始百分号字符串存储，对齐 Redis `CONFIG GET`）。
  非法值报错文案对齐 Redis：`ERR CONFIG SET failed (possibly related to argument
  'maxmemory-clients') - argument must be a memory or percent value`。
  字节数缓存到 `Handler` 原子字段（百分比形式在每次评估时按基线计算，基线以实测为准）。
- `CONFIG REWRITE` / 启动配置：`[server] maxmemory-clients` 字段（`cmd/boltDB/config.go`
  的 `ServerConfig` 新增 `MaxMemoryClients string`，`main.go` 传入 `InitRuntimeConfig`；
  `config_rewrite.go` 的 `gatherEffectiveConfigWrites` 增加 `{server, maxmemory-clients}`）。
  回写形式与 Redis 一致性按实测（字节 vs 百分比）。

### 3.2 客户端内存口径（近似，声明误差）

每个连接估算 `clientMem(state, meta)`：

- `meta.outputBytes`（既有字段：待写出/已缓冲字节，写响应与 Pub/Sub、tracking 推送累加）。
- 查询缓冲估算：读缓冲/当前请求参数大小（`bufio.Reader` 缓冲 + 最近一次请求 `args`
  字节总和；可在 `handler_core.go` 的读取路径记录，避免每次遍历重新算）。
- 订阅/tracking 结构近似常量（按订阅数 × 常数），或初版直接不计（声明）。
- 副本连接（PSYNC/SYNC 接管后不在 `h.conns` 或标记为 replica）不计入 normal、不被驱逐，
  计入 `mem_clients_slaves`（具体按实测决定计入与否）。

**近似声明**：不是 Redis `zmalloc` 级精确记账；只保证「输出缓冲大的连接优先被驱逐」这一
主要行为与 Redis 一致。

### 3.3 驱逐器

- **触发**：`clientsCron` 等价实现——`Handler` 生命周期内低频 ticker goroutine（如 200ms–1s，
  实测后定；纳入 `Handler.wg` 与 `Ctx.Done()`，Shutdown 等待退出，复用既有 DB 关闭顺序不变量）。
  另在输出缓冲显著增长（`connMeta.outputBytes` 更新点）时设置一个「需要检查」原子标志，
  缩短下一次检查延迟，避免纯 ticker 延迟导致短时超限。
- **评估**：`connsMu.RLock` 下快照连接列表与内存估算；仅在 `limit > 0` 且总量 `> limit`
  时进入驱逐。计算与排序在锁外。候选 = 非豁免（`!state.noEvict.Load()`）、非副本、非内部
  连接；按客户端内存**从大到小**逐个选中。
- **执行**：选中后**锁外**关闭连接：复用 C1b-C 的 `closeClient` 模式（从 `h.conns` 取 conn →
  `cancel()` + `conn.Close()`，WARN 日志带 client id/addr/内存/原因）。每关一个重新估算总量，
  回到 `<= limit` 即停（避免多杀）。`evicted_clients` 计数 +1（`atomic.Int64`）。
- **并发安全**：`connsMu` 只在快照/查表短临界区持有；关闭连接不在锁内；`singleflight` 语义
  保证同一时刻只有一个驱逐器运行（ticker 与触发标志合并）。
- **不误杀**：普通空闲客户端内存 ≈ 0，不会被选；只驱逐内存明显最大的连接；副本/master 连接
  protected（实测对齐）。

### 3.4 INFO

- `INFO stats`：`evicted_clients:<n>`（位置与 Redis 相邻字段一致，按实测）。
- `INFO memory`：`mem_clients_normal:<bytes>`、`mem_clients_slaves:<bytes>`（与 `maxmemory*`
  字段同区，按实测）。字段名为 BoltDB 扩展或对齐 Redis 以第 2 节实测为准；计划字段名与
  Redis 8.2.1 完全一致。

### 3.5 指标与日志

- 驱逐日志：WARN，含被驱逐连接的 `id`/`addr`/`mem_bytes`/`limit`/原因。
- `CLIENT LIST` / `CLIENT INFO`：无需新 flag（`e` 已存在）；`tot-mem` 若 Redis 有类似字段
  再评估（不在本期承诺）。

## 4. 判别测试（pre-fix 红 → post-fix 绿）

`internal/server/maxmemory_clients_test.go`：

1. `TestMaxmemoryClientsConfigSetGet`：字节/单位/百分比/非法值/REWRITE 往返（pre-fix 红：
   当前 `CONFIG SET maxmemory-clients` 报 unknown option）。
2. `TestMaxmemoryClientsEvictsLargestClient`：两个客户端，一个灌大输出缓冲（不读），
   `maxmemory-clients` 设小 → 大缓冲客户端被关闭（对端读 EOF），小缓冲客户端存活；
   `evicted_clients` 递增，`mem_clients_normal` 回落。
3. `TestMaxmemoryClientsSkipsNoEvict`：被驱逐候选 `CLIENT NO-EVICT ON` → 不被关闭，驱逐
   下一个普通客户端（或无法满足上限时保持连接并记录，对齐实测）。
4. `TestMaxmemoryClientsSkipsReplica`：模拟副本连接（或 PSYNC 接管连接）不被驱逐。
5. `TestMaxmemoryClientsDisabledByDefault`：默认 `0` 不驱逐任何连接、零 overhead 快路径。
6. `TestMaxmemoryClientsTrackerLifecycle`：关闭 `Handler` 后 ticker goroutine 退出
   （`testutil.Poll` 验证无泄漏）。
7. `TestMaxmemoryClientsPercentForm`（若实测百分比语义明确）。

另加 INFO 字段断言与 118 集成/端到端探针（两个真实连接，大缓冲客户端被踢）。

## 5. 门禁与文档

- 118 容器（唯一测试机）：`go test -race -p=1 ./internal/server/ ...` 全包 + 相关集成；
  端到端二进制探针验证驱逐行为与 INFO 计数。
- 静态门禁逐项：`gofmt -l .`、`golangci-lint run ./...`、
  `golangci-lint run -c .golangci-test.yml ./...`、`go fix -diff ./...`、`go vet ./...`。
- 文档：实现完成后更新 `docs/dev/compatibility.md`（新 `Note (maxmemory-clients, 日期)`，
  含第 2 节实测数据与近似口径声明）、`docs/plans/backlog-by-demand.md`、`docs/plans/TODO.md`、
  本方案回填实现与验证结果。

## 6. 边界（明确不做）

- 不做 `maxmemory-clients` 的逐客户端精确 `zmalloc` 记账（近似口径，声明）。
- 不做客户端驱逐与 key `maxmemory` 淘汰的联动（两者独立，对齐 Redis）。
- `CLIENT NO-EVICT` 不豁免 OOM 写拒绝、不豁免 `client-output-buffer-limit` 断连（C1b-C 已实现
  并保留）。
- 不在本期承诺 `CLIENT LIST tot-mem` 等 Redis 细节字段（若实测必需再补）。

## 7. 工期预估与风险

- 估时 2–3 天（实现 1 天 + 测试 1 天 + 实测/文档 0.5 天）。
- 风险：①驱逐触发延迟 vs `maxmemory-clients` 需要即时保护的期望（用增长触发标志缓解，
  实测对齐 Redis 周期行为）；②误杀正常连接（只按内存降序 + 阈值上限，测试覆盖）；
  ③ticker goroutine 生命周期（复用 `Handler.wg` / `Ctx`，生命周期测试覆盖）。
