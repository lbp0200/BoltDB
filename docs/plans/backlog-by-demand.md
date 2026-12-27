# 按需求立项任务列表（Backlog）

> 用途：功能开发已收口（TODO「无阻塞性待办」），本文件登记**按需求启动**的候选任务。
> 每条含：触发条件（什么需求才启动）、价值、规模、关键技术点/依赖、边界、验收方向。
> 未立项前**不宣称支持**对应能力；启动时先补独立实施方案（参考
> `docs/plans/cluster-depth-myshardid-slotstats-failover.md` 的方案格式）。
> 登记日期 2026-12-23，基线 HEAD `ba9ccde`（线上 v8.63.0=`96dfa40`）。
> **2026-12-25 更新**：C1/C1b、C2 全部、C3 已完成（当前 HEAD `21ff382`）；剩余任务与建议
> 顺序已单独规划到 `docs/plans/remaining-roadmap.md`（R1 发版部署、**R2 端到端回归已完成
> 2026-12-25**、R3 Lua 阶段 4、R4 C2 收尾、R5 RDB 保留/恢复、R6–R9 暂缓/不做），以该文件为
> 剩余任务权威列表。**2026-12-27 更新**：v8.65.0 已发版部署；tracking + Pub/Sub/MONITOR
> 唯一 reader 与混合推送已收口（未发版，报告
> `docs/audits/tracking-mixed-mode-reader-2026-12-27.md`）。R5a RDB 保留策略亦已完成（未发版，
> 报告 `docs/audits/rdb-snapshot-retention-2026-12-27.md`）；R5b 启动恢复也已完成（未发版，
> 报告 `docs/audits/rdb-startup-restore-2026-12-27.md`）。R5c 快照工具也已完成（未发版，
> 报告 `docs/audits/rdb-snapshot-tool-2026-12-27.md`）。R3 Lua 阶段 4 支持子集已完成（未发版，
> 报告 `docs/audits/lua-stage4-security-replication-2026-12-27.md`）。R4b RSS 观测已完成，
> RSS 硬上限与 REPL_NONE/AOF 均需独立架构工作包和明确需求。REPLLOG 水位缓存、maxmemory
> 测试确定性及最终 integration 全包也已收口；统一索引见 `remaining-roadmap.md` §11 与
> `docs/audits/README.md`。LFU/AOF 维持不做。

## P0 — 价值落地，随时可启动

### B1. 发版部署 v8.64.0——**已完成（2026-12-25，`b2b836c`，118/2.16 已部署）**
- **触发**：用户决定发版。
- **内容**：`96dfa40` 之后 7 个功能提交——TD-7 集群挂起修复、bitmap 3 项修复、ACL 第三波、
  命令面 4 子命令、GETKEYSANDFLAGS、三套件扩充、CLUSTER 深度（MYSHARDID/SLOT-STATS/FAILOVER）。
- **规模**：标准发版流程（已知步骤）。
- **关键**：发版门禁（118 全量 `-race -p=1` + 静态门禁 + govulncheck）→ tag → GHA 绿 →
  双机部署（118 `/usr/local/bin/bolt`、2.16 `/usr/local/bin/boltDB`，`.prev` 回滚）→
  PING/DBSIZE/探针/Loki 巡检。版本号在 `internal/server/info.go`。
- **验收**：双机 v8.64.0 运行、DBSIZE 趋势合理、无 panic/fatal、回滚点可用。

### B2. 长时稳定性 soak（发版前背书）——**已完成（2026-12-25，第 4 次 5h PASS + 复制 30m PASS）**
- **触发**：发版前，或定期稳定性巡检。
- **内容**：把 nightly 从 10m 中短时扩到 1h+，覆盖累积改动（TD-7 批量化、bitmap、
  GETKEYSANDFLAGS、FAILOVER）在持续负载下的稳定性。
- **规模**：小（配置时长，后台跑）。
- **关键**：118 直接跑 `scripts/run_nightly_soak.sh`（**勿用默认 remote 脚本，它会探测 2.16**）；
  关注 degradation/evolution/anomaly、复制 lag 收敛、heap 趋势、ClusterSoak 无挂起。
- **验收**：Overall PASS，无 degradation，无 goroutine 泄漏。

## P1 — 明确需求即启动

### B3. ACL 多用户全场景集成矩阵——**已完成（2026-12-24，`adb58c4`）**
- **触发**：生产启用多用户 ACL，需覆盖真实业务角色组合。
- **报告**：`docs/audits/acl-multiuser-matrix-2026-12-24.md`（5 集成 + 2 单测，修复 4 真实缺陷）。
- **现状**：核心 ACL 已实现（三波 + 发布前硬化 + 复制矩阵 7 场景）；多用户全场景矩阵为按需补充。
- **规模**：中（测试工程，非新功能）。
- **关键**：多用户共存、selector 组合、channel/key 模式交叉、事务/PubSub/复制混合权限；
  复用 `cmd/integration/acl_replication_test.go` 与 `internal/acl` 测试基建。
- **验收**：矩阵场景 118 `-race` 全绿。

### B4. sanitize-payload（RESTORE/DUMP payload 深度完整性校验）——**已完成（2026-12-24）**
- **原触发理解已纠正**：`sanitize-payload` 与 Lua/module 无关（Redis `USER_FLAG_SANITIZE_PAYLOAD` =
  deep RESTORE payload sanitization），BoltDB 有 RESTORE 存在真实场景，无需依赖 B6。
- **实施**：方案 `docs/plans/sanitize-payload-restore-integrity.md`，报告
  `docs/audits/sanitize-payload-restore-integrity-2026-12-24.md`（commit 见 git log）。
- **交付**：深度完整性校验（防恶意 length OOM + 尾随垃圾拒绝）、`sanitize-dump-payload`
  三值配置 + `CONFIG REWRITE`、ACL `skip-sanitize-payload` 生效、INFO `dump_payload_sanitizations`。
- **已声明偏差**：默认 `yes`（Redis 默认 `no`），安全增强基线。

## P2 — 预研/原型，中等工程

### C1. CLIENT TRACKING 缓存失效通知——**已完成（2026-12-25，`9f8b139`）**
- **触发**：go-redis/Lettuce/Redisson 等客户端启用本地缓存时——当前 `TRACKING ON` 仅存标志、
  key 被修改**不推送失效**，`tracking_clients` 硬编码 0，客户端会**读到陈旧数据且永不失效**（静默错误）。
- **方案**：`docs/plans/client-tracking-invalidation.md`（含 Redis 8.2.1 实测语义锚点 §1）。
- **内容**：key→clients 追踪表 + BCAST 前缀表 + 读路径追踪（默认/OPTIN/OPTOUT + CACHING 一次性）+
  写路径失效广播（含 EXEC/Lua 合并单条、FLUSHDB null、过期删除、slave apply）+ RESP3 push /
  REDIRECT + NOLOOP + INFO tracking_* 指标 + 上限/背压。
- **规模**：中（3 阶段）。**关键**：复用 `commandCatalog.keyRequirements` 提取 key（不新造轮子）；
  推送通道复用 pubsub「单 writer + select」范式，无 tracking 连接零开销。
- **上限行为已对齐 Redis（2026-12-25 二次修订）**：追踪表超限淘汰旧条目并通知其追踪者；
  推送队列满断连（对齐 Redis 输出缓冲超限）。
- **C1b 正确性收口已完成（2026-12-25）**：副本 apply 失效（`ac40650`）、TTL 自然过期失效
  （`602aee6`）、NO-EVICT 交互实测收口（NO-EVICT 不豁免输出缓冲/背压断连，标志 `O`→`e`）；
  方案 `docs/plans/client-tracking-expiry-replication.md`。
- **验收**：差分探针（`scripts/probes/client_tracking_*.py`）帧级一致+ 118 `-race` 全量 +
  go-redis 本地缓存端到端「写后读不到旧值」。

### C2. maxmemory 上限 + 淘汰策略（全部已完成 2026-12-25）
- **阶段 1 已完成（C2.1，`docs/plans/maxmemory-noeviction.md`）**：`maxmemory` 生效（`MemStats.Alloc`
  口径），超限非豁免写命令 `-OOM command not allowed when used memory > 'maxmemory'.`，读取与
  Redis 无 denyoom 写命令放行；MULTI/EXEC、Lua、RESTORE、副本 apply、INFO memory 边界已覆盖；
  `maxmemory-policy` 当时仅支持 `noeviction`（后续 P2 已扩为 5 种淘汰策略）。判别测试 `maxmemory_test.go` 10 例。
- **阶段 2（P1/P2 均已完成 2026-12-25）**：
  - P1 `docs/plans/maxmemory-clients.md`：**已完成（2026-12-25）**——`maxmemory-clients`
    字节/百分比配置生效（百分比分母 = maxmemory，maxmemory=0 禁用），128KiB 钳制，按内存
    降序驱逐普通连接、跳过 `CLIENT NO-EVICT`（标志获得运行期语义）、`evicted_clients` /
    `mem_clients_normal` / `mem_clients_slaves`（副本恒 0 已声明）、CONFIG/REWRITE/启动
    配置；8 单测 + 1 端到端集成（pre-fix 红 → post-fix 绿），118 `-race` 全绿。
  - P2 `docs/plans/maxmemory-eviction.md`：**已完成（2026-12-25）**——5 种淘汰策略
    （allkeys/volatile × lru/random + volatile-ttl，LFU 明确不做）生效；store 低成本
    `SampleKeys` 有界近似采样、有界热键环近似 LRU、CONFIG SET maxmemory 与写入口同步
    淘汰（锁顺序正确）、淘汰 DEL 传播副本 + tracking invalidate + 单次上限防风暴 +
    超限路径主动 GC。8 server 测试 + 2 store 采样测试 + 1 主从集成（pre-fix 红 → 绿），
    118 全量 `-race`（store/server/replication/cmd）+ 复制回归三件套 PASS。
  - **不做**：逐 key 精确内存记账（替代：淘汰后触发 GC/压缩 + `maxmemory` 口径文档 +
    cgroup/`GOMEMLIMIT` 引导）。

### C3. `save` 自动快照 / `appendonly` 语义（已完成 2026-12-25）
- **状态**：已实现，方案与验证记录 `docs/plans/save-auto-bgsave.md`。
- **内容**：默认 `save = "3600 1 300 100 60 10000"` 对齐 Redis；规则解析/规范化/默认值、
  变更计数、100ms 调度自动 BGSAVE（多规则 OR、异常 5s 重试）、SAVE/BGSAVE 互斥、
  LASTSAVE/INFO persistence 全状态、CONFIG SET/REWRITE/TOML（含显式空串禁用）、Shutdown
  停止调度并等待在途保存。
- **AOF 边界**：`appendonly` 仍不做；`CONFIG SET appendonly yes` 明确报错、启动配置告警回退 no，
  不借 BGSAVE 冒充 AOF。
- **验证**：server 7 测试（pre-fix 红 → 绿）+ backup 状态/互斥单测 + 集成端到端 + TOML 三态；
  118 `-race` 全包 + 复制回归三件套 PASS；静态门禁全 0。

### C4. 多 DB / SELECT 真实语义（未立项，低优先）
- **触发**：真实业务依赖多库隔离时（单库是明确架构选择）。
- **规模**：大（键空间隔离 + RDB/复制/SCAN 全路径），不建议主动做。

### C5. Vector Set 阶段 2：HNSW（未立项，同 B5 阶段 2）
- **触发**：真实向量检索需求（当前 O(N) 原型已声明不生产级）。
- **规模**：大（持久化图 + 召回率/延迟对标）。

### C6. Lua 硬化阶段 4（未立项）
- **触发**：生产重度使用脚本时。
- **内容**：脚本 ACL 细粒度规则类别、`redis.set_repl`/`REPLICATE` 精确语义差分、脚本内命令白名单对齐。
- **规模**：中。

### B5. Vector Set（VADD/VSIM 等 12 命令）——**阶段 1 已完成（2026-12-24）**
- **阶段 1（O(N) 精确检索原型）**：已实现，方案 `docs/plans/vector-set-prototype.md`，报告
  `docs/audits/vector-set-prototype-2026-12-24.md`。12 命令端到端 + O(N) 余弦检索 +
  量化（Q8/BIN/NOQUANT 真实生效）+ 属性/FILTER + DUMP/RESTORE + 复制（live-push + FULLRESYNC）。
- **阶段 2（后续独立立项）**：HNSW 索引、召回率/延迟兼容、持久化图。
- **已声明边界**：O(N) 无 HNSW **不宣称生产级向量检索**；VLINKS/VINFO 图字段占位；
  量化/距离分数浮点精度级差异（排序一致）；同分 tie-break 字典序；VEMB RAW 简化格式。

## P3 — 大工程，需明确需求 + 前置设计

### B6. Lua / EVAL / FUNCTION——**阶段 1 已完成（2026-12-24）**
- **阶段 1（EVAL/EVALSHA/RO + SCRIPT + redis.call）**：已实现，方案 `docs/plans/lua-eval-function-design.md`，
  报告 `docs/audits/lua-eval-function-2026-12-24.md`。gopher-lua 纯 Go 沙箱 + 原子执行（scriptMu）+
  effects replication + 完整类型转换 + Cluster 同槽。
- **阶段 2（已完成 2026-12-24）**：SCRIPT KILL + lua-time-limit 超时 BUSY（无写可杀/有写 UNKILLABLE/NOTBUSY）。
- **阶段 3（已完成 2026-12-24）**：FUNCTION LOAD/LIST/DELETE/FLUSH + FCALL/FCALL_RO。
- **redis.* API（已补全）**：call/pcall + KEYS/ARGV + log/sha1hex/error_reply/status_reply + LOG_* 常量。

## 暂缓 — 需前置条件

### B7. TD-6 PGO（Profile-Guided Optimization）
- **触发**：取得**生产代表性 profile**（当前内网调试负载不具代表性）。
- **内容**：同机同二进制参数比较 CPU/p50/p99/内存与核心 benchmark，引入 `default.pgo`。
- **边界**：收益不稳定或样本不具代表性则不引入，继续记录于 `.modernize`。
- **现状**：条件不具备，持续暂缓。

---

### 执行约定（所有任务通用）
- 启动任一任务前，先补独立实施方案（含参考语义、现状、分阶段、测试、边界）。
- Go 测试固定在 118 编译容器（`-p=1`，测前后清理残留）；2.16 只部署不测试。
- 静态门禁逐项取真实退出码（警惕管道尾命令 exit 0 掩盖）。
- 修复类任务遵循「pre-fix 判别红 → 最小修复 → post-fix 定向 + 全量验证」。
