# A4 立项：复制记账引擎序列化（managed-mode ts 迁移）

> 状态：**实施中**（2026-09-03）——S0 ✅ → S1-A1 ✅ → **S1-A2 ✅**（引擎切换全绿——§10
> 附 5）→ S2 复制切换（蓝图已入册——§10 附 6——实施未开始）→ S3。
> 关联：`1c-complete-fix-design.md` §11（kvrocks 架构对照）、§12（可行性探针结论，
> commit `dd0207c`）——`docs/plans/TODO.md` §1c-残留。

## 0. 立项摘要

- **目标**：把复制记账从"命令字节长度"迁移到"引擎写序列"（kvrocks 模式——RocksDB seqno
  记账）——从结构上消除 §1c 发散悖论（offset 落命令中间）——使误判重连退化为自愈
  CONTINUE（无降级 FULLRESYNC#2）——**断开丢失链**（误判可留——丢失才是 bug）。
- **为什么现在**：§1c 快速修复空间已穷尽（阈值调参/B1/A1b 全实证关闭）；可行性探针确认
  badger 正常写路径**无提交序引擎序列**（`db.Sequence` 非提交有序、`CommitAt` 有 oracle
  一致性风险、oracle 真序列未暴露）——迁移需 **managed mode 全面改造（A4 级）**；
  kvrocks（成熟引擎级 Redis 兼容实现）证明该目标架构大规模可行。
- **证据链**：设计文档 §11（kvrocks 对照——引擎级 WAL 批复制 + seqno 记账 + checkpoint
  全量）§12（探针结论——badger API 事实 + 三条候选 + 否决理由）。

## 1. 背景（引用，不重复全文）

§1c 残留链：store 读争用 → 排水间隙（无上界）→ 冻结误判 → 强制重连 → PSYNC 撞非命令
边界（发散悖论——代码级七环节精确 + 运行期三维度 0 异常——从侧视角不可见）→ 降级
FULLRESYNC#2 → 数据丢失。30s 阈值（`63b5c8c`）为已知最佳部分缓解（A/B 2/15）。
完整调查与裁决：`1c-complete-fix-design.md` §1-§12 + TODO §1c-残留。

## 2. 目标与设计要点

| # | 设计点 | 落点 | 效果 |
|---|--------|------|------|
| D1 | 存储层显式 ts 源（managed mode——提交序即 ts 序） | `retryUpdate` 写路径 + 全部写命令入口 | 每命令提交得原子 ts |
| D2 | backlog 按 ts 段记录（替代字节段） | `replication.go` backlog/Append/GetRange | 排水按 ts 段直发——ts 天生边界 |
| D3 | PSYNC offset = ts——边界检查 = 整数比较（恒真） | `psync.go` HandlePSync/StartsAtCommandBoundary | 误判重连 → 自愈 CONTINUE——无降级 |
| D4 | 从侧重放按 ts 确认 | `reconnect.go` readCommandLoop/ACK | 重续边界由引擎保证——无半命令语义 |
| D5 | FULLRESYNC = 引擎快照（backup at ts）+ 排水 [ts, now) | `replication_handler.go` snapshotMu 路径 | 免应用层锁绑定快照视图与 offset |

**核心不变式**：从侧重放序 == 主侧提交序（ts 序）；每已提交写必有其 ts 段；
从侧 ACK 的 ts 单调不跳。

## 3. 范围（改动面清单）

- **存储层（internal/store）**：managed-mode 迁移——显式 ts 源（读/写/快照/恢复全路径
  显式 ts——badger 文档级模式）；`retryUpdate` 的 ts 获取 + 冲突重试语义复核；批量写
  （SetStringBatch 等）的 ts 段；读路径（db.View）的快照 ts 适配。
- **复制层（internal/replication）**：backlog 结构（字节段 → ts 段——`backlog.go`）；
  排水/GetRange 按 ts；`HandlePSync`/`StartsAtCommandBoundary`（ts 整数比较）；
  `reconnect.go` 的 offset/ACK 语义（ts）；FULLRESYNC（RDB → 引擎快照——snapshotMu
  绑定降级为 ts 快照）。
- **服务器层（internal/server）**：复制相关命令（PSYNC/REPLCONF ACK 的 ts 语义——
  `replication_helper.go`/`handler_dispatch.go`）。
- **测试层**：现有守卫重写/新增（边界/重放/全量/ts 单调）；A/B 协议沿用（§7）。

## 4. 分阶段实施计划

> 每阶段独立提交 + 可回滚点；阶段完成后跑对应验证门槛再进下一阶段。

| 阶段 | 交付物（具体可验证） | 验证门槛 | 回滚点 |
|------|---------------------|----------|--------|
| **S0 引擎研究** | badger managed-mode 语义定案：显式 ts 的 oracle 交互（读 ts vs 提交 ts）、备份快照的一致性、冲突重试在 managed 下的行为、坏点清单 | 研究记录 + 最小可编译 demo（managed 打开下 读写/快照/恢复 往返测试） | 纯研究——无代码风险 |
| **S1 双轨记账** | 存储层 ts 源 + 写路径并行记录 ts（字节记账不变——复制不受影响）——ts 与提交原子性验证 | store 全包测试绿 + 慢写直方图无退化（阶段 0 遥测对照） | 开关关闭即回字节记账 |
| **S2 复制切换** | backlog/排水/PSYNC/ACK 迁移 ts 记账；`StartsAtCommandBoundary` → ts 整数比较；从侧按 ts 确认 | 现有 4 守卫重写绿 + 新增 ts 单调/重放守卫 + **dw A/B ≤1/15**（§7 协议） | 开关回字节记账（双轨并存） |
| **S3 快照全量** | FULLRESYNC = 引擎快照（at ts）+ 排水 [ts, now)——snapshotMu 锁绑定退役 | FULLRESYNC 守卫 + 兼容三套 + tier-A + `--full` 1 次 | 保留 RDB 路径（开关） |

> **实际实施路径修正（2026-09-03——§9 裁决后 A 方向）**：上表为原始计划——§9 阻断
> （managed 无冲突检测 vs RMW）后 S1 改为 **S1-A1 应用层 key 锁层**（补差 + 覆盖审计——
> §10 附 3——key 锁接管 RMW 原子性）+ **S1-A2 引擎切换**（§10 附 5——tsSource + commitTS +
> discard-ts 三层——已验证全绿）——原 S1 的"双轨并行字节记账"未实施（A 方向：直接切换、
> 字节记账由开关回退）——S2/S3 行范围维持。

## 5. 风险与回滚

- **badger managed-mode 深度**：显式 ts 下 oracle/MVCC 语义（读 ts 分配、提交 ts 顺序、
  版本回收、备份一致性）为文档级模式——S0 必须定案后才动代码；坏点即停（回滚点：S0 后）。
- **迁移期数据完整性**：S1-S2 双轨并存——需一致性校验（ts 段 vs 字节段的映射核验——
  每命令 ts 段长 == serializeCommand 字节长的换算表）——防双轨漂移。
- **性能**：ts 源（managed 显式分配）与批量写的 ts 段开销——S1 用阶段 0 遥测
  （store_write_slow_*）对照——退化即停。
- **兼容**：PSYNC/CONTINUE 的 ts 语义改变——兼容套件（py/node/cli）+ RESP 形状守卫覆盖。
- **回滚总则**：每阶段独立开关（配置化）——S2/S3 均有字节记账回退路径——最大回滚损失
  为单阶段。

## 6. 验证协议

- **A/B**：沿用 `1c-complete-fix-design.md` §7（从侧 LLen 探针 + dw `-count=15` × 2 批——
  门槛 ≤1/15 vs 30s 基线 2/15；纯对照不回归）。
- **守卫**：现有停滞/冻结 4 守卫（ts 语义适配）+ 新增（ts 单调、重放无重叠、全量快照
  一致性、RDB-vs-ts 双轨校验）。
- **回归套件**：`internal/replication` + `internal/store` 远程 `-race -short` 全包 +
  兼容三套 + tier-A PR-gate。
- **命令**：`bash scripts/remote-test.sh -race -short ./internal/store/... ./internal/replication/...`；
  dw A/B：`bash scripts/remote-test.sh -race -timeout 1800s -run TestRegressionDuplicateWindowMeasurement ./cmd/integration/regressions/ -count=15`。

## 7. 状态与决策点

- **状态**：S0 引擎研究 ✅（§8）→ S1-A1 应用层 key 锁层 ✅（§10 附 3——补差 + 覆盖审计
  双里程碑）→ **S1-A2 引擎切换 ✅（§10 附 5——OpenManaged + tsSource + commitTS——store/
  replication/server 全绿 + §1c 守卫三件套 + lint 0）** → **S2 复制切换**（落点调查 + 蓝图
  已入册 §10 附 6——实施未开始）→ S3 快照全量（未启动）。
- **决策点**：① S2 启动前的小步前置——commit-ts 回传打通（§10 附 6 观察 1——commitTS
  暴露本次提交 ts → PropagateCommand 标注——需单独验证）；② 每阶段完成后的门槛未过时
  的处置（回滚 vs 追加调参——按 §5 回滚总则）；③ S2 的开关配置化（字节记账回退路径）。
- **预期结局**：S2 完成后误判重连自愈化——丢失链断（即使读干扰误判仍在）；S3 后
  snapshotMu 锁绑定退役——FULLRESYNC 无应用层锁。S1-A2 已实证 managed mode 可行
  （坏点全部绕行——discard-ts 三层 + key 锁接管）——A4 路线成立继续推进。

## 8. S0 引擎研究结论（2026-09-03——go doc + 最小 demo 实证）

**语义定案**：
- **managed = DB 级模式**——`badger.OpenManaged(opts)` 专用构造函数（**非 Options 字段**）；
  at-ts API（`NewTransactionAt`/`CommitAt`/`SetEntryAt`）仅 managed DB 可用——非 managed 上
  直接 panic（`managedDB=false`——`managed_db.go`）。`DB.Update` 不可用于 managed、
  `DB.View` 假定读 ts（go doc 契约）。
- **实证（demo——用后即清）**：managed 写往返 OK（`NewTransactionAt(rs)`+`Set`+`CommitAt(cs)`）；
  **read-at-ts 版本视图精确**（@3 全空/@4 见 ts4/@6 全见——点对点视图成立）；重开恢复 OK
  （ts 写持久化完好）。

**坏点清单**：
1. **`DB.Backup`/`NewStream` 在 managed 模式 panic**（"This API can not be called in managed
   mode"——backup.go→NewStream）——**D5 的 backup 快照路径被 managed 封死**。
2. **乱序 CommitAt 被接受**（A@ts5 后 B@ts4 均 err=nil——oracle 不拒、无 API 保证）——
   提交 ts 序**必须由调用方保证**——D1 的 ts 源须与提交序严格一致（写路径串行分配或
   批内预分配），否则从侧重放乱序（非交换命令发散——A4 自身引入新发散源）。
3. 冲突重试在 managed 下的行为**未实证**（`DetectConflicts` 字段存在——S1 需补测）。
4. **managed 模式无自动冲突检测（S1 设计探针 2026-09-03 实证）**：同 readTs 重叠写
   （同 key）双提交均 err=nil——last-wins——无 ErrConflict——badger 乐观冲突检测在
   手动 commit-ts 路径被绕过（即便 `DetectConflicts=true` 默认开启）。**推论**：
   retryUpdate 的乐观并发模式（read-modify-write 命令 INCR/GETSET/... 依赖冲突重试
   防 lost-update）在 managed 下**失去保护**——迁移需自带并发控制（见 §9 S1 阻断）。

**可行性裁决：部分可行——D1-D4 基石成立，D5 需替代路径**
- managed 写 + read-at-ts + 恢复**全部实证可用**——引擎序列记账的存储层基础**可行**（S1-S2 路线成立）。
- **D5 降级**：FULLRESYNC 快照**不用 backup**——改用现有 RDB-at-ts（GenerateRDB 机制在
  managed 视图下按 ts 扫描）或维持 snapshotMu+RDB 组合（D5 从"必需"降为"可选优化"——
  不影响 S1-S2 的丢失链断裂主目标）。
- **D1 设计约束**：ts 源须串行分配（提交序 == ts 序）——写路径在现有 snapshotMu 临界区
  内取 ts（该临界区已覆盖 commit——见 §1c 调查链）——天然满足序约束。
- S0 未发现不可绕坏点 → **A4 继续（S1 立项可启动）**。

## 9. S1 设计阻断：managed 无冲突检测 vs read-modify-write（2026-09-03）

**S1 设计阶段探针**（写/读路径清单 + managed 行为实证）发现 D1（引擎 managed 迁移）的
**根本阻断**：

- **事实**：① managed 模式（手动 commit-ts）**无自动冲突检测**（§8 坏点 #4——同 readTs
  重叠写双提交 last-wins）；② 服务器无全局写串行器（executeCommand 走各连接 goroutine）；
  ③ store 写路径为乐观并发（`retryUpdate`——ErrConflict → 退避重跑——read-modify-write
  命令 INCR/GETSET/SETNX/... 靠冲突重试防 lost-update）。
- **推论**：直接切 OpenManaged + retryUpdate CommitAt 化后，read-modify-write 的乐观保护
  **失效**——重叠写静默 last-wins（确定性丢更新——比 §1c 残留更严重的正确性回归）。
- **候选出路**（需用户裁决——成本/风险差异大）：
  - **A. 自带并发控制层**：store 级写互斥或读集-版本校验（mini-MVCC）——保留并发写——
    设计量最大（S1 扩展——触碰每条 read-modify-write 语义）。
  - **B. 写尝试全串行化**：ts 分配 + fn + CommitAt 置于 store 级写互斥——read-modify-write
    确定性有序——**不同 key 的并发写也串行**——吞吐形态变化（需压测确认可接受）。
  - **C. S1 暂不切引擎**：非 managed 下用户态 ts 源 + 并行记录（双轨——字节记账 + 冲突
    检测原样保留——复制零影响）——引擎 ts 切换推迟（managed 并发控制另行设计）。

**用户裁决（2026-09-03）：选 A——应用层 key 锁先行（kvrocks 式）**。kvrocks 对照查证
（`src/common/lock_manager.h`）确认：kvrocks 从不依赖引擎冲突检测——RocksDB 默认盲写——
读-改-写命令在**应用层按 key 加锁**（哈希分片互斥锁池 `LockManager` + RAII `LockGuard` +
多 key 排序取锁防死锁）——引擎层无需关心并发。BoltDB 切 managed 前须补付同样的账。
C（暂不切引擎）降为后备（若 A 实施中发现不可绕障碍）。详见 §10 S1-A 设计。

## 10. S1-A 设计：应用层 key 锁层（kvrocks 式——managed 切换前置）

**目标**：切 OpenManaged 前，为读-改-写（RMW）命令提供应用层互斥——managed 模式禁用
badger 冲突检测后，RMW 命令不丢更新（§9 阻断的解除）。

**参考**：kvrocks `LockManager`（src/common/lock_manager.h——实证）——哈希分片互斥锁池
（2^N 把锁）+ RAII `LockGuard` + 多 key `MultiGet` **排序取锁防死锁**（同 key 不去重不
重复锁——不同顺序的获取者按哈希序排队）——引擎层盲写、并发全在应用层。

**BoltDB 适配设计**：
1. **Store 级 KeyLockManager**（Go）：`sync.Mutex` 分片池（N=2^8？——可配置）——按 key
   哈希取锁——`Lock(keys...)`/`Unlock`——排序获取（防死锁——同 kvrocks）。
2. **锁覆盖范围 = RMW 命令的读写 key 集**：仅"写值依赖读值"的命令需锁（INCR/DECR/INCRBY
   族、GETSET/GETDEL、APPEND、SETRANGE、LPUSH/RPOP 等 list 族、SADD 依赖成员集的去重
   语义、ZADD/ZINCRBY、HSET 的 hash、流/XADD、LINSERT...——实施时按分类枚举定稿）；
   **盲写命令（SET 类——写值与读无关）不需要锁**——并发 last-wins 即正确 Redis 语义。
3. **集成点**：RMW 命令在 `retryUpdate` 调用前取 key 锁、提交后释放（命令层显式取锁——
   retryUpdate 保持透明）——过渡期与 badger 乐观重试**双保险并存**（字节记账不动——
   现有测试全绿 = 无行为回归的证明）。
4. **阶段切分**：S1-A1 锁层落地（零行为变化——纯并发控制补充——store 全绿验证）→
   S1-A2 切 OpenManaged + ts 源（§8 坏点 #2 约束：临界区串行分配）+ 写路径 CommitAt 化
   （key 锁接管 RMW 并发——冲突检测退役）→ S1-A3 读路径核对（View 假定读 ts——121 处
   不动——P2 实证）→ 验证（§6 协议 + 慢写遥测对照）。
5. **回滚**：S1-A1 独立提交（纯增量——可随时撤）；S1-A2 前保留 git 基线（回字节记账 =
   撤 OpenManaged 单点）。

### §10 附：RMW 覆盖清单（2026-09-03——store 279 导出方法分类）

**A. 值 RMW（锁必需——写值依赖读值）**：INCR/DECR/INCRBY/DECRBY/INCRBYFLOAT、GETSET、
APPEND、SETRANGE、SETBIT/BITFIELD/BITOP；list 族 LPUSH/RPUSH/LPUSHX/RPUSHX/LPOP/RPOP/
LREM/LSET/LTRIM/LINSERT/LMOVE/LMPop/BRPOPLPUSH/BLMOVE + 阻塞 B* 变体；set 族 SADD/SREM/
SPOP/SPOPN/SMOVE/SDIFFSTORE/SINTERSTORE/SUNIONSTORE；zset 族 ZADD/ZINCRBY/ZREM/
ZREMRANGEBY*/ZPOPMIN/ZPOPMAX/ZMPOP/ZDIFFSTORE/ZINTERSTORE/ZUNIONSTORE/ZSetDel；
hash 族 HSET/HMSET/HSETNX/HINCRBY/HINCRBYFLOAT/HDEL；流 XADD/XDEL/XTRIM/XSETID/XACK/
XNACK/XCLAIM/XAUTOCLAIM/XGROUP*；Geo GEOADD/GEODEL/GEOSEARCHSTORE；TS*（TSAdd/
TSIncrBy/TSDel/TSRule）；JSON*（JSONSet/Del/ArrAppend/NumIncrBy/NumMultBy/Clear）；
PFADD/PFMERGE；MSETNX；RENAME/RENAMENX。

**B. key 生命周期/类型检查（锁必需——存在性/类型依赖）**：DEL/DelString、EXPIRE/
EXPIREAT/PEXPIRE/PEXPIREAT/PERSIST；SET 族（SET/SETNX/GETSET/SETEX/PSETEX）的类型检查
（写前读 type-key——并发类型变更竞态需锁——SETNX 的存在性检查同理）。

**C. 盲写（无需锁——并发 last-wins 即正确 Redis 语义）**：SET/SetWithTTL/SETEX/PSETEX/
SetStringBatch/MSet/Restore——仅当 B 类类型检查的竞态风险经裁决可接受（建议过渡期
SET 类也取锁——与 badger 冲突检测双保险——代价小、S1-A2 后统一按清单收窄）。

**D. 只读/工具（不在覆盖内）**：GET/GETRANGE/MGET/EXISTS/TYPE/STRLEN/LLEN/LRANGE/LINDEX/
SCARD/SMEMBERS/SISMEMBER/ZSCORE/ZRANGE/ZCARD/HGETALL/HLEN/XRANGE/XLEN/KEYS/SCAN/
OBJECT*/DUMP + 内部（SNAPSHOTMU*/SAVE*/LOAD*/CLEARALLDATA/FLUSHDB/CLOSE/CHECK/...）。
FLUSHDB 全库清与写并发的互斥为独立问题（需全库写锁——不在 key 锁层——S1-A2 前裁决）。

**实现落点**：清单驱动锁注册表（命令名 → key 参数位映射——server 分发层按命令元数据
取锁——避免逐个命令方法埋锁——见 §10 设计点 3 的修订）。

### §10 附 2：既有锁层审计（2026-09-03——§10 设计假设的纠正）

**重大发现**：store **已有** `KeyLockManager`（`keylock.go`——`sync.RWMutex` 256 分片池——
`NewKeyLockManager(256)` + `keyLockMgr` 字段 define.go:85——"Key-level locking for atomic
operations"）——**非绿地**。§10 的绿地假设错误——设计改为**既有层审计 + 补差**。

**既有覆盖（6 文件——36 处引用）**：string.go（INCR 族/INCRBYFLOAT/APPEND/GETSET...）、
hash.go、linsert.go/list_types.go/lpush_rpop.go/ltrim.go（list 族 RMW）——模式 =
方法级 `s.keyLockMgr.Lock(key)` + `defer Unlock` 包住 retryUpdate。

**覆盖 gap（审计确认——A/B 清单命令在以下文件均无锁）**：set.go（SADD/SREM/SPOP/SMOVE/
*STORE）、zadd_zrem.go/zrange.go/zinter_store.go（ZADD/ZINCRBY/ZREM/ZPOP*/Z*STORE）、
rename.go（RENAME/RENAMENX）、del.go（DEL/EXPIRE/PERSIST 族）、hyperloglog.go
（PFADD/PFMERGE）、xtrim.go + stream（XADD/XDEL/XTRIM/XCLAIM/XACK/XGROUP*）、geo/TS/JSON
 变体、BITFIELD/SETBIT、MSETNX——（按 §10 附清单 A+B 全量补差）。

**修订后的 S1-A1 路线**：① 补差实施 = 按既有模式给 gap 命令方法加锁（方法级 wrap——
逐方法编辑——~10+ 文件）→ ② store 全包绿（零行为回归证明）→ ③ S1-A2 切引擎（key 锁
接管并发——冲突检测退役——§8 坏点 #4 解除验证：并发 INCR 原子性新测试）。

### §10 附 3：S1-A1 实施状态（2026-09-03——里程碑验证）

**补差完成**：审计 gap 清单全部命令组已加锁（14 个增量提交——~55 个 RMW/生命周期方法
按既有模式 wrap——单 key `Lock`/多 key `LockMulti` 排序获取）——覆盖：DEL/DelString、
EXPIRE/EXPIREAT/PEXPIRE/PEXPIREAT/PERSIST（纯委托的 ExpireAt/PExpireAt 不重锁）、
SET 族（SetWithTTL 为 SetEX/PSETEX 委托落点）、SetNX、MSetNX、set 族（SAdd/SRem/SPop/
SPopN/SMove + *STORE）、zset 族（ZAdd/ZAddWithOptions/ZRem/ZSetDel/ZRemRange* +
Z*STORE）、hll（PFAdd/PFMerge）、RENAME/RENAMENX、流（XAdd/XDel/XTrim/XSetID/XAck/
XClaim/XAutoClaim/XGroup*）、geo（GeoAddWithOptions/GeoRemove/GeoSearchStore）、TS
（TSAdd/TSDel/TSAddRule——TSIncrBy 委托 TSAdd 不重锁）、JSON（JSONSet/JSONDel/
JSONArrAppend/JSONNumIncrBy/JSONNumMultBy/JSONClear）、bit（SetBit/BitField/BitOp）。

**两处自死锁发现即修（委托模式教训）**：RenameNX→Rename、TSIncrBy→TSAdd——方法内委托
另一已加锁方法时不得自持锁（RWMutex 不可重入）——修复为不重锁 + 注释注明（读段竞态由
过渡期 badger 冲突检测覆盖）。

**里程碑验证**：store 全包远程 -race 绿（多轮 ~51-54s）+ replication 跨包绿（23.8s——
FULLRESYNC 恢复路径调已加锁的 XGroupRestore/XSetID 无回归）+ golangci-lint 0 issues +
写路径 bench ok。**慢写直方图对照**：key 锁为每次 RMW 单次互斥操作（~ns 级——分片池——
仅同 key 并发写有争用——即意图的串行化）——不同 key 写负载无退化预期；正式前后基准
A/B 列为 S1-A2 前置可选项。**推送**：18 提交待推（github SSH 网络故障期间本地积累——
恢复后 `git push origin main`）。

### §10 附 4：S1-A2 实施蓝图（2026-09-03——代码级落点调查 + 设计定案）

**范围边界**：S1-A2 = **引擎地基切换**（store 走 managed-mode + 全写路径 ts 标记提交）——
复制层字节 offset/backlog **不改**（命令流语义不变——现有套件必须全绿）；ts↔offset 映射
为 S2 的后续范围（§4）。

**落点调查结论**（代码锚点）：
- Open 站点：`define.go:490`（`badger.Open(opts)` → managed 专用构造 + ts 源初始化）。
- 写路径 chokepoint：`retryUpdate`（set.go:23——背压预检 + 信号量 + 重试循环 + 内部
  `s.db.Update(fn)` 于 set.go:59——29 文件 ~100+ 调用者——全部命令方法已由 S1-A1 加 key 锁）。
- 直接 `db.Update` 调用者：define.go:429/572/610/659/707/959（复制状态保存——
  SaveReplIDLocked/SaveMasterReplOffsetLocked/SaveBacklogLocked 族——注释明示"在 snapshotMu
  读锁保护下执行"）。
- snapshotMu：store 暴露包装（define.go:948-970——`SnapshotMuRLock` 等）——server
  processRequest 持读锁跨 commit→PropagateCommand（Issue #3 线性绑定）——**retryUpdate
  刻意不嵌套 RLock**（嵌套在 FULLRESYNC 写者排队时会死锁——set.go:23 注释）。
- **坏点 #1 实际不适用**：全库无 badger 原生 `Backup(`/`NewStream`/`WriteBatch` 调用
  （备份走自有 dump/RDB 格式——dump_restore.go + backup manager）——D5 快照路径无需降级。

**设计定案**：
1. **ts 源**：互斥保护的单调 uint64 计数器（`tsSource`——S0 坏点 #2 的乱序 CommitAt 由
   源的串行唯一分配杜绝）——重启水位：启动时扫描当前最大 ts + 1（或持久化水位键——
   与 S0 demo 的重开恢复实证一致）。分配点 = 每次提交尝试内（retryUpdate 的 CommitAt
   前 + 直接 Update 调用者的各自临界区）——因全部写路径均在 processRequest 的 snapshotMu
   读锁临界区/恢复期写锁内执行，满足"临界区内串行分配"；ts 空洞（失败尝试消耗）容忍
   （读-at-ts 语义只依赖 ≤N 前缀完整，非连续）。
2. **CommitAt 转化**：retryUpdate（set.go:59）`s.db.Update(fn)` →
   `s.db.CommitAt(tsSource.Next(), fn)`——**零签名 churn**（ts 自分配——~100 调用者不改）；
   直接 Update 调用者（define.go:429-959）同样 CommitAt 化。冲突重试分支（ErrConflict）
   在 managed 下退役（key 锁已接管同 key 串行化——循环保留以覆盖 L0/瞬态错误）。
3. **OpenManaged 切换**：define.go:490 换 managed 构造 + ts 源初始化（S0 demo 实证写往返/
   读-at-ts 视图/重开恢复 OK）。
4. **读侧**：121 处 `db.View` 不动（S0 实证 managed 下 View 照常工作）。
5. **验证协议**：store 全包远程 -race + replication 跨包（字节 offset 语义不变——
   FULLRESYNC/PSYNC/RDB 套件全绿）+ 回归守卫（§1c 三件套）+ **新增并发 INCR 原子性测试**
   （坏点 #4 解除验证——仅 key 锁保护下的原子性）+ dw A/B 门槛 ≤1/15 + lint。
6. **回滚**：切换提交与 S1-A1 可分——git revert 单提交可退。
7. **风险注记**：① ts 空洞/重启水位的边界用例需补测；② managed 下写吞吐/压实行为与
   Open 模式的差异（INFO l0_*/slow_* 遥测对照——阶段 0 字段可用）；③ CommitAt 失败重试
   的 ts 消耗语义（空洞）须文档化。

### §10 附 5：S1-A2 实施状态（2026-09-03——切换落地 + 验证全绿 ✅）

**切换落地**：OpenManaged（define.go:490——managed 为 options 开关：`OpenManaged` =
`managedTxns=true` + `Open`）+ tsSource 接线（struct 字段 + 构造器 `MaxVersion()+1`
水位 Init）+ `commitTS` chokepoint（`NewTransactionAt(MaxUint64, true)` 最新快照读 +
fn 写体 + `CommitAt(ts, nil)` 同步提交——nil 回调 = 同步 Commit 错误直返）——全库
db.Update 零残留（retryUpdate set.go:59 + define.go 6 直写站点 + cluster 3 站点经
`RunWriteLocked` 转 commitTS——穷尽复检）。测试代码同步（8 处裸 Update + gc_test
helper 的 OpenManaged 接线）。

**discard-ts 必需（发现 + 三层修复）**：managed 模式无自动版本回收——不推进则 MVCC
版本累积 → 写删量级压实停滞（60000 写 + 48000 删规模挂起实证——gc_test 同因）。
三层推进设计（badger 内部栈捕获逐步钉死——值级实证）：
1. **基础推进**：commitTS 提交后 `SetDiscardTs(ts)`——scale 探针 16.7s ✓ +
   TestRunValueLogGC 21.1s ✓（原挂起测试已过）。
2. **有序完成水位**（tsSource Begin/End/AdvanceDiscard——仅推进连续完成前缀——防止
   discard-ts 越过 in-flight 提交的 ts）——专项测试绿。
3. **pair 原子对**（discardMu 串行化 AdvanceDiscard+SetDiscardTs——单调守卫与 oracle
   实际推进间窗口的并发低值后落回退实证：CLEANUP-ASSERT discardTs=1408<lastCleanupTs
   =1413 / 1154<1158——badger 补丁副本打栈 + 值级插桩定位——txn.go:211 `discardTs >=
   lastCleanupTs`）——**根因修复点**。

**冲突测试适配**：managed 下 badger 冲突检测退役——deterministicConflictWrite（raw
retryUpdate 无 key 锁）并发写丢更新（got 1/15 vs want 10/50——机制过时）——helper 加
key 锁（S1-A1 语义：RMW 原子性由 key 锁接管）→ 确定性无丢失——注释更新。

**验证全绿（本提交前）**：vet ✓ + store 全包 -race 47.7s ✓ + replication 跨包 22.1s ✓
+ §1c 回归守卫三件套 ✓（DuplicateWindow 36.4s + SnapshotFullresyncOffset/PsyncReconnect
NoLoss 66.5s）+ golangci-lint 0 issues。调试插桩（badger 补丁副本 + go.mod replace +
探针）已用后即清。

### §10 附 6：S2 复制切换蓝图（2026-09-03——落点调查 + 设计定案方向）

> S1-A2（引擎 ts 记账）完成后，S2 = 复制层从字节 offset 记账切换到 ts 记账。本附记
> 录落点调查（代码锚点）与设计定案方向——实施前的前置调查（S2 为复制层最大改动面——
> 复制语义改变——兼容面广）。

**落点调查（代码锚点）**：
- **主侧写路径**：`processRequest`（snapshotMu RLock——commit→PropagateCommand 线性
  绑定）→ `ReplicationManager.PropagateCommand`（replication.go:371）→
  `serializeCommand(cmd)` + `backlog.Append(cmdBytes)`（replication.go:383-388——返回
  byte-offset——backlog 唯一入点）。
- **backlog**：`ReplicationBacklog`（backlog.go:12——Append/GetRange/GetCurrentOffset/
  SetOffset + `StartsAtCommandBoundary` backlog.go:152）；`BacklogWAL`
  （backlog_wal.go:34——WAL 持久化——Append(offset, cmdBytes)/Replay/Truncate——重开
  恢复的 offset 锚点）。
- **排水**：`GetRange(startOffset, endOffset)`（backlog.go:65）+ `SendBacklogData`
  （psync.go:112——主→从字节流切片）。
- **PSYNC**：`HandlePSync(replId, offset)`（psync.go:21——offset 定 FULLRESYNC vs
  CONTINUE；psync.go:52-56 的 `StartsAtCommandBoundary` 边界校验——纵深防御）。
- **从侧确认**：`SlaveReconnector`（reconnect.go——周期 GETACK/ACK——reconnect.go:
  358-418——masterWater/offset 语义——从侧按 offset 确认）。

**关键观察（蓝图定案输入）**：
1. **commit-ts 未回传**：store 提交（commitTS）与 `PropagateCommand` 同处 snapshotMu
   RLock 临界区——但提交 ts 当前不暴露给调用方——S2 的 ts 标注需打通：commitTS 返回
   本次提交 ts（或 processRequest 捕获 tsSource 水位）→ PropagateCommand(ts, cmd)。
2. **B2 排水进度判据被 S2 自然覆盖**：从侧按 ts 确认后——停滞检测的"排水进度"直接以
   ts 差度量（主侧已传播 ts vs 从侧确认 ts）——1c-complete-fix-design 的 B2 候选
   （停滞检测改测应用进度）不再需要独立事件级探针。
3. **边界天然化**：backlog 条目从"字节段 + 边界扫描"（StartsAtCommandBoundary）变为
   "ts 键条目"——ts 整数比较即边界——psync.go:52-56 的纵深防御简化为整数比较。
4. **双轨一致性**：迁移期需 ts↔byte 映射核验（每命令一条传播 = 一个 ts——ts 段内
   命令字节长 == serializeCommand 输出——换算表核验防漂移——§5 风险注记）。

**设计定案方向**：backlog entry = (ts, cmdBytes)——Append 返回 ts；GetRange(tsStart)
  排水；ACK/GETACK 载 ts；FULLRESYNC 参数 offset→ts（RDB 快照 at ts + 排水 [ts, now) 属
  S3——S2 保持 RDB + ts-排水混合过渡）；配置化开关保留字节记账回退（双轨并存——最大回滚
  损失单阶段）。

**范围/风险/验证**：改动面 = replication.go/backlog.go/backlog_wal.go/psync.go/
  reconnect.go + server 层复制命令 ts 语义（replication_helper.go/handler_dispatch.go）；
  验证门槛 = 现有 4 守卫重写绿 + 新增 ts 单调/重放守卫 + dw A/B ≤1/15（§7 协议）+ 兼容
  三套 + RESP 形状（§6）；风险最高项 = 复制语义改变面（兼容套件全覆盖）+ 双轨一致性
  （换算表核验）。**实施须先补 commit-ts 回传（观察 1）的小步改造并单独验证**。

**观察 1 深化（2026-09-03——commit-ts 回传的设计定案分析）**：链路已实证：processRequest
（handler_core.go:710——RLock 区 738-739 跨 execute→propagate）→ executeCommand
（handler_dispatch.go:50 分发）→ 命令方法 → store 方法（~100 方法无 ctx 参数）→
retryUpdate → commitTS（ts 深埋于此——同 goroutine）。每命令 1:1:1（命令↔提交↔传播）。
**每命令 ts 关联机制评估**：
1. **store 方法返回 ts**——写方法族签名全改（~50+）——NO。
2. **单字段 last-commit 捕获**——并发 RLock 持有者下竞态实证（A-commit-6 → B-commit-7 →
   A-propagate 读到 7——错误/重复 ts——backlog ts 键碰撞）——NO。
3. **预分配 + ts 流穿执行链**（processRequest 预分配 → executeCommand → 命令方法 →
   store 方法——需 ctx/签名穿透全链）——API 面大——待裁。
4. **goroutine 局部捕获**——Go 无原生 goroutine-local；runtime-gid hack 的写路径成本
   （C5 敏感）——NO。
**推荐**：ctx 流穿（Go 标准请求上下文——processRequest 建每请求 ts 槽 → ctx 携带穿透
  分发/命令/store 方法链 → commitTS 消费）——代价 = 写方法族 ctx 参数机械性增补（面大
  但机械——可分文件增量）——或备选：提交-传播对串行化（写吞吐成本——C5 敏感）。实施
  前需裁 ctx-流穿 vs 串行化的吞吐权衡。

**D-定案（2026-09-03——用户裁决 = kvrocks 式 log-in-commit）**：kvrocks 调研实证：其记账
单位 = RocksDB SequenceNumber（非字节 offset）；每命令 log-data（WriteBatchLogData——
命令参数）与数据变更**同一 WriteBatch** 写入（redis_db.cc——单一批 = 单一 seq——命令与
提交天然同序——**零分发侧打标**）；传播 = `GetWALIter(next_repl_seq)` WAL 回读重放
（FeedSlaveThread::loop——replication.cc:178——`batch.sequence != curr_seq` 离散检测 +
`max_replication_lag_` 守卫）；从侧 ACK 带最大 seq；log-data 构造点 = **76 处**
（storage/types 的 per-命令函数级——等价 bolt 的 store 方法 fn 体级——无签名破坏）。
**bolt 落点定案**：传播日志键与数据变更同 commitTS 事务写入（同 ts = 天然绑定——
无竞态、无 ctx 流穿、无串行化吞吐代价）——复制层按日志键 ts 排水。待定设计件：
① 日志键方案（ts 序键——如前缀 + ts 大端——读侧前缀扫描）；② 日志值 = 传播规范形式
（对齐现有 processRequest 的 normalize——EXPIRE→PEXPIREAT 族）；③ 成功条件日志
（失败回复不入日志——防 slave apply 错误/FULLRESYNC thrash——754 注释语义）；④ 保留/
回收（日志键增长——backlog 保留等价）；⑤ 实施顺序：commitTS 级日志支持 + 单命令族
试点 → 扩展 → 复制层读侧接 backlog/排水（S2 主体）。**实施进度（2026-09-03）**：
commitTS 级支持 + 单命令族试点 ✅（`bd0c854`——REPLLOG_+tsBE 同批日志键 + 同 ts 绑定
测试）→ string 族扩展 ✅（`6fd372e`——12 写站点标识性负载——wrapper 委托覆盖）——
**C5 核验（2026-09-03——推翻 6fd372e 初测 +30-37%）：同条件紧邻 A/B 无检测差异
（D-on 417µs vs pre-D 438µs——~5% 噪声内——初测为跨时机器漂移伪影——~2.7x 批次差）——
D 写路径开销未可观测**。


### §10 附 7：S2 读侧架构定案（2026-09-03——kvrocks WAL 回读式读侧的设计深化）

> 范围：S2 复制切换的**读侧**（backlog/PSYNC/ACK 的 ts 化——D 日志键的消费者侧）。
> 写侧（D log-in-commit）已落地（附 6 实施进度——`bd0c854`/`6fd372e`）。本文为架构
> 定案（设计文档——实施待启动授权）。

**当前读侧机制映射（字节记账——实证）**：
- 传播：processRequest（RLock 区）→ PropagateCommand（replication.go:371——RLock 复制
  slaves → `serializeCommand(cmd)` → `backlog.Append(cmdBytes)` 返回**字节 offset** →
  WAL.Append(cmdOffset, cmdBytes) 持久化 backlog → maybeTruncateBacklogWAL）。
- PSYNC：HandlePSync(replId, offset)（psync.go:21——offset 请求 → 边界校验
  `offset ∈ [backlogStart, currentOffset]` + `StartsAtCommandBoundary`（backlog.go:152——
  字节↔命令边界映射）→ 命中 = SendBacklogData 增量续传；未命中/重启空 backlog = 降级
  FULLRESYNC）。
- ACK：REPLCONF GETACK * / ACK（reconnect.go:431——从侧上报 masterOffset →
  `masterWater`——主侧排水进度判据的字节确认）。
- FULLRESYNC：写锁跨 snapshotOffset 捕获 + GenerateRDB + 发送（replication_handler.go
  40-60——RDB 快照 + 1MB backlog 排水）。

**S2 目标架构（ts 记账——kvrocks WAL 回读式）**：
- D 日志键（REPLLOG_+tsBE——应用级 WAL——ts 序！）= 命令流的**天然 ts 序源**——读侧的
  增量续传源 = 日志键前缀扫描（kvrocks 的 GetWALIter(next_repl_seq) 模拟——从 last-fed-ts
  起扫）。
- 记账单位迁移：字节 offset → **ts**——backlog 条目（或等效）的推进水位 = ts 水位；
  ACK 确认 = 从侧已应用的最大 ts；PSYNC 请求 = (replId, ts)（边界校验变 ts 整数比较——
  StartsAtCommandBoundary 的字节映射退役）。
- 保留/回收（④）：日志键按"主侧已全部确认水位"推进删除（badger 的 vlog 压实自然回收）——
  或过渡期配置化上限。

**架构决策点（定案候选 + 推荐）**：
- **D1 读侧源形态**：(a) backlog 保留 + ts 侧信道（backlog 条目 N ↔ ts 映射——并发 RLock
  下同步打标竞态（附 6 观察 1——单字段捕获证伪）——需 per-条目 ts 携带——backlog 条目
  结构改 (offset, cmd) → (offset, ts, cmd)——ts 源仍困于竞态——**否决**）；
  (b) **日志键为源（推荐——kvrocks 式）**：读侧增量续传直接前缀扫描日志键（ts 序——
  天然单调——零同步打标）——backlog/WAL 字节记账退役或降为兼容影子；
  (c) 混合（影子双写——过渡期字节记账保留 + 日志键并行——兼容性最稳——成本 = 双写）。
- **D2 从侧确认单位**：字节 masterWater → **ts 水位**（从侧按日志键 ts 确认——GETACK/
  ACK 的语义改为 ts——排水进度判据（B2——附 6 观察 2 自然覆盖）改测 ts 推进）。
- **D3 PSYNC 语义**：(replId, ts) 请求——边界校验 = ts ∈ [logStart-ts, current-ts] 整数
  比较——StartsAtCommandBoundary 字节映射退役（附 6 观察 3——边界天然化）。
- **D4 日志值形式（②——规格随本定案冻结）**：全重放 RESP 数组（含值参数）——SET 族
  TTL 绝对化（PXAT 绝对毫秒——对齐 processRequest 的 EXPIRE→PEXPIREAT 规范化原则——
  消除相对 TTL 的传播滞后漂移）——成功写才记（附 6 待定件③——fn 成功条件已实现）。
  部署与读侧切换同步（全值入日志 = 2x vlog 写放大——消费者落地前不部署）。
- **D5 保留/回收（④）**：日志键删除水位 = min(全部从侧确认 ts)——删除旧日志键释放
  vlog——过渡期配置上限兜底（max-log-ts-age）——backlog 保留等价语义。

**实施分级（读侧切换——每级可回滚）**：
1. **影子双写 + 读侧观测**（D1c——最稳起步）：PropagateCommand 旁路日志键双写（string
   族已具备——其余族补 D 覆盖——候选 1）+ 读侧探针（按 ts 扫描日志键回放验证与 backlog
   等价——事件级比对）。
2. **PSYNC/ACK ts 语义**（D2/D3）：从侧确认改 ts——主侧排水进度判据改 ts 推进——字节
   记账保留为影子（换算表核验双轨一致——附 6 双轨一致性）。
3. **backlog 退役**（D1b——kvrocks 式）：增量续传源切日志键——backlog/WAL 字节记账删除
   （配置化开关保留回滚——字节记账+ts 记账双轨切换）。
4. **D4 部署**（全值重放形式 + 2x vlog 写放大——与读侧切换同步）+ **D5 保留**上线。

**验证门槛**：现有 4 守卫重写绿（ts 语义）+ 新增 ts 单调守卫（backlog/日志键 ts 序——
并发无倒挂）+ ts 重放守卫（日志键回放 == 字节 backlog 回放事件级等价）+ dw A/B ≤1/15
（§7 协议）+ 兼容三套 + RESP 形状。回滚 = 配置化开关切回字节记账（双轨影子已就位——
无数据迁移）。风险最高项 = 复制语义改变面（兼容套件全覆盖）+ 双轨一致性（换算表核验）。

### 分级-2 落点深化（2026-09-04——代码级映射——D2/D3 具体改造面）

- **PSYNC 侧（psync.go HandlePSync + reconnect.go sendPSYNC）**——现 (replId, 字节
  offset) 三决策点：① CONTINUE 范围 = offset ∈ [backlogStart, currentOffset]（含空
  backlog 重启特例）→ ts 化 = ts ∈ [logStartTS, currentTS]（REPLLOG_ 前缀扫描键界——
  空 = 无日志键，特例自然消解）；② StartsAtCommandBoundary(offset) 字节边界校验（防
  K:HASH:47 类误帧降级 FULLRESYNC）→ ts 化退役（每 ts 即命令边界——整数比较）；
  ③ FULLRESYNC 应答 Offset = currentOffset → currentTS。slave 侧 resume = lastOffset
  （sendPSYNC 发送）→ lastAppliedTS（CONTIUE 后维持 + 落盘持久化）。
- **ACK 侧（reconnect.go——一字节水三用途）**：① GETACK 应答 = slave lastOffset（防
  主超时 keepalive）→ 语义与 ts 无关（保留字节或改 lastAppliedTS 均可——推荐后者统
  一）；② masterWater = 主侧 ACK 回复通告（backlog 水位）→ 主侧 currentTS；③ 停滞判据
  = masterWater > slaveOffset 且 idle > stall（armed/收敛窗 + drainStall 双阈值——
  §1c 相关）→ masterTS > slaveTS + 同 idle 判据（判据单位换 ts——语义不变——B2 排水
  判据自然覆盖）。字段拆：masterWater 三用途共字段——ts 化需按语义分流（keepalive
  可字节可 ts——判据水位必须 ts）。
- **排水判据（主侧——B2）**：字节 masterWater 推进 → min(全从侧确认 ts) 推进（D5 保留
  水位同源——附 6 观察 2）。
- **换算表（过渡期双轨核验）**：offset↔ts 双向映射 = 每 backlog 条目起始字节偏移 ↔ 其
  命令日志键 ts（backlog 条目与日志键值同 RESP 格式——解析对齐即可建表）——守卫重写
  （4 守卫 + ts 单调/重放）以表核验双轨一致（分级-3 backlog 退役前的验证锚）。
  **已落地（2026-09-05）**：`ReplConversionTable`（internal/replication/
  conversion_table.go——事件对齐构建 + 双向换算 OffsetToTS/TSToOffset + AlignCheck
  双轨核验 + 空表边界）——`TestConversionTableDualTrack`/`TestConversionTableEmpty`
  + **`TestConversionTableDetectsDivergence`**（反转序构造分叉——锚检测语义实证——
  missing=2499 根因家族的早期检测面）+ **`TestConversionTableConcurrentWriters`**
  （8×25 并发——锚要么一致要么报对齐错——绝不静默错表）覆盖（replication 全包远程
  -race 绿）。**守卫接入**：`TestTSReplayEquivalence`（ts 重放守卫）末尾追加换算表
  构建 + AlignCheck 断言——事件级等价的强形式（offset↔ts 双向映射建表核验）。
- **顺序建议**：先 ACK 判据 ts 化（从侧自算 lastAppliedTS——主侧 ACK 回复带 currentTS
  ——换算表核验双轨）→ 后 PSYNC (replId, ts)（slave 需 lastAppliedTS 持久化）→ 排水
  判据 ts 推进 → 分级-3 backlog 退役。

### ts 域深化（2026-09-04——ACK/PSYNC ts 的域语义定案）

- **域结论：ACK/PSYNC 的 ts 一律是"直接主侧 ts 域"**。从侧本地提交 ts（从侧 apply 经
  store 写路径（D 覆盖方法）产生的自有 log 键 ts）是**另一域**——与主侧 ts 不可比
  （两域各自从 1 起步独立推进——slave 本地 ts=50 与 master ts=100 无意义）——
  "从侧自算 lastAppliedTS" 的正解 = 从侧跟踪**已应用的直接主侧 ts 水位**（流中携带的
  主侧 ts——非本地 commit ts）。
- **流须携带主侧 ts**（从侧获知已应用主侧 ts 的前提）：两形态——(a) backlog 条目
  (offset, ts, cmd)（D1a 条目结构——主侧需 per-命令提交 ts——**commit-ts 回传**：store
  提交 ts 暴露给 PropagateCommand——cf21964 机制矩阵的"store 返回 ts"为可行项——
  ctx 流穿/单字段捕获已否决）；(b) log-key 增量流（分级-3——键 ts 天然携带——终态）。
  分级-2 的 ACK-ts 若先于分级-3 落地，走 (a) + 回传；否则 ACK-ts 顺延至分级-3 的
  天然携带（回传面 = 服务器两调用点 + backlog 条目格式——比 ctx 流穿小一个量级）。
- **从侧自有 log 键的域归属**：从侧 apply 的本地提交 log 键（本地域）服务于从侧的
  **下游**（其 sub-slave 的 ACK/PSYNC——链式复制的 hop-local 域）——不参与上游 ACK
  判据（同直接主侧的域对齐仅在相邻 hop 内）。
- **换算表角色（定案）**：非 ACK 判据的运行期依赖——是**过渡期验证锚 + 升级桥**：
  (i) 守卫重写（ts 单调/重放 + 4 守卫）用表核验双轨一致（分级-3 退役前）；(ii) 半升级
  窗口（部分从侧仍字节 offset）的 PSYNC 续传桥（offset ↔ ts 换算）——运行期判据全
  ts 后表降为测试工具。
- **顺序修正**：原"先 ACK 判据 ts 化"的隐含前置 = 主侧 per-命令 ts 可用（回传或分级-3
  流）——实际首步 = **commit-ts 回传打通**（store 提交 ts → PropagateCommand → backlog
  条目 ts）——ACK 判据 ts 化随其后（从侧以条目 ts 更新 lastAppliedTS——主侧 ACK 回复
  带 currentTS）。

### 回传代码面勘察（2026-09-04——commit-ts 回传的可行面修正）

- **现状**：commitTS（ts_source.go:101）与 retryUpdate（set.go:23）均 **error-only 返回**
  （ts 无逃逸通道）——store 写方法多返回（error/int64/string）但均无 ts；821/346
  PropagateCommand 调用点仅传命令参数（ts 到达需经执行链携带）。
- **回传可行面（修正"两调用点"乐观低估）**：ts 到达 821 需执行链携带——store 方法
  （~99 retryUpdate 点签名加 ts 返回）+ handler 层（277 dispatch 的处理器签名）——
  量级 ≈ ctx 流穿（数千签名）——非小步；共享捕获（单字段/最近 log 键查）均竞态
  （cf21964 实证——A-commit-6→B-commit-7→A-propagate 读 7）。
- **推荐修正（分级 2/3 重排）**：ACK/PSYNC ts 语义改走 **分级-3 log-key 增量流**（键 ts
  天然携带——**零回传**）——分级-2 并入分级-3（log-key 增量流先行 = 含 ACK/PSYNC ts
  语义 + 从侧 lastAppliedTS 跟踪——backlog 影子同流并行 + 换算表验证——后退役）。
  回传仅在 backlog 影子需**内联条目 ts**（(offset, ts, cmd)）时才必要——且换算表可用
  探针式事件对齐（log-key ↔ backlog 条目）构建——回传或可全免（实施时复核）。

### log-key 增量流传输设计（2026-09-04——分级-3 主体的 wire/相位/ACK 定案）

- **wire 形态（每条目 = (ts, 全命令)）**：master 按从侧请求 ts 增量扫描日志键
  （`ReplLogEntriesFrom`——6785b82——首个 ts ≥ 请求 ts 起）——每条目发送 = 显式 ts
  （日志键 ts）+ 全命令 RESP（值源见相位——初始为 backlog 影子事件对齐的既有全命令
  ——**非日志键当前标识性值**）——从侧按条目 ts 推进 lastAppliedTS。传输载体复用
  既有复制流（新命令类型或 ts 注记形态——对齐 kvrocks FeedSlaveThread 的 WAL 回读
  重放——实施细定）。
- **与 ②/D4 的子相位**：(i) **协议相位**——(ts, 全命令) 流 + 从侧 lastAppliedTS +
  ACK-ts（值 = backlog 影子对齐的全命令——**无需 ② 部署**——换算表事件对齐即值源
  ——backlog 保持权威）；(ii) **终态**——backlog 退役后值源切日志键自身（②/D4 全重放
  形式——2x vlog 写放大与部署同步）。**②/D4 非 feed 前置——feed 协议相位先行**。
- **lastAppliedTS 跟踪**：从侧对每**已应用**条目以 wire ts 更新（直接主侧 ts 域——
  应用后推进——与现字节 lastOffset 同位点同步维护——CONTINUE 落盘持久化）。
- **ACK received-vs-applied（定案 = applied）**：ACK-ts 报已应用最大 ts（与现字节 ACK
  的应用语义一致——B2 排水判据测应用推进）——received-only 水位仅协议测试用（不进
  判据——从侧"收到但未应用"窗口不触发排水误判）。
- **②/D4 实施勘察（2026-09-04——`528c236` 对齐硬化后的退役前置结论）**：
  - **调用面全量**：`encodePropagateCommand` 89 调用点（~40 种命令——15+ 文件——
    形态统一：`retryUpdate(fn, 30, encodePropagateCommand(命令, 键))`——logValue
    可变参数经 `commitTS`（ts_source.go:101）写 `replLogKey(ts)`（:112-113）——
    标识符值 = 命令名+键（RESP 编码））。
  - **D4 升级范围**：89 站点 × logValue 标识符 → 全重放值（命令+全部参数+PXAT
    绝对 TTL——每站点本地变量拼装——机械但量大——2x vlog 写放大已知成本——
    D 定案 §10 附6 已入册）。
  - **零对齐 feed 切换落点**：D4 后 `FeedEntriesFrom` 值源 = log 键自身值
    （`parseCommandEvents(logValue)` → 命令参数——直接组帧 REPLLOG——**无 backlog
    事件对齐**——对齐硬化（`verifyFeedAlignment`——528c236）退役——并发 commit 序
    vs append 序分叉问题消失（每 log 键携带自身完整命令——与 backlog 无关联）。
  - **从侧侧零改动**：REPLLOG 分支（feedEntryParse 拆 ts+全命令 → apply）已支持
    全命令——D4 部署仅 master 侧值源 + 站点 logValue 升级。
  - **部署依赖**：2x vlog 写放大与读侧切换同步（(ii) 终态）——退役决策的前置。

### §10 附8：backlog 内存环删除设计（offset 水位改 ts 源——2026-09-04）

> 前置已齐（2026-09-04 前序提交）：PSYNC-ts（`26403e1`）、ACK-ts（`15d5f7b`）、
> feed-loop 增量流 + 接线（`982057b`/`07fd694`）、重连 ts 域 catch-up（`2c8ecd0`）、
> FeedEntriesFrom 增量 seek（`ea6704a`）、feed-loop 跳过 WAL 字节记账（`2e1e68b`）、
> feed-mode 复跑零丢失守卫（`1f1ef74`）。本设计为 backlog 退役**最后一步**——删除
> backlog 内存环 + WAL 字节记账，offset 水位改 ts 源。

**退役条件（gate——全部满足才可实施）**：
1. **字节从侧（PSYNC 3 参/ts=0）完全退役**——部署内从侧全量 feed-mode（master+slave
   双侧 `--feed-loop`），无 ts=0 请求进入 PSYNC；
2. **换算表双轨核验持续通过**（过渡期验证锚——§10 附7：每 backlog 条目起始字节偏移
   ↔ 其日志键 ts 事件对齐建表——守卫重写以表核验双轨一致）；
3. **feed-mode 规模验证零丢失持续**（`TestRegressionPsyncReconnectNoLossFeed`
   ——`1f1ef74`——修复后 PASS 已确认——退役前再复跑）。

**offset 水位改 ts 源——消费者迁移表**（现状 17 处消费点 → ts 域）：

| 消费者 | 现状（字节域） | 迁移后（ts 域） |
|---|---|---|
| `GetMasterReplOffset()`（replication.go:240） | `backlog.GetCurrentOffset()` | `store.ReplLogCurrentTS()`（log 键最大 ts）——或换算表映射的兼容字节（半升级窗口） |
| RDB `snapshotOffset`（handler:74） | 字节快照点 | snapshot 时 `currentTS`（线性化不变式：快照点 ts = catch-up 起点 ts+1） |
| CONTINUE 字节补发（handler:158） | `SendBacklogData(backlog, offset, cur)` | 删除——统一 `CatchUpAndEnableSlaveTS`（resumeTS+1 起 FeedSlave） |
| `CatchUpAndEnableSlave` 字节循环（replication.go:526） | backlog `[start,end)` | 删除——仅留 `CatchUpAndEnableSlaveTS` |
| PSYNC 字节判定（psync.go:77-90） | backlog range/boundary | 删除（ts=0 无请求）——仅留 ts 域 CONTINUE + FULLRESYNC |
| GETACK 回复（handler:321） | 字节 offset（双轨带 ts） | ts 为主（ACK-ts 已 4 参落地 `15d5f7b`——字节字段保留兼容或移除） |
| INFO `master_repl_offset`（info.go:66,96） | 字节水位 | ts 水位（或换算表兼容字节——监控兼容性注记） |
| WAIT（admin2_commands.go:26,45,231） | 字节等待目标 | ts 等待目标（slave ReplAckTS ≥ 目标 ts） |
| `FeedSlave` SendCommand offset（feed_source.go:115） | 字节 track（feed 允许漂移） | ts（feedSinceTS 已 ts 化——字节仅双轨兼容） |
| monitor/pressure.go:217 | 字节 offset | ts（或换算表兼容） |
| backlog WAL 重建校验（replication.go:118） | backlog.offset | 删除（WAL 已跳过 `2e1e68b`——环删除后 WAL 一并删除） |

**实施步骤（两阶段，阶段 1 可回滚）**：
- **阶段 1——offset 改 ts 源（双轨并存——backlog 环降为影子）**：`GetMasterReplOffset`
  改读 ts 源；RDB snapshot 线性化点改 ts；WAIT/INFO/GETACK 迁移；backlog 环仍 Append
  但无消费者（影子——换算表核验双轨一致）——此阶段**可回滚**（配置开关切回字节源）。
  - **实施状态（2026-09-05）**：`GetMasterReplOffset` 改读 ts 源（feedLoop 开时 =
    `store.ReplLogCurrentTS`——int64 承载——#nosec G115）；新增 `GetBacklogCurrentOffset`
    字节直读面（内部字节路径——FULLRESYNC 快照点 / CONTINUE 字节补发 /
    CatchUpAndEnableSlave 循环 / GETACK 字节字段 / REPLCONF GETACK / FeedSlave 字节
    track——全部迁移不经 GetMasterReplOffset——避免 ts 域值进字节路径）；WAIT 迁移 ts
    判据（feed 模式 = ack ts 比较 `GetReplAckTS`——字节从侧 ack ts==0 不满足——半升级
    窗口由换算表桥兜底注记）；INFO `master_repl_offset` / ROLE / monitor / collector
    自动跟随（语义注记——风险①）；回滚 = feedLoop 关（字节源——现状默认）。
    验证：远程 -race（replication 49.3s + server 绿）+ 复制守卫复跑（NoLossFeed
    45.5s + FullresyncTsDoubleApplyGuard 2.74s + NoLoss 28.5s）全绿。
- **阶段 2——删除环（gate 通过后）**：删 `ReplicationBacklog`/`BacklogWAL`/
  `SendBacklogData`/`CatchUpAndEnableSlave` 字节循环/psync 字节分支——配置化开关
  （`--feed-loop`）保留为启动要求（回滚 = 阶段 1 状态需代码还原——阶段 2 不可在线回滚，
  故 gate 必须严格）。

**风险**：① INFO master_repl_offset 语义变化（字节→ts）——客户端/监控兼容注记：
   feed 模式（--feed-loop 开）下 `INFO master_repl_offset` / `ROLE` offset 字段 /
   monitor `MasterOffset` / collector `MasterReplOffsetFn` 均为 log 键最大 ts
   （单调小步增长——量级远小于字节 offset——语义 = "已提交命令的 ts 水位"而非
   "已传播字节"——与从侧字节 offset 不可直接比较）；字节模式（默认）不变。
   监控告警阈值若跨 feed 开关复用会失配——部署切换时需复核（2026-09-05 注记）。
   ② 半升级窗口（部分从侧字节）——换算表桥（§10 附7 (ii) 升级桥）；③ RDB 线性化点迁移
   ——保持"快照点 ts = catch-up 起点 ts+1"不变式（与 FULLRESYNC 守卫同构——4 守卫重写
   以表核验）。

**RDB 线性化点 ts 化——前置验证（2026-09-05——阶段 1 先行）**：
- **勘察**：FULLRESYNC 分支 snapshotOffset（handler:74）在 SnapshotMuLock 写锁内捕获
  + GenerateRDB 同一写锁 MVCC View——快照一致；feed-mode 激活 `feedSinceTS =
  ReplLogCurrentTS()+1` 在**字节 catch-up 完成后、propMu 内**读取（replication.go:553）
  ——激活水位 ≥ 快照水位——**不变式"快照点 ts = catch-up 起点 ts+1"当前实现下成立**
  （不重叠不遗漏）。
- **阶段 1 落点修正**：psync.go:122 `currentTS`（FULLRESYNC 响应第 4 字段）在**锁外**
  读取（HandlePSync 早于 handler:64 SnapshotMuLock）——作为从侧 lastAppliedTS 初值
  （reconnect.go:361 `lastAppliedTS.Store(ts)`）可能**早于**快照实际水位——阶段 1
  "RDB 线性化点 ts 化"必须把 currentTS 读取**移入写锁内**（与 snapshotOffset 同位）。
  - **后果定级纠正（2026-09-05——本行原写"有从侧去重兜底但产生无谓重传"，该前提为假）**：
    从侧**不存在 ts 去重**——apply 路径对每条命令无条件执行（全包仅 psync.go CONTINUE
    区间判定与 reconnect.go 收敛判据两处比较 ts）。真实后果：从侧把该字段既当 dedup
    阈值又当重连续播点，若在 FULLRESYNC 后**尚未 apply 任何一条命令**就断连重连，
    以过旧 ts 续播 → 主侧重发 `(staleTs, snapshotTs]` → 该区间命令已在 RDB 内**又被执行
    一遍**（INCR/XADD/LPUSH 等非幂等命令双应用 = 数据发散，非"仅浪费重传"）。
    一旦从侧 apply 过至少一条命令，lastAppliedTS 即跳到 ≥ snapshotTs+1，窗口关闭。
    **暴露面**：仅 feed 模式（`--feed-loop` 默认关时该字段不参与续播判定）。
    **可达率未实测**——上述为按真实程序顺序摆出的状态，非竞态撞窗口；定级为
    "窄窗口 + 后果为发散"，修复优先级高于原记录。
- **验证测试**：`TestFullresyncTsDomainInvariant`（internal/replication/
  fullresync_ts_invariant_test.go——FULLRESYNC 响应 ts ≤ catch-up 起点 ts +
  FeedSinceTS == currentTS+1 + FeedEntriesFrom 无交集三段断言）——远程 -race 绿。

### §10 附 8.1：并发 FeedSlave 重复 apply——修复决策评估（2026-09-05——待决策）

> 背景：TODO §6——`FeedSlave`（feed_source.go:98-126）「读游标 feedSinceTS →
> 发送 → 推进」三步非原子（writeMu 只串行化 socket 写）——live-push（PropagateCommand
> feed 分支——propMu.RLock——**多写者可同时持有 RLock 并行**）与 gap 补发
> （CatchUpAndEnableSlaveTS——propMu 外）都可能对同一从侧调 FeedSlave——并发调用
> 各自读到同一 since → 重发同一 ts 区间 → 从侧无 ts 去重 → 重复 apply。
> **测量已确认**（`concurrent_feed_slave_test.go`——REPLAY_RATE_MEASURE=1）：
> 4 写者 + 6 断连周期 × 10 轮全复现——slave ≈ 2.3× master（INCR 计数翻倍——
> 非幂等双应用——数据发散），lost=0——**常态路径非窄窗口**。

**三选项评估**（完整性 / 改动面 / 风险）：

| 选项 | 完整性 | 改动面 | 风险 | 结论 |
|---|---|---|---|---|
| 1. FeedSlave 加每从侧游标锁（feedMu——读-发-推原子化） | **完整**——所有 FeedSlave 调用串行化（live-push‖live-push 与 gap‖live-push 皆解决——测量复现的两个组合） | 最小——SlaveConnection 加 feedMu + FeedSlave 包临界区；锁序 propMu.RLock → feedMu → writeMu（SendCommand 内）——现有锁无反向（writeMu 持有者不反向取 feedMu/propMu） | 低——独立锁、短临界、多从侧各锁独立 | **推荐** |
| 2. 从侧实现 ts 去重（apply 路径 ts ≤ lastAppliedTS 跳过） | 完整（最终一致兜底） | 中等——reconnect.go apply 路径 + 判据精确性（REPLLOG ts 严格升序——乱序即丢数据）+ 新守卫 | 中高——去重判据错误 = 真丢失；从侧语义变更（与"无去重"现状相反）需 FULLRESYNC/RDB 边界重验 | 可选叠加（纵深防御） |
| 3. 补发与 live-push 由同一序列化点裁决（gap 补发移入 propMu 内） | **不完整**——只解决 gap‖live-push；live-push‖live-push（propMu.RLock 并行——多写者常态）仍重发——测量主导组合未覆盖 | 中——CatchUpAndEnableSlaveTS 结构改动 | 高——propMu 写锁内做网络 I/O（SendCommand）阻塞全部写路径 RLock——性能灾难 | **否决** |

**推荐**：选项 1（每从侧游标锁）为主——完整、最小面、无语义变化、无性能灾难；
选项 2（从侧 ts 去重）可作纵深防御叠加（防未来其他重发路径——如字节路径残留）。
选项 3 结构性不完整 + 写锁内 I/O——否决。

**决策流程（TODO §6）**：**已实施（2026-09-05——选项 1——feedMu 每从侧游标锁）**：
`SlaveConnection.feedMu` + `FeedSlave` 读-发-推原子化（锁序 propMu.RLock → feedMu →
writeMu——无反向——无死锁环）。守卫形态落地：`concurrent_feed_slave_test.go`
移除 REPLAY_RATE_MEASURE gate（恒绿守卫）——**post-fix 绿**（远程 -race -count=5
5/5 轮全 PASS——dup=0 全轮）+ **pre-fix 红**（10509ab worktree——2/2 轮 dup 4/4
键复现——slave ≈ 3.9× master——区分能力实测）。**新开放项**：停写后 ts 追平仍偶发
lost=1（被 dup 掩盖的既有缺陷——applySkip=0 排除 transient——根因待定位——TODO §6）。

### §10 附9：S0→S2 实施结果链（2026-09-03 ~ 09-05——自 TODO §1c-残留 迁入归档）

> 本节为**已完成**阶段的实测记录归档（原逐条堆叠在 `docs/plans/TODO.md`，2026-09-05
> 整理 TODO 时迁入此处——TODO 只承载未完成工作）。设计依据见 §8~§10 附8。

**S1-A1 补充（附 3 之外）**：写路径覆盖完备性复核——retryUpdate 全量审计 25 候选，
22 空洞修复（`45be299`——含 XReadGroup 作用域锁——**阻塞等待必须在锁外**）；
LMove/RPopLPush 为假阳性（列表族 `lockListKeysOrdered` 已覆盖）；NextStartup/RenameNX
例外核实。store + replication 跨包远程 -race 绿 + lint 0 → S1-A2 前置（key 锁覆盖
完备）已证。S1-A2 切换落地于 `b9083a3`。

**S2 定案与地基**：用户裁决方案 D（kvrocks 式 log-in-commit——RocksDB SequenceNumber
记账 + log-data 与数据同批 + WAL 回读传播）。已提交：D 地基（`bd0c854`——commitTS 同批
传播日志键 `REPLLOG_+tsBE`——日志键 ts 天然 = 数据 commit ts——无竞态 / 无 ctx 流穿 /
无提交串行化）+ string 族扩展（`6fd372e`——12 写站点标识性日志值）。

- **C5 基准归因核验教训（2026-09-03）**：初测 SET 路径 -race 158-165µs/op vs S1-A2 基线
  120（看似 +30-37%）被同条件紧邻 A/B **推翻**——D-on 417µs vs pre-D 438µs（~5% 噪声内）。
  初测为跨时机器漂移伪影（20 分钟内两批次 158-165 vs 417-438 = ~2.7x）。**bench 跨时
  对比不可靠——同条件 A/B 必需**。D 的每写 +1 日志键开销在当前噪声下未可观测。

**D 覆盖全写面（2026-09-04——~90 写站点）**：hash `ffb91af` / list `5233ab2` / set
`f1efb8f` / zset `b0c7e57` / stream `e369cd0` / geo `f1a9c77` / 收尾 `5a5a56a`
（json/hll/ts/rename/linsert/expire + Del/LMove/LTrim/LSet/泛型 + 语义跳过清单）——
各族定向 + 远程 -race 全绿 + lint 0。

**读侧分级-1 闭环（2026-09-04）**：读侧探针（`11f1deb`——`store.ReplLogEntries` 公共读
helper + log 键 vs backlog 事件级比对）+ 并发 ts 单调探针（`2253a47`——8×25 并发 SET 下
log 键 ts 严格升序无碰撞——远程 -race 无 DATA RACE）+ 兼容三套回归全绿。

**feed 协议 ①-⑤ + feed-loop + 生产接线（2026-09-04）**：① wire `e322be9`（REPLLOG
(ts, 全命令) flattened——嵌套 bulk 无收益否决）；② sender + 从侧分支 `298c87d`（增量
sender + 从侧 REPLLOG apply + lastAppliedTS 推进 + 字节 lastOffset 双轨）；③ ACK-ts
`15d5f7b`；④ PSYNC-ts `26403e1`（4 参整数边界——ts==0 字节模式保留）；⑤ 验证门槛
`a3b0cb2`（ts 重放守卫——日志键回放 == 字节 backlog 回放事件级等价）+ `b043c63`/`cc3ca39`
4 守卫 ts 双轨重写（含 GETACK 4 参测试修复 `1263d50`）。feed-loop 增量流 `982057b` +
E2E 闭环 `6838470` + 生产接线 `07fd694`（`--feed-loop` 默认关；三套件 feed-mode 零回归）。

**退役阻断与真修复链（2026-09-04——四步定位，教训密集）**：
1. **首次实测阻断**：`TestFeedModeScaleNoLoss` 结构下 feed-mode missing=2499/3666——根因
   = `FeedEntriesFrom` 值源对齐（log 键序 ↔ backlog 事件序）在并发写者下分叉
   （processRequest 共享 snapshotMu.RLock——commit-A/commit-B/append-B/append-A 交错
   → log 序 (A,B) vs backlog 序 (B,A) → 错误关联 → 从侧错位/缺失）。
2. **对齐硬化（过渡安全网）**：每条目校验 log 键标识符值 vs 事件命令+键——失败模式从
   "missing=2499 数据丢失"变为"convergence 停滞（lag=5184）"——**错误关联已防，可用性
   仍缺**（feed 报错→从侧停滞）。
3. **D4 值源切换全族（12 族 ~90 站点标识符值→全重放值）**：`7035868` string（SetWithTTL
   用 PXAT 绝对 TTL——gc-test 比例 0.5→0.25 适配——2x vlog 写放大实证）→ `08dd4d5` hash
   → `f94d050` list → `700a9dc` set → `e398ee1` zset（ZADD pairs+flags + Z\*STORE helper）
   → `e2253ed` stream（XCLAIM/XAUTOCLAIM options + XGROUP 四子命令）→ `58243f5` geo
   （BYRADIUS/BYBOX——lon-lat-member 序）→ `eb41fb1` json → `b6efdae` hll → `7e61b23`
   rename → `1bea7ee` base（相对 TTL 标准形态——PERSIST 免改）→ `c40eecf` ts。
4. **零对齐切换（`b9a7fa4`）**：`FeedEntriesFrom` 值源 = log 键自身全重放命令
   （`parseReplLogValue`——无 backlog 事件读取/对齐）——并发 commit/append 分叉
   **结构性消除**；对齐硬化 `verifyFeedAlignment` 退役。
5. **复跑仍 missing=2473/3818 ≈65% → 根因上移至投递层**：missing key 跨 writer/seq
   **分散**（非尾部连续）+ slave 字节 offset 超前 ~93k（D4 全重放值更大——双轨测量伪影）
   ——**根因 = 重连 `CatchUpAndEnableSlave` 走 backlog 字节 catch-up（按从侧漂移的字节
   offset）后跳 `feedSinceTS=curTS+1`——字节域与 ts 域 REPLLOG 流坐标不兼容 → 间隙命令
   既不在字节补发也不在增量流 → 丢失**。治本 = 重连改 ts 域（`2c8ecd0`），非 D4/零对齐可解。
6. **治本确认（2026-09-04）**：新增 `TestRegressionPsyncReconnectNoLossFeed` 远程 -race
   PASS（45.8s：tokens=5636 recon=6 goroutine-delta=4——**零 MISSING/EXTRA/VALUE
   MISMATCH**；slave offset 超前 712074 为 feed 模式已知双轨测量伪影——非关键）。

**backlog 退役前置进度（2026-09-04 ~ 09-05）**：`ReplLogEntriesFrom` 增量 seek 转正
（`ea6704a`——replLogKey(since) O(log N) seek + 顺序迭代——消除 O(n) 全量扫描）+ WAL
字节记账双轨切换（`2e1e68b`——feed-loop 开启时跳过 `wal.Append` + maybeTruncateBacklogWAL
——log-key 为权威持久化源；backlog 内存环保留为 offset 水位；`--feed-loop` 关闭即恢复
字节 WAL 记账 = 回滚开关）+ 换算表落地（`ReplConversionTable` / conversion_table.go——
OffsetToTS/TSToOffset/AlignCheck + 空表边界；含分叉检测 + 8×25 并发鲁棒；接入
`TestTSReplayEquivalence` 末尾 AlignCheck 断言）+ RDB 线性化点 ts 化前置验证（附 8 末）。

**dw A/B 基线数据（§7 协议——双轨下重复窗口度量）**：
- 纯对照（无探针）`-count=15`（5 批 × 3 次，远程 -race）：批次 1/2/4/5 全绿 + 批次 3
  内 1 次 FAIL（单跑复跑 PASS 39.7s——gap=0 / extra=0 / match / send_drop=0 apply_skip=0
  lag=0——**非数据丢失**，为已知 §1c flake 面；该测试走字节模式 FULLRESYNC，feed-loop
  改动无因果链）→ 判定：14/15 + 1 flake，不构成回归。
- 探针开（从侧 LLen 读探针 `DW_READ_PROBE=1`——每 ~10ms 一轮 ≈ 每 10 ACK 节奏——模拟 §1c
  读争用）`-count=15`：**15/15 全绿**，同窗口纯对照亦 15/15，两侧 0 失败 0 停滞。
- 正式 ≤1/15 验收仍 gate 于复制切换后（backlog 内存环删除）。
- **跨机对比教训**：远程宿主为 192.168.1.251 非 GCP 10.1.2.16——跨机数据不可比。

**--full 发版基线（2026-09-05——无 -short 全量）**：replication 48.3s + server 40.1s +
store 253.6s + cmd/integration 复制重测组 8.0s + cluster 重测组 13.2s
（MultiNode/Gossip/SlotSync/MigrateSlotUnderLoad/Failover/BlockingFuzz 全 PASS）全绿；
soak 类（TestClusterSoak/TestSoak\*）属 tier-C nightly（SOAK_DURATION=1h），不阻塞 PR gate。

**剩余（→ TODO §1——2026-09-05 晚间归档更新）**：阶段 1（offset 改 ts 源）**已实施**
（`7c273e4`——GetMasterReplOffset 改 ts 源 + `GetBacklogCurrentOffset` 字节直读面 +
WAIT/INFO/GETACK/monitor 迁移 + 回滚开关 feedLoop）——见附 8「阶段 1 实施状态」；
阶段 1 落点修正（FULLRESYNC ts 移入写锁 `5a3fb51`）+ **区分守卫已补**
（`ea09aae`——`fullresync_ts_double_apply_test.go`——post-fix 绿 ctr=5==K /
pre-fix e5dc482 worktree 红 ctr=10==2K——区分能力实测）。阶段 2（删环）gate 1
（部署内字节从侧退役）已满足——删除面审计与实施蓝图已收口（`bcfa8da` 入册；
`476d6d9`/`f48c449` 落地，见 TODO「已收口」索引 A4 阶段 2）。

**阶段 1 全链实施（2026-09-05 晚间——offset 水位改 ts 源——附 8 阶段 1 实施状态）**：
- 主体 `7c273e4`（GetMasterReplOffset 改 ts 源 + GetBacklogCurrentOffset 字节直读面
  + CatchUpAndEnableSlave 字节循环直读 + WAIT ts 判据 + FeedLoopEnabled/GetReplAckTS
  访问面）；
- 语义守卫 `2003494`（TestRegressionFeedModeTSSemantics——INFO/ROLE ts 语义 + WAIT
  ts 判据——**暴露并修复既有缺口**：从侧从不主动上报 REPLCONF ACK（只在主侧 GETACK
  请求时回复——而主侧从不发 GETACK）→ 主侧 UpdateSlaveAckTS 永不触发 → WAIT 恒
  0——reconnect.go 周期 goroutine 改为每周期先主动上报 REPLCONF ACK <offset> <ts>）；
- 同步判据 + 监控注记 `82aa601`（WaitForReplicaSync feed 模式 ts 判据——
  GetSlaveLastAppliedTS；INFO/ROLE/monitor/collector 的 ts 语义注记入附 8 风险①）；
- 半升级窗口守卫 `7b0253c`（TestRegressionHalfUpgradeByteSlave——feed 主侧 + 字节
  从侧混合同步——双轨兼容承诺验证）；
- 全量回归 `9aa1c94`（regressions 全量 9 批次 + cmd/integration 关键批次零回归）；
- 最终门禁 `c9722ec`（internal 全包 11 包绿 + 命令功能批次——backup 既有失败
  TestBackupManager_BackupBadger 记录——S1-A2 managed 切换后兼容问题——不入今日范围）。

**feedMu 修复（2026-09-05——§6 选项 1——附 8.1）**：`e304a07`（SlaveConnection.feedMu
每从侧游标锁——FeedSlave 读-发-推原子化——锁序 propMu.RLock → feedMu → writeMu——
并发 FeedSlave 重复 apply（测量 5/5 轮 × 4/4 键——slave ≈ 2.3×）消除——post-fix 绿
（dup=0 全轮）+ pre-fix 红（10509ab worktree——2/2 轮 dup 4/4 键——区分能力实测）。

**lost 开放项定位链（2026-09-05——真丢失 0.07%/轮——feedMu 修复后暴露——TODO §6）**：
`8498fe8`/`e1ec2b2`/`08dbe62`/`d050ab3`/`2367460`/`03e93a9`/`ebce365`——实验 1-6
（写者密度无关 → 真丢失确认 → 单次重连不丢 → 补发漏发排除 → LOST-DIAG 逐键工具 →
C5 探针捕获异常帧 ts=4/6/7/9 now=1 prev=2119——FULLRESYNC 重建 + 重放主侧 log 早期
内容）——根因定向 FULLRESYNC 重建路径——代码级无直接解（feed 起点 curTS+1 / 从侧
ts=snapshotTS 均正确）——定级保留（0.07% 偶发单条——feed 模式默认关——非阻塞）——
LOST-DIAG EARLY 打印就绪（复现自然累积证据）。

**C4 发散悖论定论（2026-09-05）**：`e1fd352`——feed 模式（双侧 --feed-loop）重连判定
全程 ts 域（PSYNC-ts 整数比较 + 降级 FULLRESYNC 安全重建 + resumeTS+1 补发）——
StartsAtCommandBoundary 字节边界不参与——悖论结构性消失——仅字节路径残留（gate 1
退役后彻底消除）——层 D 抓包级比对降级为可选验证。

**阶段 2 实施蓝图（2026-09-05）**：`bcfa8da`——删除面 6 项审计（CatchUpAndEnableSlave
/SendBacklogData/psync 字节分支/BacklogWAL/环 + GetBacklogCurrentOffset/GetMasterReplOffset
字节回退）+ 关键设计点（FULLRESYNC 后 ts 域激活替代字节 catch-up）+ 实施顺序
（gate 1 部署 → gate 2/3 核验 → 改造 → 删除 → 守卫 → 回归）——已收口，见 TODO「已收口」索引。

**删环后修正链（2026-09-11——`0931b6b`——main CI 红 `34206190847` 定位修复）**：
删环把 `PropagateCommand` 变为 feed-only 排水触发（参数丢弃）后暴露三连缺陷——
① store 记 raw SPOP，从侧独立随机 pop 发散（`slave has member "b" not on master`）→
`SPop`/`SPopN` 改 `retryUpdateLazy` 记规范 `SREM of actual members`（XADD 式——
复制 effect 不是 intent——EXEC 同路径覆盖）；② 失败提交烧 ts 无帧→
`verifyFeedTSContinuity` 卡游标致重连风暴（`gap at ts=43 expected 42` ×数百）→
`commitTS`/`commitTSLazy` 失败路径同 ts 写 NOOP 墓碑 + `CreateEmptyStream` 补 NOOP +
空 pop 记 NOOP——不变量现为**每已分配 ts 恰一日志键**（连续性守卫从近似正确变精确）；
从侧跳过 NOOP 执行但推进 `lastAppliedTS`，`parseReplLogValue` 白名单放行
（FLUSHDB 前例）；③ 测试跨域比较（字节 offset 恒 0 vs ts 水位——soak 收敛屏障恒真式
`11355-755643<=0`）→ 2 回归守卫 + soak 屏障切 ts 域，从侧 INFO 加 `slave_applied_ts`。
不变量演进（2 测试跟进——意图保留）：失败写只留墓碑、无数据帧
（`TestReplLogSuccessOnly` / `TestProcessRequest_WrongTypeDoesNotAdvanceOffset`）。
验证：4 红守卫 + 回归包 CI 同款（232s）+ 重型 dw/PsyncNoLoss/SnapshotFullresync +
strict soak（35s 精确收敛 `mo=12726 slaveAppliedTS=12726` 零分歧）+
`cmd/integration` 全包（271s）+ `internal/... -short` 全绿 + lint 0。
遗留：EXPIRE 相对 TTL 同病（handler 规范化已死——从侧漂移 lag 量级——workload 长 TTL
无爆点）→ 已于 2026-09-11 收口（`df7d5d6`，见 TODO「已收口」索引 §8）。
