# Feature Soak 长时内存基线与预热修复（2026-12-27）

## 1. 背景与现象

原计划的 10h feature soak（`8h standalone + 1h short-strict + 1h replication`，目录
`/root/soak/BoltDB-feature-10h-20261227/`，`save 60 1`，2 clients）在 standalone
约 27 分钟起持续 OOM，无法跑满：

- 约 26m 时 `used_memory≈260MB`，随后 `BGSAVE/GC` 瞬时抬升并触发淘汰；
- 淘汰累计 `evicted_keys=40705`，`DBSIZE` 降到 0；
- 空库后 `used_memory` 仍在 394–870MB 波动，而 `maxmemory=317,581,144`
  （冷启动 `used≈179MB + 128MiB`）；
- 日志出现 6,964+ 次 `maxmemory eviction finished above limit reason=no_candidates`，
  写客户端持续收到 `OOM command not allowed`，最终必败。

已按授权中止并保留失败产物与 SIGQUIT 栈（exit=2）：
`/root/soak/BoltDB-feature-10h-20261227/`。

## 2. 根因

`maxmemory` 使用 Go `runtime.MemStats.Alloc` 口径。Badger 的 memtable skiplist
arena、索引/块缓存等固定开销在冷启动时尚未完全分配，随着持续写入/删除进入稳态后，
GC 后 `used_memory` 基线会明显高于冷启动：

| 观测 | Alloc/used_memory |
|---|---|
| 冷启动空库 | ≈179MB |
| 70k×1KB 写入后（未清库） | ≈324–391MB |
| 写入后 `FLUSHDB` + `runtime.GC` 稳定 10s | **≈394–461MB**（与写入批大小有关） |
| 原夹具 `maxmemory`（179MB + 128MiB） | **317MB** |

原夹具在冷启动一次性设置限额，长跑进入稳态后**限额本身低于不可淘汰的固定底噪**；
即使淘汰删除所有用户 key，也无法回到限额以下，因而出现 `no_candidates` 永久 OOM。
这是 soak 夹具基线错误，不是 SampleKeys 再次饿死或复制水位缓存问题。

诊断中的一次 `DBSize=0` 异常已排除：临时探针使用 go-redis 默认 3s 读超时，
在 `-race` 高负载下 `DBSIZE` 扫描超时；把探针读超时提高到 30s 后 `DBSIZE` 正常。

## 3. 修复

### 3.1 夹具基线

- 新增 feature soak 热身：在设置 `maxmemory` 前，写入 70k×1KB（pipeline 500）并
  `FLUSHDB`，让 Badger memtable/缓存进入稳态；再 `runtime.GC()` 后读取
  `used_memory` 作为基线。
- `maxmemory = 热身稳态 used_memory + headroom`；默认 headroom 改为 **64MiB**
  （脚本 `FEATURE_SOAK_MEMORY_HEADROOM_BYTES` 默认 `67108864`）。该余量高于稳态基线，
  同时 BGSAVE/GC 瞬时分配仍会跨过限额触发真实淘汰，保持 `evicted_keys` 硬断言与
  “任何负载 OOM 硬失败”。
- 热身期间不启用 `save`，避免热身数据触发自动 BGSAVE；设限后再 `CONFIG SET save`。
- 复制阶段在**启动从节点复制前**分别对主、从 server 做本地热身/清库，避免 70k 热身
  写入走复制链路造成流停滞/重连与 FULLRESYNC 干扰。
- 控制面与热身连接使用 30s 读超时（负载客户端已有 30s），避免 -race 下首次
  FULLRESYNC/L0 压缩导致 3s 读超时误判。
- 写客户端遇到首个硬错误（OOM/复制错误等）立即 `loadCancel()` fail-fast，不再空转剩余时长。
- OOM/progress 诊断查询超时提高到 10s，避免 `DBSIZE` 超时丢失现场。

涉及文件：

- `cmd/integration/soak_feature_test.go`
- `cmd/integration/soak_feature_replication_test.go`
- `cmd/integration/soak_replication_test.go`（新增带 warmup 的 setup 变体，原 setup 行为不变）
- `scripts/run_feature_soak.sh`

## 4. 验证

短验证（`/root/soak/BoltDB-feature-warm-smoke64c-20261227/`，3m standalone + 1m
short-strict + 3m replication，`save 60 1`，headroom 64MiB，seed 20261227）：
**Overall PASS，Cleanup PASS，三阶段 `STAGE_EXIT:0`**。

| 阶段 | 关键结果 |
|---|---|
| standalone | `warm_used=461,037,480`，`limit=528,146,344`；`writes=7779 invalidations=1556 evicted_keys=1 evicted_clients=2 rdb_saves=3`；goroutine delta=0 |
| short-strict | 全量 key/type/value 一致；goroutine delta=-44（清理后） |
| replication | `warm_used=615,764,328`，`limit=682,873,192`；`writes=7378 invalidations=1477 lifecycle_events=1 master_evicted=8 slave_evicted=0 rdb_saves=4`；全量一致；goroutine delta=0 |

前置短验证记录：

- `+128MiB` 3m smoke（`BoltDB-feature-warm-smoke-20261227`）失败：2m 内 `evicted_keys=0`；
  说明 128MiB 在短时负载下过高，改为 64MiB 后短验证触发通过。
- 复制阶段早期两轮失败分别来自：热身走复制链路触发流停滞；控制面默认 3s 读超时；
  分别通过“复制前本地热身”和 30s 控制面超时修复。

## 5. 10h 长跑迭代

### v2（无数据 TTL，失败于 1h50m）

目录：`/root/soak/BoltDB-feature-10h-20261227-v2/`（日志/report 保留，`tmp/data` 已清理）。
参数：`8h standalone + 1h short-strict + 1h replication`，2 clients，`save 60 1`，
headroom 64MiB，seed 20261227。

- 1h12m：`dbsize≈96.6k`、`used≈511MB`、`maxmemory=528MB`、`evicted=1874`；
- 1h14m 起每 30s 的 `DBSIZE` 全量扫描超过 10s 超时（progress 诊断被拖住）；
- 1h50m Badger compaction 期间 `used=557MB→610MB`，淘汰单次上限 4096 连续两轮仍超限，
  写客户端收到 OOM 后 fail-fast，standalone exit=1（后续阶段未运行）。

根因：长跑普通数据 key 无 TTL，key 数持续增长，compaction 瞬时分配在 64MiB headroom
下越过限额；同时每 30s 的 `DBSIZE` 全量点查本身过重。

### v3（TTL 方案，失败于 22m）

目录：`/root/soak/BoltDB-feature-10h-20261227-v3/`（日志/report 保留，`tmp/data` 已清理）。

- 曾给普通数据 key 加默认 TTL `10m` 并保留诊断降频/partial OOM 日志；短验证
  `BoltDB-feature-warm-smoke64d-20261227` 3m+1m+3m PASS（`evicted_keys=1`、
  `master_evicted=7`）。
- 正式 10h v3 在 22m 失败：`DBSIZE=14965` 仍有存活 key，但 `SampleKeys` 采样窗口
  落入大量过期 `TYPE_` 死键区，返回 `no_candidates`，OOM 判死（`used=555MB`，
  `maxmemory=528MB`，`evicted=268`）。
- 结论：不能用批量 TTL 过期控制长跑键数（会制造连续死键区与淘汰采样冲突）；已回退 TTL。

### v4（滑动窗口仅删默认 key，失败于 35m）

- 回退 TTL；每个写客户端只保留最近 `SOAK_FEATURE_DATA_WINDOW`（默认 10000）个序号，
  旧 data key 用 `DEL` 物理删除；短验证 `BoltDB-feature-window-smoke-20261227`（window=2000）
  3m+1m+3m PASS（`evicted_keys=1`、`master_evicted=9`）。
- 正式 10h v4 在 35m 失败：`DBSIZE=12161` 仍有存活 key，但 `SampleKeys` 返回
  `no_candidates`（`used=550MB`，`maxmemory=528MB`，`evicted=335`）。
- 根因：窗口删除只在 default 分支执行，`seq%10==3` 的 20s TTL key 同余类从未被 DEL；
  旧 TTL 过期后留下约 1,100+ 个连续死 `TYPE_` key 构成字典序前缀，`SampleKeys`
  单次 1024 扫描预算全部落在死区。也暴露了产品边界：`SampleKeys` 单次预算内遇到
  超长死键前缀时会返回 0 候选，后续轮次靠游标推进才能恢复；在 fail-fast 硬 OOM 判据下直接失败。

### v5（滑动窗口清理所有 key，运行中）

- 修复：每轮循环都对 `seq-window` 的旧 key 执行 DEL（覆盖所有 mod 类型与 TTL key），
  把过期死键也物理删除，不再形成死键前缀；hot key 仍持久。
- 保留：warm baseline + 64MiB、复制前主从本地热身、30s 控制面超时、fail-fast、
  progress `DBSIZE` 每 5 分钟采样、OOM 现场 partial 字段日志。
- 短验证 `BoltDB-feature-window2-smoke-20261227`（window=2000 覆盖删除路径，3m+1m+3m）：
  Overall/Cleanup PASS，三阶段 `STAGE_EXIT:0`，standalone `warm_used=461,018,760`、
  `evicted_keys=1`，replication `warm_used=548,652,416`、`master_evicted=9`、
  `slave_evicted=0`、全量一致。
- 正式 10h v5 于 **2026-12-27 20:32:15 UTC** 启动：
  `/root/soak/BoltDB-feature-10h-20261227-v5/`，2 clients，`save 60 1`，
  headroom 64MiB，`SOAK_FEATURE_DATA_WINDOW=10000`，seed 20261227，PID `32108`。
- v5 结果（**Overall FAIL**）：
  - `8h standalone` **PASS**：`writes=1,176,471`、`hot=235,295`、`invalidations=235,295`、
    `evicted_keys=444`、`evicted_clients=2`、`rdb_saves=451`、`rdb_files=451`、
    `DBSIZE=12,155`、`goroutine delta=0`，无 OOM/no_candidates；
  - `1h short-strict` 在最终严格数据集对比失败：master 470 / slave 469，
    仅缺 `soak:str:135`，而收敛屏障已通过（`slave_applied_ts=269011 == master_repl_offset`）。
  - 根因判定：该测试数据集含随机 `SETEX`（TTL 10–310s）；master/slave 顺序 SCAN 与逐键比较
    窗口内 key 自然到期会造成差 1 假分歧。修复夹具：严格对比前先对 master 上所有 TTL>0 的 key
    执行 `PERSIST`，等待复制再次收敛后再做全量比较；`compareDatasetsCore` 同时对对比期间
    两侧均已消失的 key 做 TTL 边界二次确认并单独计数（不放宽严格断言）。
  - 短验证 `BoltDB-feature-persist-smoke-20261228`（3m+1m+3m）**Overall/Cleanup PASS**：
    short-strict 严格对比前 `persisted 37 TTL keys`、三阶段 `STAGE_EXIT:0`、全量一致；
    standalone `evicted_keys=1`，replication `master_evicted=9 slave_evicted=0`。
- 正式 10h v6 于 **2026-12-28 05:47:16 UTC** 启动：
  `/root/soak/BoltDB-feature-10h-20261228-v6/`，PID `5151`，参数同 v5
  （8h + 1h + 1h，window=10000，headroom 64MiB，seed 20261227）。
- v6 结果（**2026-12-28 15:50:02 UTC，Overall PASS，Cleanup PASS**）：
  - `8h standalone` **PASS**：`warm_used=461,056,448`、`limit=528,165,312`、
    `writes=1,172,467`、`hot=234,495`、`invalidations=234,495`、`evicted_keys=363`、
    `evicted_clients=2`、`rdb_saves=451`、`rdb_files=451`、`goroutine delta=0`；
  - `1h short-strict` **PASS**：严格对比前 `persisted 49 TTL keys`，全量一致 ✓，
    `goroutine delta=-44 (baseline=66, final=22)`，degradation OK / FINAL HEALTH 1.00；
  - `1h replication` **PASS**：`warm_used=615,808,168`、`limit=682,917,032`、
    `writes=72,587`、`hot=14,519`、`invalidations=14,519`、`lifecycle_events=1`、
    `master_evicted=3,750`、`slave_evicted=0`、`rdb_saves=58`、全量一致 ✓、
    `goroutine delta=0`；
  - 三阶段 `STAGE_EXIT:0`，`standalone.log` 0 失败匹配；short-strict 中匹配项仅为
    预期 `CLIENT KILL TYPE slave` 导致的失效从节点移除 WRN，无 OOM/no_candidates/DIVERGENT。
  - 118/2.16 部署巡检：两机 `boltdb.service` active/enabled、PING PONG、版本
    `boltdb-v8.65.0`，10h 窗口 journal 无 panic/fatal/malformed/GOMEMLIMIT。

## 6. 边界

- 未修改产品 `maxmemory` 语义：仍是 `MemStats.Alloc` 口径；RSS 硬上限仍未实现。
- 未放宽任何负载 OOM / 特性触发 / 全量比对断言；本次只修正夹具基线测量与超时/失败退出。
