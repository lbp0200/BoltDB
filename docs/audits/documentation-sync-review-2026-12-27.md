# 文档同步评审（2026-12-27）

## 1. 范围

对近期代码改动与 `CHANGELOG.md`、`docs/dev/compatibility.md`、路线图、TODO/backlog、
复制架构/验证文档、审计索引和本机 `AGENTS.md` 做一致性评审。目的不是增加重复状态，
而是确保当前事实只有清晰入口，历史证据留在对应报告。

## 2. 对照结果

| 改动 | 同步位置 | 评审处理 |
|---|---|---|
| R3 Lua 阶段 4 支持子集 | CHANGELOG、compatibility、roadmap §4、Lua 审计、AGENTS | 明确 ALL/REPLICA 支持，NONE/AOF 报错；删除“仍待启动”旧说法 |
| R5 RDB 保留/恢复/工具 | CHANGELOG、compatibility、roadmap §6、R5a/b/c 报告、AGENTS | 保留默认 off、物理判空、临时库预验、只读工具边界 |
| tracking 唯一 reader | CHANGELOG、roadmap §9、tracking 报告、AGENTS | 保持唯一 reader 与 trackingOut 消费约束 |
| RSS 真实观测 | CHANGELOG、compatibility、roadmap §5/§11、R4b 报告、AGENTS | `Sys` 不再冒充 RSS；Alloc/maxmemory 不变；补最终 integration PASS |
| REPLLOG 水位缓存 | CHANGELOG、compatibility、复制 architecture、roadmap §11、缓存报告、AGENTS | 记录实际日志提交推进、清库失效、重开初始化；补最终集成结果 |
| maxmemory 测试确定性 | CHANGELOG、roadmap §11、测试确定性报告、AGENTS | 记录 GC 与 LRU 采样双根因；生产 Alloc 口径不变 |
| 完整集成验证 | TODO、三份相关报告、复制 verification、AGENTS | 1800s 预算下 1089.226s PASS；早期短预算超时仅作诊断历史 |

## 3. 修正的过时/矛盾表述

- AGENTS 从 v8.64.0/R1 进行中更新为 v8.65.0 已部署及当前未发版工作；合并两个过期状态段。
- 路线图 §8 从“进行中”改为“已完成”；新增 §11 统一索引后续质量/性能收口。
- TODO 删除“Lua 阶段 4 仍按需”的旧结论；R4b 补最终 integration PASS。
- compatibility 中 SampleKeys 从旧“随机前缀 Seek”改为持久化轮转游标。
- R4a LFU 明确不做，方案仅在用户改变边界后参考；AOF 边界不变。
- `docs/replication/verification.md` 的完整 regressions 从 600s 调整为 1800s + `-p=1`，
  避免历史约 1000s 的套件被错误预算判失败。
- R4b 报告保留早期 360s 超时，但明确后续 1800s 全包 1089.226s PASS，不再自相矛盾。

## 4. 最终事实

- `cmd/integration`：118 远端 detach、1800s 预算，**1089.226s PASS，exit 0**；
  日志 `/root/soak/BoltDB-integration-full-1800-1798377129/test.log` 仅一行 `ok`。
- store/replication/server 全包、复制关键回归、淘汰测试 10 轮、server 3 轮与静态门禁均已有
  对应报告证据；文档编辑本身不改变这些测试结果，也不代替未来发版全量门禁。
- 线上仍为 v8.65.0；本轮代码和文档未发版、未部署。

## 5. AGENTS 边界

`AGENTS.md` 由 `.gitignore` 排除。本次更新本机 AGENTS 的当前状态、完整集成预算、RSS/
REPLLOG/Lua/RDB/测试确定性约束；不擅自 force-add 为共享文件。共享代码与文档按用户要求
提交并 push。
