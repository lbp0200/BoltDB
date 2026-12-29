# SampleKeys 长死键前缀加固（2026-12-29）

## 1. 范围与结论

修复 v4 feature soak 暴露的真实边界：`SampleKeys` 单次扫描预算为
`max(n*8, 1024)`（上限 8192），当游标落在超过 1024 个连续过期 `TYPE_` 死键区时，
单次调用返回 0 候选；淘汰路径随即记录 `no_candidates` 并拒绝写入 OOM，尽管库内仍有
存活可淘汰 key。

本次仅加固采样/淘汰路径，不改变 TTL 语义、淘汰策略、maxmemory 口径或复制协议。

## 2. Pre-fix 判别证据

新增 `internal/store/sample_keys_test.go` 的
`TestSampleKeysSkipsDeadPrefixBeyondBudget`：写入 1200 个 1s TTL key 与 5 个持久 key，
等待过期后单次调用 `SampleKeys(5, false)`。

118 编译容器 `-race` 结果：**FAIL** —— `5 != 0`（预算 1024 全落在死键区，返回 0 候选）。

## 3. 实现

- `internal/store/sample.go`：`SampleKeys` 在初始预算耗尽且当前 `out` 为空时，将本轮
  扫描预算提升至上限 8192 继续扫描（含回绕段），仍保持单次扫描有界；一旦找到候选或
  达到上限即停止。常规场景预算不变。
- `internal/server/maxmemory_eviction.go`：淘汰路径在 `SampleKeys` 返回 0 候选时有限
  重试（共 4 次调用，游标继续前进），覆盖死键区超过单次 8192 扫描上限的情况，避免存在
  可淘汰 key 时误报 `no_candidates`。
- 新增 server 级守卫 `TestMaxmemoryEvictionSkipsLongDeadPrefix`：8300 个连续过期死键
  超过单次 8192 上限，验证淘汰重试能采到后续存活 key、`evicted_keys>0` 且写入不 OOM。

## 4. 验证（118 编译容器，全部 `-race`）

| 门禁 | 结果 |
|---|---|
| pre-fix `TestSampleKeysSkipsDeadPrefixBeyondBudget` | FAIL（5 != 0） |
| post-fix 定向 `TestSampleKeys*` + `TestMaxmemoryEviction*`（store+server） | PASS，exit 0 |
| `internal/store` + `internal/server` 全包（`-p=1 -count=1`） | PASS，exit 0 |
| `cmd/integration` 目标 `TestMaxmemory*` / `TestCompatKeyEvictionAfterEXPIRE` | PASS，exit 0 |
| gofmt / `go fix -diff` / `go vet` | 0 / 无 diff / 0 |
| golangci-lint 生产 / `.golangci-test.yml` | 0 issues / 0 issues |
| `go tool govulncheck ./...` | No vulnerabilities found |

## 5. 边界

- 单次 `SampleKeys` 仍有 8192 原始键扫描上限；超过上限的极端死键区依赖淘汰路径 4 次
  有限重试（约 4×8192）覆盖，而不是无界全库扫描，避免 OOM 路径长尾延迟。
- 不改变 `volatileOnly` 过滤语义、LRU/TTL 排序近似边界与 noeviction 行为。
- 已进入 v8.66.0 发版候选；发版时另补 tag/GHA 与部署记录。
