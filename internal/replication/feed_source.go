package replication

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/store"
)

// parseCommandEvents 解析 RESP 命令流为逐命令参数切片（全参数——feed 值源对齐用）。
// 与 backlog 序列化（serializeCommand）互逆——命令事件 = backlog 全窗口字节的事件级
// 切分（a4 §10 附7 feed 传输设计——协议相位值源 = backlog 影子事件对齐的全命令）。
func parseCommandEvents(data []byte) [][]string {
	out := [][]string{}
	i := 0
	for i < len(data) {
		if data[i] != '*' {
			break
		}
		i++ // past '*'
		var nArgs int
		digits := i
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
		for d := digits; d < i; d++ {
			nArgs = nArgs*10 + int(data[d]-'0')
		}
		if i >= len(data) {
			break
		}
		if data[i] != '\r' {
			break
		}
		if i+1 >= len(data) || data[i+1] != '\n' {
			break
		}
		i += 2 // past count line '\r\n'
		args := []string{}
		for a := 0; a < nArgs && i < len(data); a++ {
			if data[i] != '$' {
				break
			}
			i++ // past '$'
			for i < len(data) && data[i] != '\r' {
				i++
			}
			i += 2 // past length '\r\n'
			argStart := i
			for i < len(data) && (data[i] != '\r' || i+1 >= len(data) || data[i+1] != '\n') {
				i++
			}
			args = append(args, string(data[argStart:i]))
			i += 2 // past arg '\r\n'
		}
		if len(args) >= 1 {
			out = append(out, args)
		}
	}
	return out
}

// parseReplLogValue 解析 log 键值（D4 全重放命令——encodePropagateCommand/StringArgs
// 产物——RESP 编码）为命令参数——零对齐 feed 值源（无需 backlog 事件对齐——并发
// commit 序 vs append 序分叉问题消失——每个 log 键携带自身完整命令）。
func parseReplLogValue(logValue []byte) ([]string, error) {
	idArgs := parseCommandEvents(logValue)
	if len(idArgs) != 1 || len(idArgs[0]) < 1 {
		return nil, fmt.Errorf("unparseable repl log value %q", string(logValue))
	}
	// 零参命令白名单（FLUSHDB/FLUSHALL——仅命令名无参数）：FlushDB 清库传播帧
	// 的 log 键值为 "*1\r\n$7\r\nFLUSHDB\r\n"——len==1 合法（2026-09-08 FLUSHDB
	// 传播回归修复）。NOOP 墓碑帧同理（ts 占位——从侧跳过执行但推进水位——
	// 无帧的 ts 即空洞会卡死 feed 游标）。其余单参命令（无键的 PING 等）仍视为
	// 参数不足报错。
	if len(idArgs[0]) < 2 {
		cmd := strings.ToUpper(idArgs[0][0])
		if cmd != "FLUSHDB" && cmd != "FLUSHALL" && cmd != "NOOP" {
			return nil, fmt.Errorf("unparseable repl log value %q", string(logValue))
		}
	}
	return idArgs[0], nil
}

// FeedEntriesFrom 按请求 ts 增量构造 REPLLOG wire 条目（master 侧发送面的读取基础）：
// 值源 = log 键自身值（D4——全重放命令——零对齐——无 backlog 事件读取/对齐）——并发
// 写者下 commit 序 vs append 序分叉问题消失（D4 前该分叉导致错误关联——2026-09-04
// 规模验证 missing=2499——对齐硬化 528c236 为过渡安全网——D4 全族落地后退役）。
// 读取经 store.ReplLogEntriesFrom(since) 增量 seek（replLogKey(since) 定位首个
// ts>=since 的日志键——O(log N) seek + 顺序迭代——非 O(n) 全量扫描——backlog 退役
// 尾项：增量续传源切 log-key 的读侧）。
// verifyFeedTSContinuity 验证 log 键条目的 ts 逐条严格连续（KVrocks「迭代器离散
// 即断开」模式——2026-09-06）：中间跳变（log 键缺失/删除）→ 明确错误——调用方
// 断开从侧触发重连（可见性——而非静默推进游标跳过空洞帧导致从侧静默少 apply——
// lost 开放项同族加固）。首条不校验（since/logStartTS 边界合法 gap——补发路径的
// since 恒 ≥ logStartTS——但首条边界不设硬断言避免误报）。
func verifyFeedTSContinuity(entries []store.ReplLogEntry) error {
	for i := 1; i < len(entries); i++ {
		if entries[i].TS != entries[i-1].TS+1 {
			return fmt.Errorf("feed log ts gap at ts=%d (expected %d): log 键空洞——断开从侧重连",
				entries[i].TS, entries[i-1].TS+1)
		}
	}
	return nil
}

func (rm *ReplicationManager) FeedEntriesFrom(since uint64) ([][]string, error) {
	// done-前缀读（TODO §9 真修）：先读连续完成水位 done，再以 done 为 readTs 上界扫
	// [since, done]。一切 ≤ done 的 ts 在水位读到时早已提交可见（commitTS 同步提交 +
	// End 恒在返回后），读集按构造稠密——in-flight ts 恒大于 done，不可见、无瞬时空洞。
	// done < since 时读集为空（等提交推进水位——返回空，不报错、不记 drop）。
	done := rm.store.ReplLogDoneTS()
	entries, err := rm.store.ReplLogEntriesRange(since, done)
	if err != nil {
		return nil, err
	}
	if err := verifyFeedTSContinuity(entries); err != nil {
		return nil, err
	}
	out := make([][]string, 0, len(entries))
	for i := range entries {
		args, err := parseReplLogValue(entries[i].Value)
		if err != nil {
			return nil, fmt.Errorf("feed value parse at ts=%d: %w", entries[i].TS, err)
		}
		out = append(out, feedEntryArgs(entries[i].TS, args))
	}
	return out, nil
}

// FeedSlave 对处于 feed 模式的从侧增量发送 REPLLOG wire 条目（S2 backlog 退役首步——
// 实际流发送）：FeedEntriesFrom(feedSinceTS) 构造增量（log 键 ts 升序 + D4 全重放值
// 全命令——零对齐值源）→ 逐条序列化发送（REPLLOG 帧——SendCommand）→ 游标推进到
// 最后已发条目的 ts+1（ts 严格升序——下次增量续传）。非 feed 模式从侧返回 nil（走
// backlog 字节路径——PropagateCommand 分支）。
// 字节双轨说明：feed 帧（REPLLOG <ts> <cmd>...）字节与 backlog 命令字节不同——feed
// 模式从侧 lastOffset 允许漂移——停滞判据以 ts 形式为准（masterTS==0 旧主字节兜底
// 不受影响——feed 模式要求 ts 化主从）。读取已转 ReplLogEntriesFrom 增量 seek
// （O(log N) seek——非全量扫描——见 FeedEntriesFrom）。
//
// 并发正确性（TODO §6 修复——a4 §10 附8.1 选项 1）：本方法的「读游标 → 发送 →
// 推进」三步在 feedMu 内原子（每从侧游标锁——feedSinceTS 读-发-推串行化）——
// 否则并发调用（live-push 在 propMu.RLock 内并行 + gap 补发在 propMu 外）可各自
// 读到同一 since → 重发同一 ts 区间 → 从侧无 ts 去重 → 重复 apply（非幂等命令
// 双应用——数据发散——测量 5/5 轮 × 4/4 键复现——slave ≈ 2.3× master）。
// 锁序：feedMu → writeMu（SendCommand 内）——propMu.RLock 外层（live-push 路径）
// 先于 feedMu——现有锁无反向——无死锁环。
func (rm *ReplicationManager) FeedSlave(slave *SlaveConnection) error {
	if !slave.FeedIsEnabled() {
		return nil
	}
	slave.feedMu.Lock()
	defer slave.feedMu.Unlock()
	since := slave.FeedSinceTS()
	entries, err := rm.FeedEntriesFrom(since)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	for _, args := range entries {
		argBytes := make([][]byte, len(args))
		for j, a := range args {
			argBytes[j] = []byte(a)
		}
		if err := slave.SendCommand(serializeCommand(argBytes), 0); err != nil {
			return err
		}
	}
	// 游标推进到最后已发条目的 ts+1（ts 在 wire 参数索引 1——跳过已发——增量续传）
	lastTS, err := strconv.ParseUint(entries[len(entries)-1][1], 10, 64)
	if err != nil {
		return fmt.Errorf("feed last ts parse: %w", err)
	}
	slave.FeedSetEnabled(true, lastTS+1)
	return nil
}
