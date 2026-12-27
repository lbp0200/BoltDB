package server

import (
	"math"
	"runtime"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
)

// oomCommandError 对齐 Redis 8.2.1 实测 OOM 报错文案（maxmemory + noeviction）。
const oomCommandError = "OOM command not allowed when used memory > 'maxmemory'."

// oomExemptWriteCommands 是写命令中不因 OOM 被拒绝的子集：
// 对齐 Redis 8.2.1 COMMAND INFO 中「write 但无 denyoom 标志」的命令（实测得出）——
// 纯删除/过期/元数据类命令与 PUBLISH 等不增长内存的写命令。
// 未列入此表的写命令（含 JSON.* / TS.* / XNACK / XCFGSET 等扩展）在超限时一律 OOM。
var oomExemptWriteCommands = map[string]bool{
	"BLMPOP": true, "BLPOP": true, "BRPOP": true, "BZMPOP": true, "BZPOPMAX": true,
	"BZPOPMIN": true, "DEL": true, "EXPIRE": true, "EXPIREAT": true,
	"FLUSHALL": true, "FLUSHDB": true, "GETDEL": true, "GETEX": true, "HDEL": true,
	"LMPOP": true, "LPOP": true, "LREM": true, "LTRIM": true, "MIGRATE": true,
	"MOVE": true, "PERSIST": true, "PEXPIRE": true, "PEXPIREAT": true, "PUBLISH": true,
	"RENAME": true, "RENAMENX": true, "RPOP": true, "SMOVE": true, "SPOP": true,
	"SREM": true, "SWAPDB": true, "UNLINK": true, "VREM": true, "VSETATTR": true,
	"XACK": true, "XACKDEL": true, "XAUTOCLAIM": true, "XCLAIM": true, "XDEL": true,
	"XDELEX": true, "XGROUP": true, "XREADGROUP": true, "XTRIM": true, "ZMPOP": true,
	"ZPOPMAX": true, "ZPOPMIN": true, "ZREM": true, "ZREMRANGEBYLEX": true,
	"ZREMRANGEBYRANK": true, "ZREMRANGEBYSCORE": true,
}

// parseMemoryBytes 解析 Redis 内存值：非负整数 + 可选单位（k/m/g/t，可带 b）。
// 返回字节数与是否合法；负值/非法数字/溢出/空串均非法。
func parseMemoryBytes(s string) (int64, bool) {
	lower := strings.ToLower(strings.TrimSpace(s))
	if lower == "" {
		return 0, false
	}
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		mult   int64
	}{
		{"kb", 1024},
		{"mb", 1024 * 1024},
		{"gb", 1024 * 1024 * 1024},
		{"tb", 1024 * 1024 * 1024 * 1024},
		{"k", 1024},
		{"m", 1024 * 1024},
		{"g", 1024 * 1024 * 1024},
		{"t", 1024 * 1024 * 1024 * 1024},
		{"b", 1},
	} {
		if strings.HasSuffix(lower, u.suffix) {
			lower = lower[:len(lower)-len(u.suffix)]
			mult = u.mult
			break
		}
	}
	if lower == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(lower, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/mult {
		return 0, false
	}
	return n * mult, true
}

// usedMemoryBytes 返回 Go 运行时堆对象字节数（对齐 INFO memory used_memory 的 Alloc 口径）。
func (h *Handler) usedMemoryBytes() int64 {
	if h.memoryBytesFn != nil {
		return h.memoryBytesFn()
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.Alloc)
}

// memoryOverLimit 报告已用内存是否超过 maxmemory（未设置/为 0 时恒 false）。
func (h *Handler) memoryOverLimit() bool {
	limit := h.maxMemoryBytes.Load()
	if limit <= 0 {
		return false
	}
	return h.usedMemoryBytes() > limit
}

// isOOMCommand 报告该命令在当前内存状态下应被 OOM 拒绝：
// 仅写命令、非豁免写命令、且 used_memory > maxmemory。
func (h *Handler) isOOMCommand(cmd string) bool {
	if h.maxMemoryBytes.Load() <= 0 {
		return false
	}
	if !isWriteCommand(cmd) || oomExemptWriteCommands[cmd] {
		return false
	}
	return h.memoryOverLimit()
}

// checkOOMCommand 对齐 Redis processCommand 的 denyoom 检查：超限时返回 OOM 错误。
//
// 仅 noeviction 策略在此实时判定；淘汰策略的准入已在取 SnapshotMuRLock 之前由
// admitCommandMemory 完成（先同步淘汰、淘汰后仍超限才拒绝）。这里不再按实时
// MemStats 复判，避免并发写者在淘汰与准入之间抬高 Alloc 造成误判 OOM。
func (h *Handler) checkOOMCommand(cmd string) proto.RESP {
	if evictionPolicy(h.evictionPolicy.Load()) != policyNoEviction {
		return nil
	}
	if h.isOOMCommand(cmd) {
		return proto.NewError(oomCommandError)
	}
	return nil
}
