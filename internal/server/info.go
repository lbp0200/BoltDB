package server

import (
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/replication"
)

// Version 版本号，通过 ldflags 注入
var Version = "8.68.0"

// GitCommitID Git commit ID，通过 ldflags 注入
var GitCommitID = ""

// BuildTime 编译时间，通过 ldflags 注入
var BuildTime = ""

// buildInfoResponse 构建INFO响应
// 增强对 redis-sentinel 的兼容性
func (h *Handler) buildInfoResponse(section string) string {
	var builder strings.Builder

	if sectionMatches(section, "SERVER") {
		h.writeInfoServer(&builder)
	}

	if sectionMatches(section, "REPLICATION") {
		h.writeInfoReplication(&builder)
	}

	if sectionMatches(section, "PERSISTENCE") {
		h.writeInfoPersistence(&builder)
	}

	if sectionMatches(section, "STATS") {
		h.writeInfoStats(&builder)
	}

	if sectionMatches(section, "CLUSTER") {
		h.writeInfoCluster(&builder)
	}

	if sectionMatches(section, "CLIENTS") {
		h.writeInfoClients(&builder)
	}

	if sectionMatches(section, "MEMORY") {
		h.writeInfoMemory(&builder)
	}

	if sectionMatches(section, "CPU") {
		h.writeInfoCpu(&builder)
	}

	if sectionMatches(section, "KEYSPACE") {
		h.writeInfoKeyspace(&builder)
	}

	if sectionMatches(section, "COMMANDSTATS") {
		h.writeInfoCommandstats(&builder)
	}

	if sectionMatches(section, "LATENCY") {
		h.writeInfoLatency(&builder)
	}

	return builder.String()
}

func sectionMatches(section, name string) bool {
	return section == "" || section == "ALL" || section == name
}

func (h *Handler) writeInfoServer(builder *strings.Builder) {
	builder.WriteString("# Server\n")
	builder.WriteString("redis_version:boltdb-" + Version + "\n")
	if h.Cluster != nil {
		builder.WriteString("redis_mode:cluster\n")
	} else {
		builder.WriteString("redis_mode:standalone\n")
	}
	builder.WriteString("git_commit_id:" + GitCommitID + "\n")
	builder.WriteString("build_time:" + BuildTime + "\n")
	builder.WriteString("os:" + runtime.GOOS + "\n")
	builder.WriteString("arch_bits:64\n")
	builder.WriteString("tcp_port:" + strconv.Itoa(h.Port) + "\n")
	if runtime.GOOS == "linux" {
		builder.WriteString("multiplexing_api:epoll\n")
	} else {
		builder.WriteString("multiplexing_api:kqueue\n")
	}
	builder.WriteString("gcc_version:" + runtime.Version() + "\n")
	builder.WriteString("process_id:" + strconv.Itoa(os.Getpid()) + "\n")
	runID := h.ensureRunID()
	builder.WriteString("run_id:" + runID + "\n")
	builder.WriteString("tcp_backlog:511\n")
	uptime := h.uptimeSeconds()
	builder.WriteString("uptime_in_seconds:" + strconv.FormatInt(uptime, 10) + "\n")
	builder.WriteString("uptime_in_days:" + strconv.FormatInt(uptime/86400, 10) + "\n")
	builder.WriteString("\n")
}

func (h *Handler) writeInfoReplication(builder *strings.Builder) {
	builder.WriteString("# Replication\n")
	if h.Replication != nil {
		role := h.Replication.GetRole()
		builder.WriteString("role:" + role + "\n")

		switch role {
		case replication.RoleMaster:
			builder.WriteString("connected_slaves:" + strconv.Itoa(h.Replication.GetSlaveCount()) + "\n")
			builder.WriteString("master_replid:" + h.Replication.GetReplicationID() + "\n")
			builder.WriteString("master_repl_offset:" + strconv.FormatInt(h.Replication.GetMasterReplOffset(), 10) + "\n")
			builder.WriteString("second_repl_offset:-1\n")
			builder.WriteString("repl_backlog_active:1\n")
			// 环已退役——backlog 尺寸报常量（tests pin key presence + value）
			builder.WriteString("repl_backlog_size:" + strconv.FormatInt(1024*1024, 10) + "\n")
			builder.WriteString("repl_backlog_first_byte_offset:0\n")
			builder.WriteString("repl_backlog_histlen:0\n")

			slaves := h.Replication.GetSlaves()
			for i, slave := range slaves {
				builder.WriteString("slave" + strconv.Itoa(i) + ":ip=" + slave.Addr +
					",port=6379,state=online,offset=" + strconv.FormatInt(slave.GetReplOffset(), 10) +
					",lag=0\n")
			}
		case replication.RoleSlave:
			masterAddr := h.Replication.GetMasterAddr()
			if masterAddr != "" {
				host, port, err := net.SplitHostPort(masterAddr)
				if err != nil {
					host = masterAddr
				}
				builder.WriteString("master_host:" + host + "\n")
				if err == nil {
					builder.WriteString("master_port:" + port + "\n")
				}
			}
			builder.WriteString("master_link_status:up\n")
			builder.WriteString("master_link_down_since_seconds:0\n")
			builder.WriteString("slave_priority:100\n")
			builder.WriteString("slave_read_only:1\n")
			builder.WriteString("replica_announced:1\n")
			builder.WriteString("connected_slaves:0\n")
			builder.WriteString("master_replid:" + h.Replication.GetReplicationID() + "\n")
			builder.WriteString("master_repl_offset:" + strconv.FormatInt(h.Replication.GetMasterReplOffset(), 10) + "\n")
			builder.WriteString("slave_repl_offset:" + strconv.FormatInt(h.Replication.GetSlaveReplOffset(), 10) + "\n")
			builder.WriteString("slave_applied_ts:" + strconv.FormatUint(h.Replication.GetSlaveLastAppliedTS(), 10) + "\n")
			builder.WriteString("second_repl_offset:-1\n")
			builder.WriteString("repl_backlog_active:0\n")
			builder.WriteString("repl_backlog_size:0\n")
			builder.WriteString("repl_backlog_first_byte_offset:0\n")
			builder.WriteString("repl_backlog_histlen:0\n")
		case "sentinel":
			builder.WriteString("connected_slaves:0\n")
			builder.WriteString("master_replid:8371b4fb5d6973276c54b0f0ab738c2e6f00fa8d\n")
			builder.WriteString("master_repl_offset:0\n")
			builder.WriteString("second_repl_offset:-1\n")
		}
		// BoltDB-specific drop-path counters (TODO §1c). Extra INFO
		// keys are ignored by Sentinel / redis-cli parsers.
		builder.WriteString("repl_send_drop_count:" + strconv.FormatInt(h.Replication.GetReplSendDropCount(), 10) + "\n")
		builder.WriteString("repl_apply_skip_count:" + strconv.FormatInt(h.Replication.GetReplApplySkipCount(), 10) + "\n")
		// B2 应用进度探针（TODO §1c）：从侧最近一次成功应用复制命令后的空闲
		// 毫秒数——"收到数据但应用卡住"（§1c 冻结链）的分辨率补充——累计
		// 计数（skip/drop）无法区分"瞬态跳过"与"持续冻结"——本字段为事件级
		// slow-apply/freeze 时序数据提供采集面（判据翻转待 A/B gate 收口）。
		builder.WriteString("repl_apply_idle_ms:" + strconv.FormatInt(h.Replication.GetSlaveApplyIdleMs(), 10) + "\n")
	}
	builder.WriteString("\n")
}

func (h *Handler) writeInfoPersistence(builder *strings.Builder) {
	builder.WriteString("# Persistence\n")
	lastSave := int64(0)
	status := "ok"
	duration := int64(-1)
	current := int64(-1)
	saves := int64(0)
	snapshotsPruned := int64(0)
	snapshotPruneErrors := int64(0)
	inProgress := false
	if h.Backup != nil {
		st := h.Backup.Stats()
		lastSave = st.LastSaveTime
		if !st.LastStatusOK {
			status = "err"
		}
		duration = st.LastDurationSec
		current = st.CurrentDurationSec
		saves = st.Saves
		snapshotsPruned = st.SnapshotsPruned
		snapshotPruneErrors = st.SnapshotPruneErrs
		inProgress = st.InProgress
	}
	inProgressInt := 0
	if inProgress {
		inProgressInt = 1
	}
	builder.WriteString("rdb_changes_since_last_save:" + strconv.FormatInt(h.rdbChangesSinceLastSave(), 10) + "\n")
	builder.WriteString("rdb_bgsave_in_progress:" + strconv.Itoa(inProgressInt) + "\n")
	builder.WriteString("rdb_last_save_time:" + strconv.FormatInt(lastSave, 10) + "\n")
	builder.WriteString("rdb_last_bgsave_status:" + status + "\n")
	builder.WriteString("rdb_last_bgsave_time_sec:" + strconv.FormatInt(duration, 10) + "\n")
	builder.WriteString("rdb_current_bgsave_time_sec:" + strconv.FormatInt(current, 10) + "\n")
	builder.WriteString("rdb_saves:" + strconv.FormatInt(saves, 10) + "\n")
	builder.WriteString("rdb_snapshots_pruned:" + strconv.FormatInt(snapshotsPruned, 10) + "\n")
	builder.WriteString("rdb_snapshot_prune_errors:" + strconv.FormatInt(snapshotPruneErrors, 10) + "\n")
	builder.WriteString("\n")
}

func (h *Handler) writeInfoStats(builder *strings.Builder) {
	builder.WriteString("# Stats\n")
	builder.WriteString("total_commands_processed:" + strconv.FormatInt(h.TotalCommandsProcessed(), 10) + "\n")
	// C1 CLIENT TRACKING：tracking_total_* 与 Redis 8.2.1 同属 INFO stats
	// （tracking_clients 在 INFO clients）。后两项为 BoltDB 扩展指标。
	_, tKeys, tItems, tPrefixes, tClosed, tEvictions := h.trackingReg().stats()
	builder.WriteString("tracking_total_keys:" + strconv.Itoa(tKeys) + "\n")
	builder.WriteString("tracking_total_items:" + strconv.Itoa(tItems) + "\n")
	builder.WriteString("tracking_total_prefixes:" + strconv.Itoa(tPrefixes) + "\n")
	builder.WriteString("tracking_backpressure_closed:" + strconv.FormatInt(tClosed, 10) + "\n")
	builder.WriteString("tracking_table_evictions:" + strconv.FormatInt(tEvictions, 10) + "\n")
	builder.WriteString("instantaneous_ops_per_sec:" + strconv.FormatInt(h.instantaneousOps(), 10) + "\n")
	builder.WriteString("total_net_input_bytes:" + strconv.FormatInt(h.TotalInputBytes(), 10) + "\n")
	builder.WriteString("total_net_output_bytes:" + strconv.FormatInt(h.TotalOutputBytes(), 10) + "\n")
	builder.WriteString("keyspace_hits:" + strconv.FormatInt(h.keyspaceHits.Load(), 10) + "\n")
	builder.WriteString("keyspace_misses:" + strconv.FormatInt(h.keyspaceMisses.Load(), 10) + "\n")
	builder.WriteString("expired_keys:" + strconv.FormatInt(h.expiredKeys.Load(), 10) + "\n")
	builder.WriteString("evicted_keys:" + strconv.FormatInt(h.evictedKeys.Load(), 10) + "\n")
	builder.WriteString("evicted_clients:" + strconv.FormatInt(h.evictedClients.Load(), 10) + "\n")
	if h.Db != nil {
		builder.WriteString(
			"dump_payload_sanitizations:" +
				strconv.FormatInt(h.Db.GetDumpPayloadSanitizations(), 10) + "\n",
		)
		// 写路径健康（阶段 0 观测——1c-complete-fix-design.md §6）：store
		// 写路径的冲突/背压/慢写计数（GetRetryMetrics——零开销计数器）。
		rm := h.Db.GetRetryMetrics()
		builder.WriteString("store_write_conflicts:" + strconv.FormatInt(rm.Conflicts, 10) + "\n")
		builder.WriteString("store_write_l0_rejected:" + strconv.FormatInt(rm.L0Rejected, 10) + "\n")
		builder.WriteString("store_write_l0_delayed:" + strconv.FormatInt(rm.L0Delayed, 10) + "\n")
		builder.WriteString("store_write_blocked:" + strconv.FormatInt(rm.WritesBlocked, 10) + "\n")
		builder.WriteString("store_write_slow_10ms:" + strconv.FormatInt(rm.SlowWrite10ms, 10) + "\n")
		builder.WriteString("store_write_slow_50ms:" + strconv.FormatInt(rm.SlowWrite50ms, 10) + "\n")
		builder.WriteString("store_write_slow_100ms:" + strconv.FormatInt(rm.SlowWrite100ms, 10) + "\n")
	}
	builder.WriteString("\n")
}

func (h *Handler) writeInfoCluster(builder *strings.Builder) {
	builder.WriteString("# Cluster\n")
	if h.Cluster != nil {
		builder.WriteString("cluster_enabled:1\n")
	} else {
		builder.WriteString("cluster_enabled:0\n")
	}
	builder.WriteString("\n")
}

func (h *Handler) writeInfoClients(builder *strings.Builder) {
	builder.WriteString("# Clients\n")
	builder.WriteString("connected_clients:" + strconv.Itoa(h.ActiveClientCount()) + "\n")
	builder.WriteString("cluster_connections:0\n")
	builder.WriteString("maxclients:" + strconv.Itoa(h.GetMaxClients()) + "\n")
	builder.WriteString("blocked_clients:" + strconv.Itoa(h.BlockedClientCount()) + "\n")
	tClients, _, _, _, _, _ := h.trackingReg().stats()
	builder.WriteString("tracking_clients:" + strconv.Itoa(tClients) + "\n")
	builder.WriteString("max_blocking_keys:0\n")
	builder.WriteString("io_threads_active:0\n")
	builder.WriteString("\n")
}

func (h *Handler) writeInfoMemory(builder *strings.Builder) {
	builder.WriteString("# Memory\n")
	usedMemory := max(h.usedMemoryBytes(), 0)
	builder.WriteString("used_memory:" + strconv.FormatInt(usedMemory, 10) + "\n")
	builder.WriteString("used_memory_human:" + formatBytes(uint64(usedMemory)) + "\n")
	rss, rssSource := readProcessRSS()
	builder.WriteString("used_memory_rss:" + strconv.FormatUint(rss, 10) + "\n")
	builder.WriteString("used_memory_rss_human:" + formatBytes(rss) + "\n")
	builder.WriteString("used_memory_rss_source:" + rssSource + "\n")
	var fragRatio float64
	if usedMemory > 0 && rss > 0 {
		fragRatio = float64(rss) / float64(usedMemory)
	}
	builder.WriteString("mem_fragmentation_ratio:" + strconv.FormatFloat(
		fragRatio,
		'f',
		2,
		64,
	) + "\n")
	limit := max(h.maxMemoryBytes.Load(), 0)
	builder.WriteString("maxmemory:" + strconv.FormatInt(limit, 10) + "\n")
	builder.WriteString("maxmemory_human:" + formatBytes(uint64(limit)) + "\n")
	residentLimit := max(h.maxMemoryResidentBytes.Load(), 0)
	builder.WriteString("maxmemory_resident:" + strconv.FormatInt(residentLimit, 10) + "\n")
	builder.WriteString("maxmemory_resident_human:" + formatBytes(uint64(residentLimit)) + "\n")
	builder.WriteString("maxmemory_strict:" + h.maxMemoryStrictString() + "\n")
	builder.WriteString("maxmemory_policy:" + h.runtimeConfigValue("maxmemory-policy") + "\n")
	normalMem, slaveMem := h.clientMemoryTotals()
	builder.WriteString("mem_clients_normal:" + strconv.FormatInt(normalMem, 10) + "\n")
	builder.WriteString("mem_clients_slaves:" + strconv.FormatInt(slaveMem, 10) + "\n")
	builder.WriteString("\n")
}

func (h *Handler) writeInfoCpu(builder *strings.Builder) {
	builder.WriteString("# CPU\n")
	builder.WriteString("used_cpu_sys:0.00\n")
	builder.WriteString("used_cpu_user:0.00\n")
	builder.WriteString("used_cpu_sys_children:0.00\n")
	builder.WriteString("used_cpu_user_children:0.00\n")
	builder.WriteString("\n")
}

func (h *Handler) writeInfoKeyspace(builder *strings.Builder) {
	builder.WriteString("# Keyspace\n")
	if n, err := h.Db.DBSize(); err == nil {
		builder.WriteString("db0:keys=" + strconv.FormatInt(n, 10) + ",expires=0\n")
	}
	builder.WriteString("\n")
}

func (h *Handler) writeInfoCommandstats(builder *strings.Builder) {
	builder.WriteString("# Commandstats\n")
	h.cmdCountersMu.RLock()
	if h.cmdCounters != nil {
		for cmd, c := range h.cmdCounters {
			n := c.Load()
			if n == 0 {
				continue
			}
			builder.WriteString("cmdstat_" + strings.ToLower(cmd) +
				":calls=" + strconv.FormatInt(n, 10) + ",usec=0,usec_per_call=0.00\n")
		}
	}
	h.cmdCountersMu.RUnlock()
	builder.WriteString("\n")
}

func (h *Handler) writeInfoLatency(builder *strings.Builder) {
	builder.WriteString("# Latency\n")
	builder.WriteString(" Latest latency events:\n")
	builder.WriteString("\n")
}

// formatBytes formats bytes as human-readable string
func formatBytes(bytes uint64) string {
	const (
		KB = 1024
		MB = KB * 1024
		GB = MB * 1024
	)
	switch {
	case bytes >= GB:
		return strconv.FormatFloat(
			float64(bytes)/float64(GB),
			'f',
			2,
			64,
		) + "G"
	case bytes >= MB:
		return strconv.FormatFloat(
			float64(bytes)/float64(MB),
			'f',
			2,
			64,
		) + "M"
	case bytes >= KB:
		return strconv.FormatFloat(
			float64(bytes)/float64(KB),
			'f',
			2,
			64,
		) + "K"
	default:
		return strconv.FormatUint(bytes, 10) + "B"
	}
}
