package server

import (
	"maps"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// sanitizeDumpPayloadDefault 是 BoltDB 的 sanitize-dump-payload 出厂默认值：
// "yes"（Redis 默认 "no"）。BoltDB 选择默认开启 RESTORE payload 深度完整性校验
// 作为健壮性基线（声明的安全增强偏差，见 docs/plans/sanitize-payload-restore-integrity.md）。
const sanitizeDumpPayloadDefault = "yes"

// runtimeConfigDefaults 是无活态存储的 CONFIG 参数出厂默认值（与 Redis 对齐）。
var runtimeConfigDefaults = map[string]string{
	"maxmemory":               "0",
	"maxmemory-resident":      "0",
	"maxmemory-strict":        "no",
	"maxmemory-clients":       "0",
	"maxmemory-samples":       "5",
	"max-rdb-snapshots":       "0",
	"load-latest-rdb":         backup.LoadLatestRDBModeOff,
	"tracking-table-max-keys": "1000000",
	"maxmemory-policy":        "noeviction",
	"save":                    defaultSaveRulesValue,
	"appendonly":              "no",
	"backlog-size":            "1048576",
	"sanitize-dump-payload":   sanitizeDumpPayloadDefault,
}

// ensureRuntimeConfig 懒初始化运行态配置 map（拷贝默认值）。
func (h *Handler) ensureRuntimeConfig() map[string]string {
	h.configMu.Lock()
	defer h.configMu.Unlock()
	if h.runtimeConfig == nil {
		h.runtimeConfig = make(map[string]string, len(runtimeConfigDefaults))
		maps.Copy(h.runtimeConfig, runtimeConfigDefaults)
	}
	return h.runtimeConfig
}

// InitRuntimeConfig 以启动配置覆盖运行态默认值（main 加载 TOML 后调用）。
func (h *Handler) InitRuntimeConfig(vals map[string]string) {
	rc := h.ensureRuntimeConfig()
	h.configMu.Lock()
	for k, v := range vals {
		// save 允许显式空串（关闭自动保存）；其余参数空串表示未配置。
		if _, ok := runtimeConfigDefaults[k]; ok && (v != "" || k == "save") {
			rc[k] = v
		}
	}
	if h.Db != nil {
		h.Db.SetSanitizeDumpPayloadMode(rc["sanitize-dump-payload"])
	}
	if bytes, ok := parseMemoryBytes(rc["maxmemory"]); ok {
		rc["maxmemory"] = strconv.FormatInt(bytes, 10)
		h.maxMemoryBytes.Store(bytes)
	}
	if residentBytes, ok := parseMemoryBytes(rc["maxmemory-resident"]); ok {
		rc["maxmemory-resident"] = strconv.FormatInt(residentBytes, 10)
		h.maxMemoryResidentBytes.Store(residentBytes)
	} else {
		// R4b：启动配置里的非法 resident 限额——告警并回退 0（禁用）。
		logger.Logger.Warn().Str("maxmemory_resident", rc["maxmemory-resident"]).
			Msg("maxmemory-resident 非法（需内存值），已回退 0（禁用）")
		rc["maxmemory-resident"] = "0"
		h.maxMemoryResidentBytes.Store(0)
	}
	if strict, ok := canonicalYesNoConfig(rc["maxmemory-strict"]); ok {
		rc["maxmemory-strict"] = strict
		h.maxMemoryStrict.Store(strict == "yes")
	} else {
		// R4b：启动配置里的非法 strict 模式——告警并回退 no。
		logger.Logger.Warn().Str("maxmemory_strict", rc["maxmemory-strict"]).
			Msg("maxmemory-strict 非法（需 yes/no），已回退 no")
		rc["maxmemory-strict"] = "no"
		h.maxMemoryStrict.Store(false)
	}
	if pol, ok := parseEvictionPolicy(strings.ToLower(rc["maxmemory-policy"])); ok {
		rc["maxmemory-policy"] = pol.name()
	} else {
		// C2 P2：启动配置里的不支持策略（含 LFU/未知）——告警并回退 noeviction。
		logger.Logger.Warn().Str("maxmemory_policy", rc["maxmemory-policy"]).
			Msg("maxmemory-policy 不支持（LFU 未实现），已回退 noeviction")
		rc["maxmemory-policy"] = "noeviction"
	}
	if n, err := strconv.Atoi(rc["maxmemory-samples"]); err != nil || n < 1 || n > 64 {
		logger.Logger.Warn().Str("maxmemory_samples", rc["maxmemory-samples"]).
			Msg("maxmemory-samples 非法（需 1..64），已回退 5")
		rc["maxmemory-samples"] = "5"
	}
	if canon, _, ok := canonicalMaxMemoryClientsValue(rc["maxmemory-clients"]); ok {
		rc["maxmemory-clients"] = canon
	}
	maxRDBSnapshots, ok := parseMaxRDBSnapshots(rc["max-rdb-snapshots"])
	if !ok {
		logger.Logger.Warn().Str("max_rdb_snapshots", rc["max-rdb-snapshots"]).
			Msg("max-rdb-snapshots 非法（需非负整数），已回退 0（不限制）")
		maxRDBSnapshots = 0
	}
	rc["max-rdb-snapshots"] = strconv.FormatInt(maxRDBSnapshots, 10)
	if h.Backup != nil {
		h.Backup.SetMaxRDBSnapshots(maxRDBSnapshots)
	}
	loadLatestRDBMode, ok := backup.ParseLoadLatestRDBMode(rc["load-latest-rdb"])
	if !ok {
		logger.Logger.Warn().Str("load_latest_rdb", rc["load-latest-rdb"]).
			Msg("load-latest-rdb 非法（需 off/on-startup），已回退 off")
		loadLatestRDBMode = backup.LoadLatestRDBModeOff
	}
	rc["load-latest-rdb"] = loadLatestRDBMode
	h.applySaveConfig(rc)
	h.configMu.Unlock()
	// 需在释放 configMu 后调用（内部读取 runtimeConfigValue）。
	h.clientMemoryConfigChanged()
	h.applyMaxMemoryPolicyConfig()
	h.saveConfigChanged()
}

func (h *Handler) runtimeConfigValue(key string) string {
	rc := h.ensureRuntimeConfig()
	h.configMu.Lock()
	defer h.configMu.Unlock()
	return rc[key]
}

func (h *Handler) setRuntimeConfigValue(key, val string) {
	rc := h.ensureRuntimeConfig()
	h.configMu.Lock()
	defer h.configMu.Unlock()
	rc[key] = val
}

func parseMaxRDBSnapshots(value string) (int64, bool) {
	n, err := strconv.ParseInt(value, 10, 64)
	return n, err == nil && n >= 0
}

// canonicalYesNoConfig 规范化 yes/no 配置值（大小写不敏感，忽略首尾空白）；
// 非法值返回 false。
func canonicalYesNoConfig(value string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "yes":
		return "yes", true
	case "no":
		return "no", true
	default:
		return "", false
	}
}

// configGetAll 返回 BoltDB 支持的可查询配置项（name, value 对）。
// Redis 有数百项，BoltDB 仅暴露这些；CONFIG GET <pattern> 用 glob 匹配此集合。
// slowlog-*/masteruser/masterauth 读活态存储；其余读 runtimeConfig（CONFIG SET 生效值）。
func (h *Handler) configGetAll() [][2]string {
	sl := h.ensureSlowlog()
	masterUser, masterAuth := h.masterAuthConfig()
	return [][2]string{
		{"save", h.runtimeConfigValue("save")},
		{"appendonly", h.runtimeConfigValue("appendonly")},
		{"maxmemory", h.runtimeConfigValue("maxmemory")},
		{"maxmemory-resident", h.runtimeConfigValue("maxmemory-resident")},
		{"maxmemory-strict", h.runtimeConfigValue("maxmemory-strict")},
		{"maxmemory-clients", h.runtimeConfigValue("maxmemory-clients")},
		{"maxmemory-policy", h.runtimeConfigValue("maxmemory-policy")},
		{"maxmemory-samples", h.runtimeConfigValue("maxmemory-samples")},
		{"max-rdb-snapshots", h.runtimeConfigValue("max-rdb-snapshots")},
		{"load-latest-rdb", h.runtimeConfigValue("load-latest-rdb")},
		{"tracking-table-max-keys", h.runtimeConfigValue("tracking-table-max-keys")},
		{"sanitize-dump-payload", h.runtimeConfigValue("sanitize-dump-payload")},
		{"masteruser", masterUser},
		{"masterauth", masterAuth},
		{"slowlog-log-slower-than", strconv.FormatInt(sl.threshold.Load(), 10)},
		{"slowlog-max-len", strconv.FormatInt(sl.maxLen.Load(), 10)},
	}
}

// configGetRESP 把 name/value 对编码为 CONFIG GET 响应：RESP3 为 Map，RESP2 为扁平数组。
func (h *Handler) configGetRESP(state *connState, pairs [][2]string) proto.RESP {
	if state.respVersion == 3 {
		elems := make([]proto.RESP, 0, len(pairs)*2)
		for _, p := range pairs {
			elems = append(elems,
				proto.NewBulkString([]byte(p[0])),
				proto.NewBulkString([]byte(p[1])),
			)
		}
		return &proto.Map{Elems: elems}
	}
	args := make([][]byte, 0, len(pairs)*2)
	for _, p := range pairs {
		args = append(args, []byte(p[0]), []byte(p[1]))
	}
	return &proto.Array{Args: args}
}

// handleCONFIG 实现 CONFIG 命令
func (h *Handler) handleCONFIG(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return arityError("config")
	}
	subcommand := strings.ToUpper(string(args[0]))
	switch subcommand {
	case "GET":
		// CONFIG GET <pattern> [<pattern> ...]：至少一个 pattern，glob 匹配。
		if len(args) < 2 {
			return arityError("config|get")
		}
		all := h.configGetAll()
		matched := [][2]string{}
		seen := map[string]bool{}
		for _, pat := range args[1:] {
			p := strings.ToLower(string(pat))
			for _, kv := range all {
				if seen[kv[0]] {
					continue
				}
				if store.GlobMatch(p, kv[0]) {
					matched = append(matched, kv)
					seen[kv[0]] = true
				}
			}
		}
		return h.configGetRESP(state, matched)
	case "SET":
		if len(args) < 3 {
			return arityError("config|set")
		}
		param := strings.ToLower(string(args[1]))
		val := string(args[2])
		switch param {
		case "slowlog-log-slower-than":
			us, err := strconv.ParseInt(val, 10, 64)
			if err != nil {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'slowlog-log-slower-than') - argument couldn't be parsed into an integer")
			}
			h.ensureSlowlog().setThreshold(us)
		case "slowlog-max-len":
			n, err := strconv.Atoi(val)
			if err != nil {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'slowlog-max-len') - argument couldn't be parsed into an integer")
			}
			h.ensureSlowlog().setMaxLen(n)
		case "maxmemory":
			bytes, ok := parseMemoryBytes(val)
			if !ok {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'maxmemory') - argument must be a memory value")
			}
			// C2.1：生效上限（noeviction），CONFIG GET/REWRITE 存 Redis 规范化字节数。
			h.setRuntimeConfigValue("maxmemory", strconv.FormatInt(bytes, 10))
			h.maxMemoryBytes.Store(bytes)
			// C2 P1：maxmemory 变化会影响百分比形式 maxmemory-clients 的限额。
			h.clientMemoryConfigChanged()
			// C2 P2：淘汰策略下限额下调立即淘汰（对齐 Redis CONFIG SET maxmemory）。
			h.maybeEvictForMemory()
		case "maxmemory-resident":
			bytes, ok := parseMemoryBytes(val)
			if !ok {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'maxmemory-resident') - " +
					"argument must be a memory value")
			}
			h.setRuntimeConfigValue("maxmemory-resident", strconv.FormatInt(bytes, 10))
			h.maxMemoryResidentBytes.Store(bytes)
			// 与 maxmemory 一致：淘汰策略下限额下调立即同步淘汰。
			h.maybeEvictForMemory()
		case "maxmemory-strict":
			canon, ok := canonicalYesNoConfig(val)
			if !ok {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'maxmemory-strict') - " +
					"argument(s) must be one of the following: no, yes")
			}
			h.setRuntimeConfigValue("maxmemory-strict", canon)
			h.maxMemoryStrict.Store(canon == "yes")
		case "maxmemory-clients":
			canon, pctErr, ok := canonicalMaxMemoryClientsValue(val)
			if !ok {
				if pctErr {
					return proto.NewError(maxMemoryClientsErrPct)
				}
				return proto.NewError(maxMemoryClientsErrMemPct)
			}
			h.setRuntimeConfigValue("maxmemory-clients", canon)
			h.clientMemoryConfigChanged()
		case "max-rdb-snapshots":
			n, ok := parseMaxRDBSnapshots(val)
			if !ok {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'max-rdb-snapshots') - argument must be a non-negative integer")
			}
			h.setRuntimeConfigValue(param, strconv.FormatInt(n, 10))
			if h.Backup != nil {
				h.Backup.SetMaxRDBSnapshots(n)
			}
		case "load-latest-rdb":
			mode, ok := backup.ParseLoadLatestRDBMode(val)
			if !ok {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'load-latest-rdb') - argument(s) must be one of the following: off, on-startup")
			}
			h.setRuntimeConfigValue(param, mode)
			logger.Logger.Info().Str("mode", mode).Msg("load-latest-rdb 仅在下一次进程启动时生效")
		case "tracking-table-max-keys":
			n, err := strconv.Atoi(val)
			if err != nil || n <= 0 {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'tracking-table-max-keys') - argument must be a positive integer")
			}
			h.setRuntimeConfigValue(param, val)
			h.trackingReg().setMaxKeys(n)
		case "maxmemory-policy":
			// C2 P2：支持 noeviction + lru/random/ttl 五种淘汰策略；LFU 明确未实现并拒绝。
			pol, ok := parseEvictionPolicy(strings.ToLower(val))
			if !ok {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'maxmemory-policy') - argument must be one of: noeviction, allkeys-lru, volatile-lru, allkeys-random, volatile-random, volatile-ttl")
			}
			h.setRuntimeConfigValue(param, pol.name())
			h.applyMaxMemoryPolicyConfig()
		case "maxmemory-samples":
			n, err := strconv.Atoi(val)
			if err != nil {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'maxmemory-samples') - argument couldn't be parsed into an integer")
			}
			if n < 1 || n > 64 {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'maxmemory-samples') - argument must be between 1 and 64 inclusive")
			}
			h.setRuntimeConfigValue(param, strconv.Itoa(n))
			h.evictionSamples.Store(int64(n))
		case "save":
			// C3：校验并规范化 save 规则（对齐 Redis 8.2.1 setConfigSaveOption）。
			canon, _, ok := parseSaveRulesValue(val)
			if !ok {
				return proto.NewError(saveConfigErrInvalid)
			}
			h.setRuntimeConfigValue("save", canon)
			h.saveConfigChanged()
		case "appendonly":
			// AOF 未实现：只接受 no；yes 明确拒绝，不静默伪装已启用。
			canon, ok := canonicalAppendOnlyValue(val)
			if !ok {
				return proto.NewError(appendOnlyConfigErr)
			}
			if canon == "yes" {
				return proto.NewError(appendOnlyUnsupported)
			}
			h.setRuntimeConfigValue("appendonly", "no")
		case "backlog-size":
			// Known no-op config: accepted for client compatibility.
			// backlog-size 曾控制复制环大小——S2 backlog 退役后无实际存储，保留为 no-op。
			// 记录生效值供 CONFIG GET / CONFIG REWRITE 持久化（与 Redis 对齐）。
			h.setRuntimeConfigValue(param, val)
		case "masteruser", "masterauth":
			// 运行时更新从节点主认证（单参更新保留另一参数当前值）。
			user, pass := h.masterAuthConfig()
			if param == "masteruser" {
				user = val
			} else {
				pass = val
			}
			h.setMasterAuthConfig(user, pass)
		case "sanitize-dump-payload":
			lower := strings.ToLower(val)
			if lower != "no" && lower != "yes" && lower != "clients" {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'sanitize-dump-payload') - " +
					"argument(s) must be one of the following: no, yes, clients")
			}
			h.setRuntimeConfigValue("sanitize-dump-payload", lower)
			if h.Db != nil {
				h.Db.SetSanitizeDumpPayloadMode(lower)
			}
		default:
			return proto.NewError("ERR Unknown option or number of arguments for CONFIG SET - '" + param + "'")
		}
		return proto.OK
	case "RESETSTAT":
		// CONFIG RESETSTAT：重置 INFO 统计计数器。BoltDB 统计为只读派生值，
		// 无独立可重置计数器，按 Redis 形式返回 OK。
		return proto.OK
	case "REWRITE":
		if h.ConfigPath == "" {
			return proto.NewError("ERR The server is running without a config file")
		}
		if err := h.rewriteConfig(); err != nil {
			return proto.NewError("ERR " + err.Error())
		}
		return proto.OK
	case "HELP":
		return &proto.Array{Args: [][]byte{
			[]byte("CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:"),
			[]byte("GET <pattern> [<pattern> ...]"),
			[]byte("    Return parameters matching the glob-style <pattern> and their values."),
			[]byte("SET <directive> <value> [<directive> <value> ...]"),
			[]byte("    Set configuration directives to the given values."),
			[]byte("RESETSTAT"),
			[]byte("    Reset statistics reported by INFO."),
			[]byte("REWRITE"),
			[]byte("    Rewrite the configuration file (not supported: no config file)."),
			[]byte("HELP"),
			[]byte("    Print this help."),
		}}
	default:
		return unknownSubcommand(string(args[0]), "CONFIG")
	}
}
