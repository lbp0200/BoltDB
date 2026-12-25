package server

import (
	"maps"
	"strconv"
	"strings"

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
	"tracking-table-max-keys": "1000000",
	"maxmemory-policy":        "noeviction",
	"save":                    "",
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
	defer h.configMu.Unlock()
	for k, v := range vals {
		if _, ok := runtimeConfigDefaults[k]; ok && v != "" {
			rc[k] = v
		}
	}
	if h.Db != nil {
		h.Db.SetSanitizeDumpPayloadMode(rc["sanitize-dump-payload"])
	}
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
		{"maxmemory-policy", h.runtimeConfigValue("maxmemory-policy")},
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

// isMemoryValue 校验 Redis 内存值形式：整数 + 可选单位后缀（k/m/g/t，可带 b）。
func isMemoryValue(s string) bool {
	if s == "" {
		return false
	}
	lower := strings.ToLower(s)
	// 去掉单位后缀
	for _, suf := range []string{"kb", "mb", "gb", "tb", "k", "m", "g", "t", "b"} {
		if strings.HasSuffix(lower, suf) {
			lower = lower[:len(lower)-len(suf)]
			break
		}
	}
	if lower == "" {
		return false
	}
	_, err := strconv.ParseInt(lower, 10, 64)
	return err == nil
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
			if !isMemoryValue(val) {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'maxmemory') - argument must be a memory value")
			}
			// 接受但不强制（BoltDB 由 BadgerDB 管理内存）；记录生效值供 REWRITE 回写。
			h.setRuntimeConfigValue("maxmemory", val)
		case "tracking-table-max-keys":
			n, err := strconv.Atoi(val)
			if err != nil || n <= 0 {
				return proto.NewError("ERR CONFIG SET failed (possibly related to argument 'tracking-table-max-keys') - argument must be a positive integer")
			}
			h.setRuntimeConfigValue(param, val)
			h.trackingReg().setMaxKeys(n)
		case "maxmemory-policy", "backlog-size", "save", "appendonly":
			// Known no-op configs: accepted for client compatibility.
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
