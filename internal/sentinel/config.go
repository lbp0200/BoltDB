package sentinel

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ConfigProvider 配置提供者
type ConfigProvider struct {
	sentinel *Sentinel
}

// NewConfigProvider 创建新的配置提供者
func NewConfigProvider(sentinel *Sentinel) *ConfigProvider {
	return &ConfigProvider{
		sentinel: sentinel,
	}
}

// GetMasterAddrByName 根据名称获取主节点地址
func (cp *ConfigProvider) GetMasterAddrByName(name string) (string, error) {
	master := cp.sentinel.GetMaster(name)
	if master == nil {
		return "", fmt.Errorf("master %s not found", name)
	}

	return master.GetAddr(), nil
}

// GetMasters 获取所有主节点信息
func (cp *ConfigProvider) GetMasters() []map[string]string {
	masters := cp.sentinel.GetAllMasters()
	result := make([]map[string]string, 0, len(masters))

	for name, master := range masters {
		host, port := splitAddr(master.GetAddr())
		info := map[string]string{
			"name":                    name,
			"ip":                      host,
			"port":                    port,
			"runid":                   "",
			"flags":                   master.GetState(),
			"link-pending-commands":   "0",
			"link-refcount":           "1",
			"last-ping-sent":          "0",
			"last-ok-ping-reply":      "0",
			"last-ping-reply":         "0",
			"down-after-milliseconds": strconv.FormatInt(master.downAfter.Milliseconds(), 10),
			"info-refresh":            "0",
			"role-reported":           "master",
			"role-reported-time":      "0",
			"config-epoch":            strconv.FormatInt(cp.sentinel.GetConfigEpoch(), 10),
			"num-slaves":              strconv.Itoa(len(master.GetSlaves())),
			"num-other-sentinels":     strconv.Itoa(len(master.sentinels)),
			"quorum":                  strconv.Itoa(master.quorum),
			"failover-timeout":        "180000",
			"parallel-syncs":          "1",
		}
		result = append(result, info)
	}

	return result
}

// GetSlaves 获取主节点的所有从节点
func (cp *ConfigProvider) GetSlaves(masterName string) []map[string]string {
	master := cp.sentinel.GetMaster(masterName)
	if master == nil {
		return nil
	}

	slaves := master.GetSlaves()
	result := make([]map[string]string, 0, len(slaves))

	for _, slave := range slaves {
		host, port := splitAddr(slave.GetAddr())
		masterHost, masterPort := splitAddr(master.GetAddr())
		info := map[string]string{
			"name":                    slave.ID,
			"ip":                      host,
			"port":                    port,
			"runid":                   "",
			"flags":                   strings.Join(slave.Flags, ","),
			"link-pending-commands":   "0",
			"link-refcount":           "1",
			"last-ping-sent":          "0",
			"last-ok-ping-reply":      "0",
			"last-ping-reply":         "0",
			"down-after-milliseconds": "5000",
			"info-refresh":            "0",
			"role-reported":           "slave",
			"role-reported-time":      "0",
			"master-link-down-time":   "0",
			"master-link-status":      "ok",
			"master-host":             masterHost,
			"master-port":             masterPort,
			"slave-priority":          "100",
			"slave-repl-offset":       strconv.FormatInt(slave.GetOffset(), 10),
		}
		result = append(result, info)
	}

	return result
}

// splitAddr 解析 host:port（支持 IPv6），格式非法时整串作为 host。
func splitAddr(addr string) (host, port string) {
	if h, p, err := net.SplitHostPort(addr); err == nil {
		return h, p
	}
	return addr, ""
}
