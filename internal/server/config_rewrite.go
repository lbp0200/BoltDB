package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/BurntSushi/toml"
	edit "github.com/pelletier/go-toml/v2/unstable/edit"

	"github.com/lbp0200/BoltDB/internal/acl"
)

// rewriteConfig 实现 CONFIG REWRITE（尽量对齐 Redis 8.2.1）：
//   - 未通过 -config 启动时保持 Redis 错误文案（调用方返回）。
//   - 回写当前生效配置：slowlog-*/maxmemory/maxmemory-policy/max-rdb-snapshots/save/appendonly 写入
//     [server]，masteruser/masterauth 与运行态 REPLICAOF 写入 [replication]（effective-config
//     快照，2026-12-23 第三波）；保留配置其余内容/注释。
//   - inline ACL 模式（未配置 aclfile）额外把当前用户表以 canonical `user ...` 行回写
//     [acl].users；aclfile 模式不写 users、不触碰 aclfile。
func (h *Handler) rewriteConfig() error {
	if h.ConfigPath == "" {
		return errors.New("The server is running without a config file")
	}
	// 锁外采集生效值：masterAuthConfig/runtimeConfigValue 内部自锁 configMu，
	// 若在持锁期间调用会重入死锁，故先采集再持锁写文件。
	writes := h.gatherEffectiveConfigWrites()
	var userLines []string
	if h.ACLFile == "" {
		userLines = h.ensureACL().UserLines()
		if err := acl.ValidateUserLines(getACLCatalog(), userLines); err != nil {
			return fmt.Errorf("invalid generated ACL users: %w", err)
		}
	}
	h.configMu.Lock()
	defer h.configMu.Unlock()
	data, err := os.ReadFile(h.ConfigPath)
	if err != nil {
		return err
	}
	doc, err := edit.Parse(data)
	if err != nil {
		return fmt.Errorf("failed to parse config file: %w", err)
	}
	for _, w := range writes {
		if err := doc.Set(w.path, w.val); err != nil {
			return fmt.Errorf("rewrite %v: %w", w.path, err)
		}
	}
	if h.ACLFile == "" {
		if err := doc.Set([]string{"acl", "users"}, userLines); err != nil {
			return err
		}
	}
	out := doc.Bytes()
	// 先用启动时同一个 TOML 解析器校验结果，避免写出无法加载的配置。
	var probe map[string]any
	if _, err := toml.Decode(string(out), &probe); err != nil {
		return fmt.Errorf("rewritten config failed validation: %w", err)
	}
	if _, err := edit.Parse(out); err != nil {
		return fmt.Errorf("rewritten config failed TOML round-trip: %w", err)
	}
	return writeConfigAtomic(h.ConfigPath, out)
}

// configWrite 是一条生效配置回写（TOML 路径 + 值）。
type configWrite struct {
	path []string
	val  any
}

// gatherEffectiveConfigWrites 采集当前生效的运行态配置（调用方不得持 configMu，
// 因 masterAuthConfig/runtimeConfigValue 内部自锁）。slowlog-* 以整数写入；其余以字符串。
// backlog-size 为退役 no-op，无 TOML 字段，不回写。
func (h *Handler) gatherEffectiveConfigWrites() []configWrite {
	sl := h.ensureSlowlog()
	masterUser, masterAuth := h.masterAuthConfig()
	writes := []configWrite{
		{[]string{"server", "slowlog-log-slower-than"}, sl.threshold.Load()},
		{[]string{"server", "slowlog-max-len"}, sl.maxLen.Load()},
		{[]string{"server", "maxmemory"}, h.runtimeConfigValue("maxmemory")},
		{[]string{"server", "maxmemory-resident"}, h.runtimeConfigValue("maxmemory-resident")},
		{[]string{"server", "maxmemory-strict"}, h.runtimeConfigValue("maxmemory-strict")},
		{[]string{"server", "maxmemory-clients"}, h.runtimeConfigValue("maxmemory-clients")},
		{[]string{"server", "maxmemory-policy"}, h.runtimeConfigValue("maxmemory-policy")},
		{[]string{"server", "maxmemory-samples"}, h.runtimeConfigValue("maxmemory-samples")},
		{[]string{"server", "max-rdb-snapshots"}, h.runtimeConfigValue("max-rdb-snapshots")},
		{[]string{"server", "load-latest-rdb"}, h.runtimeConfigValue("load-latest-rdb")},
		{[]string{"server", "save"}, h.runtimeConfigValue("save")},
		{[]string{"server", "appendonly"}, h.runtimeConfigValue("appendonly")},
		{[]string{"server", "sanitize-dump-payload"}, h.runtimeConfigValue("sanitize-dump-payload")},
		{[]string{"replication", "masteruser"}, masterUser},
		{[]string{"replication", "masterauth"}, masterAuth},
	}
	if h.Replication != nil && h.Replication.IsSlave() {
		writes = append(writes, configWrite{[]string{"replication", "replicaof"}, h.Replication.GetMasterAddr()})
	}
	return writes
}

func writeConfigAtomic(path string, data []byte) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	mode := info.Mode().Perm()
	if mode == 0 {
		mode = 0600
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".boltdb-config-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(mode); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
