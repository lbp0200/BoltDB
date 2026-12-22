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

// rewriteConfig 实现 CONFIG REWRITE：
//   - 未通过 -config 启动时保持 Redis 错误文案（调用方返回）。
//   - inline ACL 模式（未配置 aclfile）把当前用户表以 canonical `user ...` 行回写
//     [acl].users，保留配置其余内容/注释（pelletier unstable/edit 只重写该 value）。
//   - aclfile 模式只校验并原子回写配置文件本身，不改 aclfile、不写 users。
func (h *Handler) rewriteConfig() error {
	h.configMu.Lock()
	defer h.configMu.Unlock()
	if h.ConfigPath == "" {
		return errors.New("The server is running without a config file")
	}
	data, err := os.ReadFile(h.ConfigPath)
	if err != nil {
		return err
	}
	doc, err := edit.Parse(data)
	if err != nil {
		return fmt.Errorf("failed to parse config file: %w", err)
	}
	if h.ACLFile == "" {
		lines := h.ensureACL().UserLines()
		if err := acl.ValidateUserLines(getACLCatalog(), lines); err != nil {
			return fmt.Errorf("invalid generated ACL users: %w", err)
		}
		if err := doc.Set([]string{"acl", "users"}, lines); err != nil {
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
