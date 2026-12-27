package backup

import (
	"fmt"
	"os"
	"strings"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/store"
)

const (
	LoadLatestRDBModeOff       = "off"
	LoadLatestRDBModeOnStartup = "on-startup"
)

// ParseLoadLatestRDBMode 解析启动恢复模式。空值等价 off；on-startup 只在下一次
// 进程启动且物理空库时生效，不在 CONFIG SET 时立即加载。
func ParseLoadLatestRDBMode(value string) (string, bool) {
	mode := strings.ToLower(value)
	if mode == "" {
		mode = LoadLatestRDBModeOff
	}
	if mode != LoadLatestRDBModeOff && mode != LoadLatestRDBModeOnStartup {
		return "", false
	}
	return mode, true
}

// RestoreLatestRDBOnStartup 在启用且目标库没有物理用户键时加载最新受管 RDB。
// 非空库只跳过；无快照、读取失败、预验失败或目标加载失败均返回错误，由启动方Fail-fast。
func (rm *RestoreManager) RestoreLatestRDBOnStartup(
	backupDir string,
	enabled bool,
) (string, bool, error) {
	if !enabled {
		return "", false, nil
	}
	hasUserKey, err := rm.store.HasAnyUserKey()
	if err != nil {
		return "", false, fmt.Errorf("check empty store before RDB restore failed: %w", err)
	}
	if hasUserKey {
		logger.Logger.Info().Msg("load-latest-rdb：本地库非空，跳过快照恢复")
		return "", false, nil
	}

	latest, err := LatestRDBSnapshot(backupDir)
	if err != nil {
		return "", false, err
	}
	rdbData, err := readRDBFileData(latest)
	if err != nil {
		return "", false, fmt.Errorf("read startup RDB %s failed: %w", latest, err)
	}
	if err := validateStartupRDB(rdbData); err != nil {
		return "", false, fmt.Errorf("validate startup RDB %s failed: %w", latest, err)
	}
	if err := replication.LoadRDBWithStore(rdbData, rm.store); err != nil {
		return "", false, fmt.Errorf("load startup RDB %s failed: %w", latest, err)
	}
	logger.Logger.Info().Str("rdb_file", latest).Msg("load-latest-rdb：启动快照恢复完成")
	return latest, true, nil
}

// validateStartupRDB 先在独立临时库完整加载，避免损坏快照在目标空库留下
// 部分恢复数据。仅启动显式开启时付出这次额外解析与临时存储成本。
func validateStartupRDB(data []byte) error {
	tmpDir, err := os.MkdirTemp("", "boltdb-startup-rdb-validate-*")
	if err != nil {
		return fmt.Errorf("create RDB validation directory failed: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	validationStore, err := store.NewBotreonStore(tmpDir)
	if err != nil {
		return fmt.Errorf("create RDB validation store failed: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = validationStore.Close()
		}
	}()
	if err := replication.LoadRDBWithStore(data, validationStore); err != nil {
		return err
	}
	if err := validationStore.Close(); err != nil {
		return fmt.Errorf("close RDB validation store failed: %w", err)
	}
	closed = true
	return nil
}
