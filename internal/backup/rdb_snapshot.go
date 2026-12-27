package backup

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// RDBSnapshotInfo 是受管 RDB 快照的只读元数据（运维工具/启动恢复共用选择逻辑）。
type RDBSnapshotInfo struct {
	Name    string
	Path    string
	Size    int64
	ModTime time.Time
}

// ListManagedRDBSnapshots 列出备份目录中受管完整快照，按 mtime 从新到旧排序，
// mtime 相同时按文件名降序，与启动恢复选择 latest 的顺序一致。
func ListManagedRDBSnapshots(backupDir string) ([]RDBSnapshotInfo, error) {
	entries, err := os.ReadDir(backupDir)
	if err != nil {
		return nil, fmt.Errorf("read RDB backup directory failed: %w", err)
	}
	snapshots := make([]RDBSnapshotInfo, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !isManagedRDBSnapshot(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, fmt.Errorf("stat RDB snapshot %s failed: %w", entry.Name(), err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		snapshots = append(snapshots, RDBSnapshotInfo{
			Name:    entry.Name(),
			Path:    filepath.Join(backupDir, entry.Name()),
			Size:    info.Size(),
			ModTime: info.ModTime(),
		})
	}
	slices.SortFunc(snapshots, func(a, b RDBSnapshotInfo) int {
		if byTime := b.ModTime.Compare(a.ModTime); byTime != 0 {
			return byTime
		}
		return cmp.Compare(b.Name, a.Name)
	})
	return snapshots, nil
}

// LatestRDBSnapshot 返回 mtime 最新的受管 RDB 快照路径。
func LatestRDBSnapshot(backupDir string) (string, error) {
	snapshots, err := ListManagedRDBSnapshots(backupDir)
	if err != nil {
		return "", err
	}
	if len(snapshots) == 0 {
		return "", fmt.Errorf("no managed RDB snapshot found in %s", backupDir)
	}
	return snapshots[0].Path, nil
}

// ValidateRDBSnapshot 读取指定快照并在独立临时 Badger 库中完整加载验证，
// 不修改快照文件，也不触碰运行中的实例或数据目录。
func ValidateRDBSnapshot(path string) error {
	rdbData, err := readRDBFileData(filepath.Clean(path))
	if err != nil {
		return err
	}
	return validateStartupRDB(rdbData)
}
