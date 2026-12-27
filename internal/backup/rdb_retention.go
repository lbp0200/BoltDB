package backup

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
)

// SetMaxRDBSnapshots 设置成功备份后保留的受管 RDB 快照数；0 表示不限制。
// 配置入口保证非负，直接调用时负数也按 0 处理，避免意外删除。
func (rbm *RDBBackupManager) SetMaxRDBSnapshots(keep int64) {
	if keep < 0 {
		keep = 0
	}
	rbm.maxRDBSnapshots.Store(keep)
}

// RDBSnapshotRetentionStats 返回累计成功清理的快照数与清理错误数。
func (rbm *RDBBackupManager) RDBSnapshotRetentionStats() (int64, int64) {
	return rbm.snapshotsPruned.Load(), rbm.snapshotPruneErrs.Load()
}

type rdbSnapshotCandidate struct {
	path    string
	name    string
	modTime time.Time
}

// pruneOldSnapshots 只在一次完整备份成功提交后运行。当前文件始终保留，
// 再从其余受管快照中按 mtime 保留较新的 keep-1 个；清理失败不影响已成功的备份。
func (rbm *RDBBackupManager) pruneOldSnapshots(backupDir, currentFile string) {
	keep := rbm.maxRDBSnapshots.Load()
	if keep <= 0 {
		return
	}
	entries, err := os.ReadDir(backupDir)
	if err != nil {
		rbm.recordSnapshotPruneError(backupDir, err)
		return
	}

	currentFile = filepath.Clean(currentFile)
	candidates := []rdbSnapshotCandidate{}
	for _, entry := range entries {
		if entry.IsDir() || !isManagedRDBSnapshot(entry.Name()) {
			continue
		}
		path := filepath.Join(backupDir, entry.Name())
		if filepath.Clean(path) == currentFile {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			rbm.recordSnapshotPruneError(path, err)
			continue
		}
		if !info.Mode().IsRegular() {
			continue
		}
		candidates = append(candidates, rdbSnapshotCandidate{
			path:    path,
			name:    entry.Name(),
			modTime: info.ModTime(),
		})
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].modTime.Equal(candidates[j].modTime) {
			return candidates[i].name > candidates[j].name
		}
		return candidates[i].modTime.After(candidates[j].modTime)
	})

	removed := int64(0)
	for i, candidate := range candidates {
		if int64(i) < keep-1 {
			continue
		}
		if err := os.Remove(candidate.path); err != nil {
			rbm.recordSnapshotPruneError(candidate.path, err)
			continue
		}
		removed++
	}
	if removed > 0 {
		rbm.snapshotsPruned.Add(removed)
		logger.Logger.Info().
			Str("backup_dir", backupDir).
			Int64("keep", keep).
			Int64("removed", removed).
			Msg("RDB snapshot retention completed")
	}
}

func (rbm *RDBBackupManager) recordSnapshotPruneError(path string, err error) {
	rbm.snapshotPruneErrs.Add(1)
	logger.Logger.Warn().Err(err).Str("path", path).Msg("RDB snapshot retention cleanup failed")
}

func isManagedRDBSnapshot(name string) bool {
	if !strings.HasPrefix(name, "dump_") {
		return false
	}
	return strings.HasSuffix(name, ".rdb") || strings.HasSuffix(name, ".rdb.gz")
}
