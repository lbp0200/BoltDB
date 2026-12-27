package backup

import (
	"compress/gzip"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/store"
)

// RDBBackupManager RDB格式备份管理器
type RDBBackupManager struct {
	store *store.BotreonStore

	maxRDBSnapshots   atomic.Int64
	snapshotsPruned   atomic.Int64
	snapshotPruneErrs atomic.Int64
}

// NewRDBBackupManager 创建新的RDB备份管理器
func NewRDBBackupManager(store *store.BotreonStore) *RDBBackupManager {
	return &RDBBackupManager{
		store: store,
	}
}

// Backup 执行RDB备份
func (rbm *RDBBackupManager) Backup(backupDir string) (string, error) {
	// 创建备份目录
	if err := os.MkdirAll(backupDir, 0750); err != nil {
		return "", fmt.Errorf("create backup directory failed: %w", err)
	}

	// 生成备份文件名
	timestamp := time.Now().Format("20060102_150405")
	backupFile := filepath.Join(backupDir, fmt.Sprintf("dump_%s.rdb", timestamp))

	// 流式写临时文件：避免 BGSAVE 在同进程堆中构造完整 RDB []byte，
	// 尤其是 save 频率高且启用 maxmemory 时，快照缓冲会把 Alloc 瞬时推高。
	// 成功关闭并 rename 后才暴露目标文件；失败仅清理临时文件，不留下半份 RDB。
	tmpFile, err := os.CreateTemp(backupDir, ".dump-*.rdb.tmp")
	if err != nil {
		return "", fmt.Errorf("create temporary RDB file failed: %w", err)
	}
	committed := false
	defer func() {
		_ = tmpFile.Close()
		if !committed {
			_ = os.Remove(tmpFile.Name())
		}
	}()
	// BGSAVE 无绑定偏移，但 RDB 生成仍需 snapshotMu 写栅栏：managed 模式 View
	// 读最新版本（无 MVCC 快照隔离），并发写/淘汰删除（均持读锁）会使 TYPE_
	// 与值读到不同时间点，甚至报 Key not found（实测后台保存失败）。
	rbm.store.SnapshotMuLock()
	err = replication.GenerateRDBToWriter(rbm.store, tmpFile)
	rbm.store.SnapshotMuUnlock()
	if err != nil {
		return "", fmt.Errorf("generate RDB failed: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return "", fmt.Errorf("close RDB file failed: %w", err)
	}
	if err := os.Rename(tmpFile.Name(), backupFile); err != nil {
		return "", fmt.Errorf("rename RDB file failed: %w", err)
	}
	committed = true
	info, err := os.Stat(backupFile)
	if err != nil {
		return "", fmt.Errorf("stat RDB file failed: %w", err)
	}

	rbm.pruneOldSnapshots(backupDir, backupFile)
	logger.Logger.Info().
		Str("backup_file", backupFile).
		Int64("size", info.Size()).
		Msg("RDB备份完成")

	return backupFile, nil
}

// BackupWithCompression 执行压缩RDB备份
func (rbm *RDBBackupManager) BackupWithCompression(backupDir string) (string, error) {
	// 创建备份目录
	if err := os.MkdirAll(backupDir, 0750); err != nil {
		return "", fmt.Errorf("create backup directory failed: %w", err)
	}

	// 生成备份文件名
	timestamp := time.Now().Format("20060102_150405")
	backupFile := filepath.Join(backupDir, fmt.Sprintf("dump_%s.rdb.gz", timestamp))

	// 与流式备份同样持 snapshotMu 写栅栏，避免并发写/删除造成撕裂快照。
	rbm.store.SnapshotMuLock()
	rdbData, err := replication.GenerateRDB(rbm.store)
	rbm.store.SnapshotMuUnlock()
	if err != nil {
		return "", fmt.Errorf("generate RDB failed: %w", err)
	}

	// 创建目标文件
	f, err := os.OpenFile(filepath.Clean(backupFile), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return "", fmt.Errorf("create backup file failed: %w", err)
	}
	defer func() { _ = f.Close() }()

	// 使用 gzip 压缩写入
	gzWriter, err := gzip.NewWriterLevel(f, gzip.DefaultCompression)
	if err != nil {
		return "", fmt.Errorf("create gzip writer failed: %w", err)
	}

	if _, err := gzWriter.Write(rdbData); err != nil {
		return "", fmt.Errorf("write compressed data failed: %w", err)
	}

	if err := gzWriter.Close(); err != nil {
		return "", fmt.Errorf("close gzip writer failed: %w", err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close compressed RDB file failed: %w", err)
	}

	rbm.pruneOldSnapshots(backupDir, backupFile)
	logger.Logger.Info().
		Str("backup_file", backupFile).
		Int("original_size", len(rdbData)).
		Msg("压缩RDB备份完成")

	return backupFile, nil
}

// GetBackupInfo 获取备份信息
func (rbm *RDBBackupManager) GetBackupInfo(backupFile string) (map[string]any, error) {
	backupFile = filepath.Clean(backupFile)
	file, err := os.Open(backupFile)
	if err != nil {
		logger.Logger.Error().Err(err).Str("backup_file", backupFile).Msg("open backup file failed")
		return nil, fmt.Errorf("open backup file failed: %w", err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			logger.Logger.Error().Err(err).Str("backup_file", backupFile).Msg("failed to close backup file")
		}
	}()

	info := make(map[string]any)

	// 获取文件信息
	fileInfo, err := file.Stat()
	if err != nil {
		logger.Logger.Error().Err(err).Str("backup_file", backupFile).Msg("get file info failed")
		return nil, fmt.Errorf("get file info failed: %w", err)
	}

	info["size"] = fileInfo.Size()
	info["mod_time"] = fileInfo.ModTime()
	info["path"] = backupFile
	info["format"] = "RDB"

	return info, nil
}

// ListRDBBackups 列出RDB备份（包括 .rdb 和 .rdb.gz 文件）
func ListRDBBackups(backupDir string) ([]string, error) {
	files, err := os.ReadDir(backupDir)
	if err != nil {
		logger.Logger.Error().Err(err).Str("backup_dir", backupDir).Msg("read backup directory failed")
		return nil, fmt.Errorf("read backup directory failed: %w", err)
	}

	backups := []string{}
	for _, file := range files {
		if file.IsDir() {
			continue
		}
		ext := filepath.Ext(file.Name())
		if ext == ".rdb" || ext == ".gz" && filepath.Ext(file.Name()[:len(file.Name())-3]) == ".rdb" {
			backups = append(backups, filepath.Join(backupDir, file.Name()))
		}
	}

	return backups, nil
}
