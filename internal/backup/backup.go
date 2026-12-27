package backup

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/store"
)

// ErrBackgroundSaveInProgress 表示已有 SAVE/BGSAVE 正在进行（对齐 Redis
// "Background save already in progress"）。
var ErrBackgroundSaveInProgress = errors.New("Background save already in progress")

// SaveStats 是 SAVE/BGSAVE 状态快照（INFO persistence / LASTSAVE / 自动保存调度用）。
type SaveStats struct {
	InProgress         bool
	LastSaveTime       int64
	LastStatusOK       bool
	LastDurationSec    int64
	CurrentDurationSec int64
	Saves              int64
	LastTry            time.Time
	SnapshotsPruned    int64
	SnapshotPruneErrs  int64
}

// BackupManager 统一的备份管理器
type BackupManager struct {
	store     *store.BotreonStore
	badgerMgr *BadgerBackupManager
	rdbMgr    *RDBBackupManager
	backupDir string

	mu             sync.Mutex
	syncInProgress bool
	bgInProgress   bool
	bgStart        time.Time
	lastSaveTime   int64
	lastStatusOK   bool
	lastDuration   int64
	saves          int64
	lastTry        time.Time

	// saveOverride 仅供包内测试精确控制保存阻塞/失败（生产为 nil）。
	saveOverride func() error

	wg sync.WaitGroup
}

// NewBackupManager 创建新的备份管理器。
// 初始 lastSaveTime = 启动时刻（对齐 Redis：服务器启动即视为已保存）。
func NewBackupManager(store *store.BotreonStore, backupDir string) *BackupManager {
	return &BackupManager{
		store:        store,
		badgerMgr:    NewBadgerBackupManager(store.GetDB()),
		rdbMgr:       NewRDBBackupManager(store),
		backupDir:    backupDir,
		lastSaveTime: time.Now().Unix(),
		lastStatusOK: true,
		lastDuration: -1,
	}
}

// runBackup 执行一次实际 RDB 备份并返回文件名。
func (bm *BackupManager) runBackup() (string, error) {
	if bm.saveOverride != nil {
		if err := bm.saveOverride(); err != nil {
			return "", err
		}
		return "override", nil
	}
	return bm.rdbMgr.Backup(bm.backupDir)
}

// Save 同步保存 RDB。
// 与 BGSAVE 互斥：已有后台保存时返回 ErrBackgroundSaveInProgress（对齐 Redis）。
// 失败时不更新 lastSaveTime / lastbgsave_status（对齐 Redis 实测），但计入 rdb_saves。
func (bm *BackupManager) Save() error {
	bm.mu.Lock()
	if bm.bgInProgress || bm.syncInProgress {
		bm.mu.Unlock()
		return ErrBackgroundSaveInProgress
	}
	bm.syncInProgress = true
	bm.saves++
	bm.mu.Unlock()

	backupFile, err := bm.runBackup()

	bm.mu.Lock()
	bm.syncInProgress = false
	if err == nil {
		bm.lastSaveTime = time.Now().Unix()
		bm.lastStatusOK = true
	}
	bm.mu.Unlock()
	if err != nil {
		return err
	}
	logger.Logger.Info().Str("file", backupFile).Msg("RDB backup saved")
	return nil
}

// BGSave 后台保存 RDB（兼容既有调用方）。
func (bm *BackupManager) BGSave(ctx context.Context) error {
	return bm.BGSaveWithCallback(ctx, nil)
}

// BGSaveWithCallback 后台保存 RDB；启动成功立即返回，保存完成后在后台 goroutine
// 中回调 onDone(ok)（供 Handler 扣减 dirty 基线）。同一时刻只允许一个 SAVE/BGSAVE。
// Wait() 会等待后台保存实际完成后才返回，保证 db.Close() 时无 goroutine 访问数据库。
func (bm *BackupManager) BGSaveWithCallback(ctx context.Context, onDone func(bool)) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	bm.mu.Lock()
	if bm.bgInProgress || bm.syncInProgress {
		bm.mu.Unlock()
		return ErrBackgroundSaveInProgress
	}
	start := time.Now()
	bm.bgInProgress = true
	bm.bgStart = start
	bm.lastTry = start
	bm.saves++
	bm.mu.Unlock()

	bm.wg.Go(func() {
		backupFile, err := bm.runBackup()
		ok := err == nil
		end := time.Now()
		bm.mu.Lock()
		bm.bgInProgress = false
		bm.bgStart = time.Time{}
		bm.lastDuration = int64(end.Sub(start).Seconds())
		if ok {
			bm.lastSaveTime = end.Unix()
			bm.lastStatusOK = true
		} else {
			bm.lastStatusOK = false
			logger.Logger.Error().Err(err).Msg("BGSAVE failed")
		}
		bm.mu.Unlock()
		if ok {
			logger.Logger.Info().Str("file", backupFile).Msg("Background RDB backup saved")
		}
		if onDone != nil {
			onDone(ok)
		}
	})
	return nil
}

// Stats 返回保存状态快照。
func (bm *BackupManager) Stats() SaveStats {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	current := int64(-1)
	if bm.bgInProgress {
		current = int64(time.Since(bm.bgStart).Seconds())
	}
	pruned, pruneErrors := bm.rdbMgr.RDBSnapshotRetentionStats()
	return SaveStats{
		InProgress:         bm.bgInProgress,
		LastSaveTime:       bm.lastSaveTime,
		LastStatusOK:       bm.lastStatusOK,
		LastDurationSec:    bm.lastDuration,
		CurrentDurationSec: current,
		Saves:              bm.saves,
		LastTry:            bm.lastTry,
		SnapshotsPruned:    pruned,
		SnapshotPruneErrs:  pruneErrors,
	}
}

// SetMaxRDBSnapshots 更新成功备份后的 RDB 快照保留数，0 表示不限制。
func (bm *BackupManager) SetMaxRDBSnapshots(keep int64) {
	bm.rdbMgr.SetMaxRDBSnapshots(keep)
}

// RDBSnapshotRetentionStats 返回累计清理快照数与清理错误数。
func (bm *BackupManager) RDBSnapshotRetentionStats() (int64, int64) {
	return bm.rdbMgr.RDBSnapshotRetentionStats()
}

// Wait 等待所有后台备份完成
func (bm *BackupManager) Wait() {
	bm.wg.Wait()
}

// LastSave 获取最后保存时间
func (bm *BackupManager) LastSave() int64 {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	return bm.lastSaveTime
}

// BackupBadger 执行BadgerDB备份
func (bm *BackupManager) BackupBadger() (string, error) {
	return bm.badgerMgr.Backup(bm.backupDir)
}

// BackupRDB 执行RDB备份
func (bm *BackupManager) BackupRDB() (string, error) {
	return bm.rdbMgr.Backup(bm.backupDir)
}

// BackupBoth 同时执行两种格式的备份
func (bm *BackupManager) BackupBoth() ([]string, error) {
	files := []string{}

	// BadgerDB备份
	badgerFile, err := bm.badgerMgr.Backup(bm.backupDir)
	if err != nil {
		return nil, err
	}
	files = append(files, badgerFile)

	// RDB备份
	rdbFile, err := bm.rdbMgr.Backup(bm.backupDir)
	if err != nil {
		return nil, err
	}
	files = append(files, rdbFile)

	return files, nil
}
