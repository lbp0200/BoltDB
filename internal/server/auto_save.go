package server

import (
	"errors"
	"time"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
)

const (
	autoSaveCheckInterval = 100 * time.Millisecond
	bgSaveRetryDelay      = 5 * time.Second // 对齐 Redis CONFIG_BGSAVE_RETRY_DELAY
)

// bgSaveRetryDelayFor 返回后台保存失败重试延迟（生产 5s；测试可缩短）。
func (h *Handler) bgSaveRetryDelayFor() time.Duration {
	if h.autoSaveRetryDelay > 0 {
		return h.autoSaveRetryDelay
	}
	return bgSaveRetryDelay
}

// saveConfigChanged 在 save 配置变更（CONFIG SET / 启动配置）后同步自动保存
// 调度器状态：有规则且有 Backup 时启动/唤醒调度 goroutine；否则停止。
func (h *Handler) saveConfigChanged() {
	_, rules, ok := parseSaveRulesValue(h.runtimeConfigValue("save"))
	if !ok {
		rules = nil
	}
	h.autoSaveMu.Lock()
	h.autoSaveRules = rules
	enabled := len(rules) > 0 && h.Backup != nil && h.shuttingDown.Load() == 0
	if !enabled {
		stop := h.autoSaveStop
		h.autoSaveStop = nil
		h.autoSaveWake = nil
		h.autoSaveMu.Unlock()
		if stop != nil {
			close(stop)
		}
		return
	}
	if h.autoSaveStop != nil {
		wake := h.autoSaveWake
		h.autoSaveMu.Unlock()
		select {
		case wake <- struct{}{}:
		default:
		}
		return
	}
	stop := make(chan struct{})
	wake := make(chan struct{}, 1)
	h.autoSaveStop = stop
	h.autoSaveWake = wake
	h.autoSaveMu.Unlock()
	h.wg.Go(func() { h.autoSaveLoop(stop, wake) })
}

// stopAutoSave 停止自动保存调度 goroutine（Handler.Shutdown 调用；可重复调用）。
func (h *Handler) stopAutoSave() {
	h.autoSaveMu.Lock()
	stop := h.autoSaveStop
	h.autoSaveStop = nil
	h.autoSaveWake = nil
	h.autoSaveMu.Unlock()
	if stop != nil {
		close(stop)
	}
}

// autoSaveLoop 周期检查保存规则（对齐 Redis serverCron 的 saveparams 判定）。
func (h *Handler) autoSaveLoop(stop, wake <-chan struct{}) {
	ticker := time.NewTicker(autoSaveCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-wake:
		case <-ticker.C:
		}
		h.checkAutoSave()
	}
}

// checkAutoSave 按 Redis 规则判断是否触发后台保存：
//   - 无正在进行保存；
//   - 存在规则满足 dirty >= changes 且 (now - lastsave) > seconds（严格大于）；
//   - 上次后台保存成功，或距上次尝试已超过重试延迟（失败 5s 重试）。
func (h *Handler) checkAutoSave() {
	if h.Backup == nil || h.shuttingDown.Load() != 0 {
		return
	}
	h.autoSaveMu.Lock()
	rules := append([]saveRule(nil), h.autoSaveRules...)
	h.autoSaveMu.Unlock()
	if len(rules) == 0 {
		return
	}
	st := h.Backup.Stats()
	if st.InProgress {
		return
	}
	dirty := h.rdbChanges.Load()
	now := time.Now()
	elapsedSave := now.Unix() - st.LastSaveTime
	for _, r := range rules {
		if dirty < r.Changes || elapsedSave <= r.Seconds {
			continue
		}
		if !st.LastStatusOK && now.Sub(st.LastTry) <= h.bgSaveRetryDelayFor() {
			continue
		}
		if err := h.startBackgroundSave(); err != nil &&
			!errors.Is(err, backup.ErrBackgroundSaveInProgress) {
			logger.Logger.Error().Err(err).Msg("auto BGSAVE start failed")
		}
		return
	}
}

// startBackgroundSave 启动一次 BGSAVE。成功完成后按 Redis dirty_before_bgsave
// 语义扣减基线：保存期间新写入的变更保留在 dirty 中，不被错误清零。
func (h *Handler) startBackgroundSave() error {
	if h.Backup == nil {
		return errors.New("backup not enabled")
	}
	base := h.rdbChanges.Load()
	return h.Backup.BGSaveWithCallback(h.Ctx, func(ok bool) {
		if ok && base > 0 {
			h.rdbChanges.Add(-base)
		}
	})
}

// applySaveConfig 规范化并应用启动配置里的 save / appendonly（非法值告警回退）。
func (h *Handler) applySaveConfig(rc map[string]string) {
	if canon, rules, ok := parseSaveRulesValue(rc["save"]); ok {
		rc["save"] = canon
		_ = rules
	} else {
		logger.Logger.Warn().Str("save", rc["save"]).
			Msg("save 配置非法（需成对 seconds>=1 changes>=0），已回退默认规则")
		rc["save"] = defaultSaveRulesValue
	}
	if val, ok := canonicalAppendOnlyValue(rc["appendonly"]); ok && val == "no" {
		rc["appendonly"] = "no"
	} else if ok && val == "yes" {
		logger.Logger.Warn().Msg("appendonly=yes 不支持（AOF 未实现），已回退 no")
		rc["appendonly"] = "no"
	} else {
		logger.Logger.Warn().Str("appendonly", rc["appendonly"]).
			Msg("appendonly 配置非法（需 yes/no），已回退 no")
		rc["appendonly"] = "no"
	}
}

// handleBGSAVEError 将后台保存启动错误映射为 Redis 错误文案。
func handleBGSAVEError(err error) proto.RESP {
	if errors.Is(err, backup.ErrBackgroundSaveInProgress) {
		return proto.NewError("ERR Background save already in progress")
	}
	logger.Logger.Error().Err(err).Msg("BGSAVE start failed")
	return proto.NewError("ERR")
}
