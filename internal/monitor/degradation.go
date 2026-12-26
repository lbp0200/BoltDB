package monitor

import "fmt"

// DegradationLevel 表示系统退化严重程度
type DegradationLevel int

const (
	LevelOK DegradationLevel = iota
	LevelWarn
	LevelDegraded
	LevelFail
)

func (l DegradationLevel) String() string {
	switch l {
	case LevelOK:
		return "OK"
	case LevelWarn:
		return "WARN"
	case LevelDegraded:
		return "DEGRADED"
	case LevelFail:
		return "FAIL"
	default:
		return "UNKNOWN"
	}
}

// DegradationAssertion 退化不变性断言（三级门禁）
type DegradationAssertion struct {
	MaxGoroutineDelta   int
	MaxActiveRetries    int64
	MaxL0Score          float64
	L0RecoveryThreshold float64
	MaxReconnectCount   int64

	GoroutineWarnDelta     int
	ActiveRetriesWarn      int64
	L0DegradedThreshold    float64
	ReconnectWarnThreshold int64
	MonotonicWarnRatio     float64

	// Deprecated: retained for config/backward summary compatibility only.
	// Actual goroutine growth judgement is trend-based (see checkGoroutineGrowth),
	// so these absolute-threshold consecutive-window fields no longer gate decisions.
	GoroutineDeltaFailWindows int
	GoroutineDeltaWarnWindows int

	// Cluster convergence gates (0 = not checked)
	MaxLeaderChurn    int64
	MinAgreedFraction float64 // minimum fraction of sentinels agreeing (0-1)

	AllowDegraded bool
}

// DefaultDegradationAssertion 默认退化不变性断言
func DefaultDegradationAssertion() DegradationAssertion {
	return DegradationAssertion{
		MaxGoroutineDelta:   50,
		MaxActiveRetries:    100,
		MaxL0Score:          25,
		L0RecoveryThreshold: 10,
		MaxReconnectCount:   50,

		GoroutineWarnDelta:        20,
		ActiveRetriesWarn:         30,
		L0DegradedThreshold:       15,
		ReconnectWarnThreshold:    10,
		MonotonicWarnRatio:        0.5,
		GoroutineDeltaFailWindows: 3,
		GoroutineDeltaWarnWindows: 2,

		MaxLeaderChurn:    5,
		MinAgreedFraction: 1.0,
	}
}

// CheckResult 退化检查结果
type CheckResult struct {
	Level DegradationLevel
	Logs  []string
}

// CheckDegradation 执行退化不变性断言
func (pm *PressureMonitor) CheckDegradation(
	t TestingT,
	a DegradationAssertion,
	baselineGoroutines int,
) DegradationLevel {
	latest := pm.Latest()
	samples := pm.Samples()
	level := LevelOK

	t.Log("[pm] === Degradation Invariants ===")

	// Goroutine 退化检测：用相对稳态增长代替绝对抬升门限。
	// 50 并发下 goroutine 自然抬升 ~64（正常负载），超过 MaxGoroutineDelta=50 但非泄漏。
	// 改为检测单调增长趋势：若 goroutine 在持续上升（泄漏），触发 FAIL；
	// 若升高但稳定（正常负载抬升），不触发。
	goroLevel := pm.goroutineDegradationLevel(
		t,
		a,
		baselineGoroutines,
		latest.Goroutines,
	)
	level = max(level, goroLevel)

	t.Logf(
		"[pm]   active retries: final=%d (warn=%d, fail=%d)",
		latest.ActiveRetries,
		a.ActiveRetriesWarn,
		a.MaxActiveRetries,
	)
	if latest.ActiveRetries > a.MaxActiveRetries {
		level = max(level, LevelFail)
		t.Errorf("DEGRADATION FAIL: active retries exceeded: %d > %d", latest.ActiveRetries, a.MaxActiveRetries)
	} else if latest.ActiveRetries > a.ActiveRetriesWarn {
		level = max(level, LevelWarn)
		t.Logf("[pm]   WARN: active retries elevated: %d > %d", latest.ActiveRetries, a.ActiveRetriesWarn)
	}

	t.Logf(
		"[pm]   final L0 score: %.1f (recovery=%.1f degraded=%.1f fail=%.1f)",
		latest.LastL0Score,
		a.L0RecoveryThreshold,
		a.L0DegradedThreshold,
		a.MaxL0Score,
	)
	l0Level := checkL0Recovery(latest.LastL0Score, a)
	level = max(level, l0Level)
	switch l0Level {
	case LevelFail:
		t.Errorf("DEGRADATION FAIL: L0 score did not recover: %.1f > %.1f", latest.LastL0Score, a.MaxL0Score)
	case LevelDegraded:
		msg := fmt.Sprintf("DEGRADED: L0 score degraded: %.1f (threshold: %.1f)", latest.LastL0Score, a.L0DegradedThreshold)
		if a.AllowDegraded {
			t.Logf("[pm]   %s", msg)
		} else {
			t.Errorf("DEGRADATION %s", msg)
		}
	}

	var peakL0 float64
	for _, s := range samples {
		if s.LastL0Score > peakL0 {
			peakL0 = s.LastL0Score
		}
	}
	t.Logf("[pm]   peak L0 score: %.1f (threshold: %.1f)", peakL0, a.MaxL0Score)
	if peakL0 > a.MaxL0Score {
		level = max(level, LevelFail)
		t.Errorf("DEGRADATION FAIL: L0 score peak exceeded: %.1f > %.1f", peakL0, a.MaxL0Score)
	}

	t.Logf(
		"[pm]   reconnect count: %d (warn=%d, fail=%d)",
		latest.ReconnectCount,
		a.ReconnectWarnThreshold,
		a.MaxReconnectCount,
	)
	if latest.ReconnectCount > a.MaxReconnectCount {
		level = max(level, LevelFail)
		t.Errorf("DEGRADATION FAIL: excessive reconnects: %d > %d", latest.ReconnectCount, a.MaxReconnectCount)
	} else if latest.ReconnectCount > a.ReconnectWarnThreshold {
		level = max(level, LevelWarn)
		t.Logf("[pm]   WARN: reconnect count elevated: %d > %d", latest.ReconnectCount, a.ReconnectWarnThreshold)
	}

	monoLevel := pm.checkMonotonicGrowth(a)
	level = max(level, monoLevel)
	switch monoLevel {
	case LevelFail:
		t.Errorf("DEGRADATION FAIL: L0 score shows strong monotonic rising trend")
	case LevelDegraded:
		msg := "DEGRADED: L0 score shows monotonic rising trend"
		if a.AllowDegraded {
			t.Logf("[pm]   %s", msg)
		} else {
			t.Errorf("DEGRADATION %s", msg)
		}
	case LevelWarn:
		t.Logf("[pm]   WARN: L0 score shows mild rising trend")
	}

	// Cluster convergence gates
	if latest.TotalSentinels > 0 {
		agreedFraction := float64(1.0)
		if latest.TotalSentinels > 0 {
			agreedFraction = float64(latest.AgreedSentinels) / float64(latest.TotalSentinels)
		}
		t.Logf(
			"[pm]   sentinel agreement: %d/%d (%.0f%%) leaderChurn=%d",
			latest.AgreedSentinels,
			latest.TotalSentinels,
			agreedFraction*100,
			latest.LeaderChanges,
		)

		if a.MinAgreedFraction > 0 && agreedFraction < a.MinAgreedFraction {
			level = max(level, LevelFail)
			t.Errorf(
				"DEGRADATION FAIL: sentinel view divergence: %d/%d agreed (min %.0f%%)",
				latest.AgreedSentinels,
				latest.TotalSentinels,
				a.MinAgreedFraction*100,
			)
		} else if a.MinAgreedFraction > 0 && agreedFraction < 1.0 {
			level = max(level, LevelWarn)
			t.Logf("[pm]   WARN: sentinel view not fully converged: %d/%d",
				latest.AgreedSentinels, latest.TotalSentinels)
		}

		if a.MaxLeaderChurn > 0 && latest.LeaderChanges > a.MaxLeaderChurn {
			level = max(level, LevelFail)
			t.Errorf("DEGRADATION FAIL: excessive leader churn: %d > %d", latest.LeaderChanges, a.MaxLeaderChurn)
		} else if a.MaxLeaderChurn > 0 && latest.LeaderChanges > 0 {
			t.Logf("[pm]   WARN: leader churn detected: %d", latest.LeaderChanges)
		}

		if latest.ClusterFragmented {
			level = max(level, LevelFail)
			t.Errorf("DEGRADATION FAIL: cluster is in fragmented state (split-brain)")
		}
	}

	dimLevel := pm.checkDimensionHealth(t, latest, samples)
	level = max(level, dimLevel)

	t.Logf("[pm] === Degradation Result: %s ===", level)
	return level
}

func (pm *PressureMonitor) checkDimensionHealth(
	t TestingT,
	latest PressureSample,
	samples []PressureSample,
) DegradationLevel {
	if len(samples) == 0 {
		return LevelOK
	}
	hs := ComputeHealth(samples, 0)
	lowest := "none"
	lowestScore := 1.0
	if hs.HealthStorage < lowestScore {
		lowestScore = hs.HealthStorage
		lowest = "storage"
	}
	if hs.HealthReplication < lowestScore {
		lowestScore = hs.HealthReplication
		lowest = "replication"
	}
	if hs.HealthCluster < lowestScore {
		lowestScore = hs.HealthCluster
		lowest = "cluster"
	}
	t.Logf(
		"[pm]   dimensions: S=%.2f R=%.2f C=%.2f (weakest=%s)",
		hs.HealthStorage,
		hs.HealthReplication,
		hs.HealthCluster,
		lowest,
	)

	if lowestScore < 0.4 {
		t.Errorf("DEGRADATION FAIL: %s dimension critically degraded (%.2f)", lowest, lowestScore)
		return LevelFail
	}
	if lowestScore < 0.7 {
		t.Logf("[pm]   WARN: %s dimension degraded (%.2f)", lowest, lowestScore)
		return LevelWarn
	}
	return LevelOK
}

// CountConsecutiveAbove returns the longest consecutive run of samples
// where goroutines exceed baseline+threshold. Implements temporal semantics
// for behavioral degradation detection (vs single-spike threshold monitoring).
func CountConsecutiveAbove(samples []PressureSample, baseline, threshold int) int {
	maxStreak, cur := 0, 0
	for _, s := range samples {
		if s.Goroutines-baseline > threshold {
			cur++
			if cur > maxStreak {
				maxStreak = cur
			}
		} else {
			cur = 0
		}
	}
	return maxStreak
}

func checkL0Recovery(finalL0 float64, a DegradationAssertion) DegradationLevel {
	if finalL0 <= a.L0RecoveryThreshold {
		return LevelOK
	}
	if finalL0 > a.MaxL0Score || finalL0 > a.L0DegradedThreshold {
		return LevelFail
	}
	return LevelDegraded
}

func (pm *PressureMonitor) checkMonotonicGrowth(a DegradationAssertion) DegradationLevel {
	samples := pm.Samples()
	if len(samples) < 3 {
		return LevelOK
	}

	tail := samples[len(samples)/2:]
	rising := 0
	for i := 1; i < len(tail); i++ {
		if tail[i].LastL0Score > tail[i-1].LastL0Score {
			rising++
		}
	}
	if len(tail) == 0 {
		return LevelOK
	}
	ratio := float64(rising) / float64(len(tail))
	if ratio > 0.7 {
		return LevelFail
	}
	if ratio > a.MonotonicWarnRatio {
		return LevelWarn
	}
	return LevelOK
}

// GoroutineTrend 返回后半段采样中的净增长与线性趋势斜率（goroutines/sample）。
// 采样噪声下用「窗口均值差 + 回归斜率」判定泄漏，避免把正常的负载起伏
// 误判为单调上升（旧实现逐点比较上升比例，随机波动即可超过 0.5 阈值）。
func GoroutineTrend(samples []PressureSample) (netGrowth, slope float64) {
	if len(samples) < 3 {
		return 0, 0
	}
	tail := samples[len(samples)/2:]
	// 少量样本（如 1–5 分钟的 smoke）前半段通常仍是客户端建连/负载爬坡，
	// 不是稳态泄漏。此时只评估 tail 的后半段；长采样窗口则评估整个 tail。
	if len(samples) < 8 {
		tail = tail[len(tail)/2:]
	}
	k := max(1, len(tail)/3)
	firstAvg := 0.0
	for _, s := range tail[:k] {
		firstAvg += float64(s.Goroutines)
	}
	firstAvg /= float64(k)
	lastAvg := 0.0
	for _, s := range tail[len(tail)-k:] {
		lastAvg += float64(s.Goroutines)
	}
	lastAvg /= float64(k)

	counts := make([]float64, len(tail))
	for i, s := range tail {
		counts[i] = float64(s.Goroutines)
	}
	return lastAvg - firstAvg, linearSlope(counts)
}

// checkGoroutineGrowth 检测 goroutine 是否在持续增长（泄漏）而非仅升高（正常负载）。
// 使用 GoroutineTrend 的净增长/斜率双阈值：
//   - 净增长 >= MaxGoroutineDelta 或（斜率 >= 0.8/sample 且已有显著增长）→ FAIL；
//   - 净增长 >= GoroutineWarnDelta 或（斜率 >= 0.4/sample 且已有增长）→ WARN；
//   - 升高但稳定（高负载稳态）→ OK。
func (pm *PressureMonitor) checkGoroutineGrowth(baselineGoroutines int, a DegradationAssertion) DegradationLevel {
	samples := pm.Samples()
	if len(samples) < 3 {
		return LevelOK
	}
	netGrowth, slope := GoroutineTrend(samples)
	warnDelta := float64(a.GoroutineWarnDelta)
	failDelta := float64(a.MaxGoroutineDelta)
	if failDelta <= 0 {
		failDelta = 50
	}
	if warnDelta <= 0 {
		warnDelta = 20
	}
	// 短窗口（<1 分钟采样）可能处于启动/切换/恢复阶段，goroutine 波动很大，
	// 只有非常强的持续上升趋势才告警；否则把短窗口当作“观察中”而不是 FAIL。
	if len(samples) < 20 {
		if slope >= 0.8 && netGrowth >= warnDelta/2 {
			return LevelWarn
		}
		return LevelOK
	}
	// 长采样时净增长超阈值或明显持续上升趋势才判 FAIL。
	if netGrowth >= failDelta || (slope >= 0.8 && netGrowth >= warnDelta/4) {
		return LevelFail
	}
	// 升高但趋于稳定（高负载稳态）不告警；只有持续斜率上升或显著净增长才 WARN。
	if netGrowth >= warnDelta || (slope >= 0.4 && netGrowth >= warnDelta/4) {
		return LevelWarn
	}
	// baselineGoroutines 仅用于日志语义，保留参数以兼容调用方与测试。
	_ = baselineGoroutines
	return LevelOK
}

// goroutineDegradationLevel evaluates goroutine growth and reports its trend.
func (pm *PressureMonitor) goroutineDegradationLevel(
	t TestingT,
	a DegradationAssertion,
	baselineGoroutines,
	latestGoroutines int,
) DegradationLevel {
	finalDelta := latestGoroutines - baselineGoroutines
	netGrowth, slope := GoroutineTrend(pm.Samples())
	goroLevel := pm.checkGoroutineGrowth(baselineGoroutines, a)
	switch goroLevel {
	case LevelFail:
		t.Errorf("DEGRADATION FAIL: goroutine rising trend (final delta=%d, net=%.1f, slope=%.2f/sample)",
			finalDelta, netGrowth, slope)
	case LevelWarn:
		t.Logf("[pm]   WARN: goroutine mild rising trend (final delta=%d, net=%.1f, slope=%.2f/sample)",
			finalDelta, netGrowth, slope)
	case LevelOK:
		t.Logf("[pm]   goroutine: final delta=%d, net=%.1f, slope=%.2f/sample, stable or OK (steady-state load)",
			finalDelta, netGrowth, slope)
	}
	return goroLevel
}
