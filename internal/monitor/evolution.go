package monitor

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// EvolutionRun 单次历史 run 的摘要（从 summary JSON 加载）
type EvolutionRun struct {
	Timestamp        time.Time `json:"ts"`
	Duration         string    `json:"duration"`
	Samples          int       `json:"samples"`
	HealthOverall    float64   `json:"health_overall"`
	HealthStorage    float64   `json:"health_storage"`
	HealthRepl       float64   `json:"health_replication"`
	HealthCluster    float64   `json:"health_cluster"`
	Trajectory       string    `json:"trajectory"`
	Basin            string    `json:"basin"`
	BasinDepth       float64   `json:"basin_depth"`
	L0Final          float64   `json:"l0_final"`
	L0Peak           float64   `json:"l0_peak"`
	L0Velocity       float64   `json:"l0_velocity"`
	L0Acceleration   float64   `json:"l0_acceleration"`
	ActiveRetries    int64     `json:"active_retries"`
	GoroutineDelta   int       `json:"goroutine_delta"`
	LimitCycle       bool      `json:"limit_cycle"`
	Converging       bool      `json:"converging"`
	ConvergenceProb  float64   `json:"convergence_prob,omitempty"`
	InDegradation    bool      `json:"in_degradation"`
	Escapable        bool      `json:"escapable"`
	DegradationLevel string    `json:"degradation_level"`

	// Recovery dynamics (from temporal analysis)
	RecoveryVelocity       float64 `json:"recovery_velocity,omitempty"`
	RecoveryDurationSec    float64 `json:"recovery_duration_sec,omitempty"`
	PersistenceDurationSec float64 `json:"persistence_duration_sec,omitempty"`
	OscillationDetected    bool    `json:"oscillation_detected,omitempty"`
}

// DriftMetric 单次 drift 比较结果
type DriftMetric struct {
	Name      string  `json:"name"`
	LastValue float64 `json:"last_value"`
	AvgValue  float64 `json:"avg_value"`
	Delta     float64 `json:"delta"`
	Signal    string  `json:"signal"` // improving, stable, degrading, WARN
}

// DriftReport 最新 run 与历史基线对比
type DriftReport struct {
	RunCount       int           `json:"run_count"`
	WindowSize     int           `json:"window_size"`
	Metrics        []DriftMetric `json:"metrics"`
	BasinDrift     string        `json:"basin_drift,omitempty"`     // 盆地方向
	BasinWorsening bool          `json:"basin_worsening,omitempty"` // basin 是否持续恶化
	Escalation     bool          `json:"escalation_detected,omitempty"`
	RegimeShift    bool          `json:"regime_shift_detected,omitempty"`
}

// EvolutionReport 跨 run 演化趋势分析
type EvolutionReport struct {
	AnalysisTime time.Time
	Runs         []EvolutionRun
	RunCount     int
	SpanDays     float64

	HealthSlope      float64
	StorageSlope     float64
	ReplicationSlope float64
	ClusterSlope     float64
	BasinDepthSlope  float64
	L0PeakSlope      float64

	HealthTrend      string
	StorageTrend     string
	ReplicationTrend string
	ClusterTrend     string
	BasinDepthTrend  string
	OscillationTrend string

	RegimeShiftDetected    bool
	RegimeShiftDescription string
	EscalatingDegradation  bool
	Warnings               []string

	Level DegradationLevel

	// Evolution Gate v1 fields
	HealthSlopeRecent     float64 // slope over last 3 runs
	RecoveryTimeSlope     float64 // trend in recovery duration (positive = slower recovery)
	PersistenceSlope      float64 // trend in persistence duration (positive = longer degradation)
	RecoveryVelocitySlope float64 // trend in recovery speed (negative = slowing)

	PersistenceTrend      string
	RecoveryTimeTrend     string
	RecoveryVelocityTrend string

	RegimeShiftToWorse bool
	GateReasons        []string

	// False positive suppression via convergence prediction
	AvgConvergenceProb      float64
	SuppressedByConvergence bool
}

const (
	trendImproving = "improving"
	trendStable    = "stable"
	trendDegrading = "degrading"
)

// LoadEvolutionHistory 从目录加载所有 `prefix-*.json` 历史摘要文件
func LoadEvolutionHistory(dir, prefix string) ([]EvolutionRun, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read history dir %s: %w", dir, err)
	}

	runs := []EvolutionRun{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), prefix+"-") || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
		}
		var run EvolutionRun
		if err := json.Unmarshal(raw, &run); err != nil {
			continue
		}
		if run.Timestamp.IsZero() {
			continue
		}
		runs = append(runs, run)
	}

	slices.SortFunc(runs, func(a, b EvolutionRun) int {
		return a.Timestamp.Compare(b.Timestamp)
	})
	return runs, nil
}

// AnalyzeEvolution 对历史 runs 做演化趋势分析
func AnalyzeEvolution(runs []EvolutionRun) EvolutionReport {
	r := EvolutionReport{
		AnalysisTime: time.Now(),
		Runs:         runs,
		RunCount:     len(runs),
	}

	if len(runs) < 2 {
		r.HealthTrend = trendStable
		r.StorageTrend = trendStable
		r.ReplicationTrend = trendStable
		r.ClusterTrend = trendStable
		r.BasinDepthTrend = trendStable
		r.OscillationTrend = trendStable
		r.PersistenceTrend = trendStable
		r.RecoveryTimeTrend = trendStable
		r.RecoveryVelocityTrend = trendStable
		return r
	}

	r.SpanDays = runs[len(runs)-1].Timestamp.Sub(runs[0].Timestamp).Hours() / 24

	trends := []struct {
		name   string
		values []float64
		slope  *float64
		result *string
	}{
		{
			name:   "health_overall",
			values: extractFloat(runs, func(v EvolutionRun) float64 { return v.HealthOverall }),
			slope:  &r.HealthSlope,
			result: &r.HealthTrend,
		},
		{
			name:   "health_storage",
			values: extractFloat(runs, func(v EvolutionRun) float64 { return v.HealthStorage }),
			slope:  &r.StorageSlope,
			result: &r.StorageTrend,
		},
		{
			name:   "health_replication",
			values: extractFloat(runs, func(v EvolutionRun) float64 { return v.HealthRepl }),
			slope:  &r.ReplicationSlope,
			result: &r.ReplicationTrend,
		},
		{
			name:   "health_cluster",
			values: extractFloat(runs, func(v EvolutionRun) float64 { return v.HealthCluster }),
			slope:  &r.ClusterSlope,
			result: &r.ClusterTrend,
		},
		{
			name:   "basin_depth",
			values: extractFloat(runs, func(v EvolutionRun) float64 { return v.BasinDepth }),
			slope:  &r.BasinDepthSlope,
			result: &r.BasinDepthTrend,
		},
		{
			name:   "l0_peak",
			values: extractFloat(runs, func(v EvolutionRun) float64 { return v.L0Peak }),
			slope:  &r.L0PeakSlope,
			result: nil,
		},
	}

	for _, t := range trends {
		*t.slope = linearSlope(t.values)
	}

	r.HealthTrend = fixTrendDirection(r.HealthSlope, true)
	r.StorageTrend = fixTrendDirection(r.StorageSlope, true)
	r.ReplicationTrend = fixTrendDirection(r.ReplicationSlope, true)
	r.ClusterTrend = fixTrendDirection(r.ClusterSlope, true)
	r.BasinDepthTrend = fixTrendDirection(r.BasinDepthSlope, false)

	r.OscillationTrend = detectOscillationTrend(runs)

	r.RegimeShiftDetected, r.RegimeShiftDescription = detectRegimeShift(runs)
	r.RegimeShiftToWorse = detectRegimeShiftToWorse(runs)

	r.EscalatingDegradation = detectEscalation(runs)

	// Evolution Gate v1: recent health slope (last 3 runs)
	r.HealthSlopeRecent = computeRecentSlope(runs, func(v EvolutionRun) float64 { return v.HealthOverall })

	// Recovery and persistence trends across runs
	r.RecoveryTimeSlope = computeSparseSlope(runs, func(v EvolutionRun) float64 { return v.RecoveryDurationSec })
	r.PersistenceSlope = computeSparseSlope(runs, func(v EvolutionRun) float64 { return v.PersistenceDurationSec })
	r.RecoveryVelocitySlope = computeSparseSlope(runs, func(v EvolutionRun) float64 { return v.RecoveryVelocity })

	r.PersistenceTrend = classifyDirection(r.PersistenceSlope, false)
	r.RecoveryTimeTrend = classifyDirection(r.RecoveryTimeSlope, false)
	r.RecoveryVelocityTrend = classifyDirection(r.RecoveryVelocitySlope, true)

	r.Warnings = buildWarnings(runs, r)
	r.Level, r.GateReasons = computeEvolutionLevel(r)
	r = applyConvergenceSuppression(r)

	return r
}

// fixTrendDirection maps a metric slope to its trend label.
// For health metrics: positive slope = improving
// For non-health metrics (basin depth, L0, persistence, recovery time): positive slope = degrading.
func fixTrendDirection(slope float64, isHealth bool) string {
	if math.Abs(slope) < 0.005 {
		return trendStable
	}
	if isHealth {
		if slope > 0 {
			return trendImproving
		}
		return trendDegrading
	}
	if slope > 0 {
		return trendDegrading
	}
	return trendImproving
}

func extractFloat(runs []EvolutionRun, fn func(EvolutionRun) float64) []float64 {
	out := make([]float64, len(runs))
	for i, r := range runs {
		out[i] = fn(r)
	}
	return out
}

var basinOrder = map[string]int{
	"healthy":   0,
	"stressed":  1,
	"degraded":  2,
	"collapsed": 3,
}

// computeRecentSlope computes linear slope over last k runs (min 2, max k=3).
func computeRecentSlope(runs []EvolutionRun, fn func(EvolutionRun) float64) float64 {
	n := len(runs)
	if n < 2 {
		return 0
	}
	k := min(n, 3)
	recent := runs[n-k:]
	vals := make([]float64, k)
	for i, r := range recent {
		vals[i] = fn(r)
	}
	return linearSlope(vals)
}

// computeSparseSlope computes slope across non-zero values only.
// If fewer than 2 non-zero values, returns 0.
func computeSparseSlope(runs []EvolutionRun, fn func(EvolutionRun) float64) float64 {
	vals := []float64{}
	for _, r := range runs {
		v := fn(r)
		if v > 0 {
			vals = append(vals, v)
		}
	}
	if len(vals) < 2 {
		return 0
	}
	return linearSlope(vals)
}

// classifyDirection maps a slope to a trend string.
// isHealth: true = positive slope is improving.
func classifyDirection(slope float64, isHealth bool) string {
	if math.Abs(slope) < 0.005 {
		return trendStable
	}
	if isHealth {
		if slope > 0 {
			return trendImproving
		}
		return trendDegrading
	}
	if slope > 0 {
		return trendDegrading
	}
	return trendImproving
}

// detectRegimeShiftToWorse checks if basin transitions are to worse states.
func detectRegimeShiftToWorse(runs []EvolutionRun) bool {
	if len(runs) < 3 {
		return false
	}
	for i := 1; i < len(runs)-1; i++ {
		prevOrder, prevOk := basinOrder[runs[i-1].Basin]
		curOrder, curOk := basinOrder[runs[i].Basin]
		nextOrder, nextOk := basinOrder[runs[i+1].Basin]
		if !prevOk || !curOk || !nextOk {
			continue
		}
		if curOrder > prevOrder && curOrder == nextOrder {
			return true
		}
	}
	return false
}

func detectOscillationTrend(runs []EvolutionRun) string {
	if len(runs) < 3 {
		return trendStable
	}
	oscCount := 0
	for _, r := range runs {
		if r.LimitCycle {
			oscCount++
		}
	}
	frac := float64(oscCount) / float64(len(runs))
	if frac > 0.5 {
		return trendDegrading
	}
	if frac > 0.25 {
		return "mixed"
	}
	return trendStable
}

func detectRegimeShift(runs []EvolutionRun) (bool, string) {
	if len(runs) < 3 {
		return false, ""
	}
	// Check if basin permanently transitioned and stayed
	basins := make([]string, len(runs))
	for i, r := range runs {
		basins[i] = r.Basin
	}
	// Find the first transition that sticks for >= 2 consecutive runs
	for i := 1; i < len(basins)-1; i++ {
		if basins[i] != basins[i-1] && basins[i] == basins[i+1] {
			return true, fmt.Sprintf(
				"basin regime shift at run #%d: %s → %s (persistent)",
				i+1,
				basins[i-1],
				basins[i],
			)
		}
	}
	return false, ""
}

func detectEscalation(runs []EvolutionRun) bool {
	if len(runs) < 3 {
		return false
	}
	// Check if degradation_level is getting worse or in_degradation increasing
	degradedCount := 0
	for _, r := range runs {
		if r.InDegradation {
			degradedCount++
		}
	}
	// More than half of recent runs in degradation = escalating
	if degradedCount > len(runs)/2 {
		return true
	}
	// Check if last run is worse than first run
	if runs[len(runs)-1].HealthOverall < runs[0].HealthOverall-0.1 {
		return true
	}
	return false
}

func buildWarnings(runs []EvolutionRun, r EvolutionReport) []string {
	warnings := []string{}
	if r.RegimeShiftDetected {
		warnings = append(warnings, r.RegimeShiftDescription)
	}
	if r.EscalatingDegradation {
		warnings = append(warnings, "degradation is escalating across runs")
	}
	if len(runs) > 1 {
		last := runs[len(runs)-1]
		prev := runs[len(runs)-2]
		if last.HealthOverall-prev.HealthOverall < -0.1 {
			warnings = append(warnings, fmt.Sprintf("health dropped %.2f since last run", prev.HealthOverall-last.HealthOverall))
		}
		if last.BasinDepth-prev.BasinDepth > 0.2 {
			warnings = append(warnings, "basin depth significantly increased")
		}
	}
	return warnings
}

// computeEvolutionLevel converts evolution signals to a DegradationLevel gate.
// Used by CI to gate on long-term degradation trends.
// Returns (level, reasons).
func computeEvolutionLevel(r EvolutionReport) (DegradationLevel, []string) {
	if r.RunCount < 3 {
		return LevelOK, nil
	}

	reasons := []string{}

	// === FAIL CONDITIONS ===

	// 1. Health slope recently < -0.02 (sustained degradation in recent runs)
	if r.RunCount >= 3 && r.HealthSlopeRecent < -0.02 {
		reasons = append(reasons, fmt.Sprintf(
			"health slope in last 3 runs: %.4f (threshold: -0.02)", r.HealthSlopeRecent))
	}

	// 2. Regime shift to worse basin (stressed/degraded/collapsed)
	if r.RegimeShiftToWorse {
		reasons = append(reasons, "regime shift to worse basin state (sustained)")
	}

	// 3. Sustained oscillation pattern across runs
	if r.OscillationTrend == trendDegrading {
		reasons = append(reasons, "sustained oscillation pattern detected across runs")
	}

	// FAIL if any FAIL condition triggered
	if len(reasons) > 0 {
		return LevelFail, reasons
	}

	// === WARN CONDITIONS ===

	// 4. Health dropping for 3+ consecutive runs
	if len(r.Runs) >= 4 {
		last3 := r.Runs[len(r.Runs)-3:]
		allDropping := true
		for i := 1; i < len(last3); i++ {
			if last3[i].HealthOverall >= last3[i-1].HealthOverall {
				allDropping = false
				break
			}
		}
		if allDropping {
			reasons = append(reasons, "health dropped for 3 consecutive runs")
		}
	}

	// 5. Multi-dimension trend clustering: 2+ system dimensions degrading concurrently
	dimDegrading := 0
	dimParts := []string{}
	if r.StorageTrend == trendDegrading {
		dimDegrading++
		dimParts = append(dimParts, "storage")
	}
	if r.ReplicationTrend == trendDegrading {
		dimDegrading++
		dimParts = append(dimParts, "replication")
	}
	if r.ClusterTrend == trendDegrading {
		dimDegrading++
		dimParts = append(dimParts, "cluster")
	}
	if dimDegrading >= 2 {
		reasons = append(reasons, fmt.Sprintf("%d system dimensions degrading: %s",
			dimDegrading, strings.Join(dimParts, ", ")))
	}

	// 6. Degradation persistence increasing across runs
	if r.PersistenceTrend == trendDegrading {
		reasons = append(reasons, fmt.Sprintf(
			"degradation persistence increasing (slope=%.4f)", r.PersistenceSlope))
	}

	// 7. Recovery time increasing (recovery getting slower)
	if r.RecoveryTimeTrend == trendDegrading {
		reasons = append(reasons, fmt.Sprintf(
			"recovery time increasing (slope=%.4f)", r.RecoveryTimeSlope))
	}

	// 8. Escalating degradation (existing check)
	if r.EscalatingDegradation {
		reasons = append(reasons, "degradation escalating across runs")
	}

	if len(reasons) > 0 {
		return LevelWarn, reasons
	}

	return LevelOK, nil
}

// applyConvergenceSuppression performs post-gate false positive suppression.
//
// Suppression Categories (Stability Envelope Contract):
//
//	ALWAYS FAIL (never suppressed):
//	  - regime shift to worse basin      (structural regime change)
//	  - escalating degradation           (persistent structural degradation)
//
//	CAN SUPPRESS (if convergence predicted):
//	  - health slope trending negative   (transient trend noise)
//	  - sustained oscillation            (oscillation noise)
//
// Rationale: structural changes (regime shift, escalating degradation) indicate
// a permanent system state change. Convergence prediction is unreliable here
// because the system has already converged to a worse attractor. Only transient
// signals (noise, oscillation) can be safely suppressed when the system shows
// strong convergence probability.
func applyConvergenceSuppression(r EvolutionReport) EvolutionReport {
	if r.Level != LevelFail || len(r.Runs) == 0 {
		return r
	}

	// NEVER suppress structural regime shift — this is a permanent basin change
	if r.RegimeShiftToWorse {
		return r
	}

	// NEVER suppress escalating degradation — persistent structural degradation
	if r.EscalatingDegradation {
		return r
	}

	n := len(r.Runs)
	k := min(n, 3)

	var sumProb float64
	convergingCount := 0
	for i := n - k; i < n; i++ {
		sumProb += r.Runs[i].ConvergenceProb
		if r.Runs[i].Converging && r.Runs[i].ConvergenceProb > 0.6 {
			convergingCount++
		}
	}
	r.AvgConvergenceProb = sumProb / float64(k)

	// Suppress transient FAIL if 2+ of recent runs show strong convergence signal
	if convergingCount >= 2 && r.AvgConvergenceProb > 0.7 {
		r.Level = LevelWarn
		r.SuppressedByConvergence = true
		r.GateReasons = append(r.GateReasons,
			fmt.Sprintf("fail suppressed: transient, system converging (prob=%.2f)", r.AvgConvergenceProb))
	}

	return r
}

// FormatReport 输出演化趋势 Markdown 报告
func (r EvolutionReport) FormatReport() string {
	var b strings.Builder

	fmt.Fprintf(&b, "# Evolution Analysis\n\n")
	fmt.Fprintf(&b, "- **Analysis Time**: %s\n", r.AnalysisTime.Format(time.RFC3339))
	fmt.Fprintf(&b, "- **Runs Analyzed**: %d\n", r.RunCount)
	fmt.Fprintf(&b, "- **Time Span**: %.1f days\n", r.SpanDays)
	fmt.Fprintf(
		&b,
		"- **Date Range**: %s → %s\n\n",
		r.Runs[0].Timestamp.Format("2006-01-02"),
		r.Runs[len(r.Runs)-1].Timestamp.Format("2006-01-02"),
	)

	if r.RunCount < 2 {
		b.WriteString("_Insufficient data for trend analysis (need ≥2 runs)._")
		return b.String()
	}

	if r.Level != LevelOK {
		fmt.Fprintf(&b, "**Evolution Gate: %s**\n\n", r.Level)
	}

	b.WriteString("## Trend Summary\n\n")
	b.WriteString("| Metric | Slope (per run) | Direction |\n")
	b.WriteString("|--------|----------------|----------|\n")
	writeTrendRow(
		&b,
		"Health (Overall)",
		r.HealthSlope,
		r.HealthTrend,
	)
	writeTrendRow(
		&b,
		"Health (Storage)",
		r.StorageSlope,
		r.StorageTrend,
	)
	writeTrendRow(
		&b,
		"Health (Replication)",
		r.ReplicationSlope,
		r.ReplicationTrend,
	)
	writeTrendRow(
		&b,
		"Health (Cluster)",
		r.ClusterSlope,
		r.ClusterTrend,
	)
	writeTrendRow(
		&b,
		"Basin Depth",
		r.BasinDepthSlope,
		r.BasinDepthTrend,
	)
	writeTrendRow(
		&b,
		"L0 Peak",
		r.L0PeakSlope,
		"",
	)
	fmt.Fprintf(&b, "| Oscillation | — | %s |\n", r.OscillationTrend)
	b.WriteString("\n")

	// === Evolution Gate section ===
	b.WriteString("## Evolution Gate\n\n")
	fmt.Fprintf(&b, "**Status**: %s\n\n", r.Level)
	if r.SuppressedByConvergence {
		fmt.Fprintf(&b, "**False Positive Suppression**: active (avg convergence prob=%.2f)\n\n", r.AvgConvergenceProb)
	}
	if len(r.GateReasons) > 0 {
		b.WriteString("**Reasons**:\n")
		for _, reason := range r.GateReasons {
			fmt.Fprintf(&b, "- %s\n", reason)
		}
		b.WriteString("\n")
	} else {
		b.WriteString("No degradation signals detected.\n\n")
	}

	// Gate-specific metrics
	if r.RunCount >= 3 {
		b.WriteString("**Gate Metrics**:\n")
		fmt.Fprintf(&b, "- Health slope (recent 3 runs): %+.4f\n", r.HealthSlopeRecent)
	}
	if r.RecoveryTimeSlope != 0 {
		fmt.Fprintf(&b, "- Recovery time slope: %+.4f\n", r.RecoveryTimeSlope)
	}
	if r.PersistenceSlope != 0 {
		fmt.Fprintf(&b, "- Persistence slope: %+.4f\n", r.PersistenceSlope)
	}
	if r.RecoveryVelocitySlope != 0 {
		fmt.Fprintf(&b, "- Recovery velocity slope: %+.4f\n", r.RecoveryVelocitySlope)
	}
	if r.AvgConvergenceProb > 0 {
		fmt.Fprintf(&b, "- Avg convergence probability: %.2f\n", r.AvgConvergenceProb)
	}
	b.WriteString("\n")

	if len(r.Warnings) > 0 {
		b.WriteString("## Warnings\n\n")
		for _, w := range r.Warnings {
			fmt.Fprintf(&b, "- WARNING: %s\n", w)
		}
		b.WriteString("\n")
	}

	r.writeRunHistorySection(&b)
	r.writeDriftSection(&b)
	return b.String()
}

// ComputeDrift 计算最新 run vs 历史窗口平均的 drift
func (r EvolutionReport) ComputeDrift(windowSize int) DriftReport {
	drift := DriftReport{
		RunCount:   r.RunCount,
		WindowSize: windowSize,
	}
	if r.RunCount < 2 {
		return drift
	}

	n := r.RunCount
	last := r.Runs[n-1]
	windowSize = min(windowSize, n-1)
	window := r.Runs[n-1-windowSize : n-1]

	avg := func(fn func(EvolutionRun) float64) float64 {
		var s float64
		for _, run := range window {
			s += fn(run)
		}
		return s / float64(len(window))
	}
	avgHealth := avg(func(v EvolutionRun) float64 { return v.HealthOverall })
	avgStorage := avg(func(v EvolutionRun) float64 { return v.HealthStorage })
	avgRepl := avg(func(v EvolutionRun) float64 { return v.HealthRepl })
	avgCluster := avg(func(v EvolutionRun) float64 { return v.HealthCluster })
	avgBasinDepth := avg(func(v EvolutionRun) float64 { return v.BasinDepth })
	avgL0Peak := avg(func(v EvolutionRun) float64 { return v.L0Peak })

	signal := func(delta float64, higherIsBetter bool) string {
		if higherIsBetter {
			if delta > 0.02 {
				return "improving"
			}
			if delta < -0.02 {
				return "WARN"
			}
		} else {
			if delta < -0.02 {
				return "improving"
			}
			if delta > 0.02 {
				return "WARN"
			}
		}
		return "stable"
	}

	drift.Metrics = []DriftMetric{
		{
			Name:      "Health (Overall)",
			LastValue: last.HealthOverall,
			AvgValue:  avgHealth,
			Delta:     last.HealthOverall - avgHealth,
			Signal:    signal(last.HealthOverall-avgHealth, true),
		},
		{
			Name:      "Health (Storage)",
			LastValue: last.HealthStorage,
			AvgValue:  avgStorage,
			Delta:     last.HealthStorage - avgStorage,
			Signal:    signal(last.HealthStorage-avgStorage, true),
		},
		{
			Name:      "Health (Repl)",
			LastValue: last.HealthRepl,
			AvgValue:  avgRepl,
			Delta:     last.HealthRepl - avgRepl,
			Signal:    signal(last.HealthRepl-avgRepl, true),
		},
		{
			Name:      "Health (Cluster)",
			LastValue: last.HealthCluster,
			AvgValue:  avgCluster,
			Delta:     last.HealthCluster - avgCluster,
			Signal:    signal(last.HealthCluster-avgCluster, true),
		},
		{
			Name:      "Basin Depth",
			LastValue: last.BasinDepth,
			AvgValue:  avgBasinDepth,
			Delta:     last.BasinDepth - avgBasinDepth,
			Signal:    signal(last.BasinDepth-avgBasinDepth, false),
		},
		{
			Name:      "L0 Peak",
			LastValue: last.L0Peak,
			AvgValue:  avgL0Peak,
			Delta:     last.L0Peak - avgL0Peak,
			Signal:    signal(last.L0Peak-avgL0Peak, false),
		},
	}

	// Basin drift: check if basin order is worsening
	basinOrder := map[string]int{"healthy": 0, "stressed": 1, "degraded": 2, "collapsed": 3}
	lastBasinOrder, lastOk := basinOrder[last.Basin]
	if lastOk && len(window) > 0 {
		var prevOrder int
		prevOk := false
		for _, w := range window {
			if o, ok := basinOrder[w.Basin]; ok {
				prevOrder = o
				prevOk = true
				break
			}
		}
		if prevOk {
			if lastBasinOrder > prevOrder {
				drift.BasinDrift = fmt.Sprintf("%s → %s ⚠️", window[0].Basin, last.Basin)
				drift.BasinWorsening = true
			} else if lastBasinOrder < prevOrder {
				drift.BasinDrift = fmt.Sprintf("%s → %s ✓", window[0].Basin, last.Basin)
			} else {
				drift.BasinDrift = last.Basin + " (stable)"
			}
		}
	}

	drift.Escalation = r.EscalatingDegradation
	drift.RegimeShift = r.RegimeShiftDetected

	return drift
}

func writeTrendRow(b *strings.Builder, label string, slope float64, direction string) {
	if direction == "" {
		direction = classifySlope(slope, label)
	}
	fmt.Fprintf(
		b,
		"| %s | %+.4f | %s |\n",
		label,
		slope,
		direction,
	)
}

func classifySlope(slope float64, metric string) string {
	if math.Abs(slope) < 0.005 {
		return trendStable
	}
	// Health metrics: positive = improving
	isHealth := strings.Contains(metric, "Health") || strings.Contains(metric, "health")
	if isHealth {
		if slope > 0 {
			return trendImproving
		}
		return trendDegrading
	}
	// Non-health (basin depth, L0): positive = degrading
	if slope > 0 {
		return trendDegrading
	}
	return trendImproving
}

// SaveEvolutionHistory 保存 run 摘要到历史目录（带时间戳的文件名）
func SaveEvolutionHistory(historyDir, name string, summaryJSON []byte, timestamp time.Time) error {
	if err := os.MkdirAll(historyDir, 0755); err != nil {
		return err
	}
	filename := fmt.Sprintf("%s-%s.json", name, timestamp.Format("20060102-150405"))
	path := filepath.Join(historyDir, filename)
	return os.WriteFile(path, summaryJSON, 0644)
}

// writeDriftSection appends the Drift Analysis markdown table.
func (r *EvolutionReport) writeDriftSection(b *strings.Builder) {
	// === Drift Analysis section ===
	if r.RunCount >= 3 {
		drift := r.ComputeDrift(3)
		b.WriteString("## Drift Analysis\n\n")
		b.WriteString("Compares the **most recent run** against the **trailing 3-run average** (excl. latest).\n\n")
		b.WriteString("| Metric | Last Run | Avg (prev 3) | Delta | Signal |\n")
		b.WriteString("|--------|----------|-------------|-------|--------|\n")
		for _, m := range drift.Metrics {
			sig := m.Signal
			if sig == "WARN" {
				sig = "⚠️ " + sig
			}
			fmt.Fprintf(
				b,
				"| %s | %.3f | %.3f | %+.3f | %s |\n",
				m.Name,
				m.LastValue,
				m.AvgValue,
				m.Delta,
				sig,
			)
		}
		if drift.BasinDrift != "" {
			basinSig := ""
			if drift.BasinWorsening {
				basinSig = " ⚠️ worsening"
			}
			fmt.Fprintf(
				b,
				"| Basin Trajectory | %s | | |%s |\n",
				drift.BasinDrift,
				basinSig,
			)
		}
		if drift.Escalation {
			fmt.Fprintf(b, "| Escalation | detected | | | ⚠️ WARN |\n")
		}
		if drift.RegimeShift {
			fmt.Fprintf(b, "| Regime Shift | detected | | | ⚠️ WARN |\n")
		}
		b.WriteString("\n")
	}

}

// writeRunHistorySection appends the run history markdown table.
func (r EvolutionReport) writeRunHistorySection(b *strings.Builder) {
	b.WriteString("## Run History\n\n")
	b.WriteString("| # | Date | Health | Storage | Repl | Cluster | Basin | Depth | " +
		"L0 Peak | Osc | Deg? | Conv | Recov(s) | Persist(s) |\n")
	b.WriteString("|---|------|--------|---------|------|---------|-------|-------|" +
		"---------|-----|------|------|----------|------------|\n")
	for i, run := range r.Runs {
		osc := ""
		if run.OscillationDetected {
			osc = "OSC"
		} else if run.LimitCycle {
			osc = "CYC"
		}
		deg := ""
		if run.InDegradation {
			deg = "DEG"
		} else if run.DegradationLevel == "FAIL" {
			deg = "FAIL"
		}
		recStr := "-"
		if run.RecoveryDurationSec > 0 {
			recStr = fmt.Sprintf("%.0f", run.RecoveryDurationSec)
		}
		persStr := "-"
		if run.PersistenceDurationSec > 0 {
			persStr = fmt.Sprintf("%.0f", run.PersistenceDurationSec)
		}
		convStr := "-"
		if run.Converging && run.ConvergenceProb > 0 {
			convStr = fmt.Sprintf("%.0f%%", run.ConvergenceProb*100)
		}
		fmt.Fprintf(
			b,
			"| %d | %s | %.2f | %.2f | %.2f | %.2f | %s | %.2f | %.1f | %s | %s | %s | %s | %s |\n",
			i+1,
			run.Timestamp.Format("01-02"),
			run.HealthOverall,
			run.HealthStorage,
			run.HealthRepl,
			run.HealthCluster,
			run.Basin,
			run.BasinDepth,
			run.L0Peak,
			osc,
			deg,
			convStr,
			recStr,
			persStr,
		)
	}
	b.WriteString("\n")
}
