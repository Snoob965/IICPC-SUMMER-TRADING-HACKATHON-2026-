package main

// scoring.go holds all pure logic for telemetry: percentiles, scoring, ramp-step
// analysis and breaking-point detection. It deliberately imports nothing from
// Redis or Redpanda so every function here can be unit-tested without
// infrastructure. I/O (Redpanda consume, Redis push, printing) lives in main.go.

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	hdrhistogram "github.com/HdrHistogram/hdrhistogram-go"
)

// ── Tunables ────────────────────────────────────────────────────────────────

const (
	// Latencies are recorded in MICROSECONDS (not ms) so sub-millisecond engines
	// are not all clamped to 1 ms. Range 1 µs – 60 s, 3 significant digits.
	hdrMinUs  int64 = 1
	hdrMaxUs  int64 = 60_000_000
	hdrSigFig       = 3

	// Ramp-step classification thresholds.
	stableP99Ms = 50.0  // p99 below this AND success >= stableSRPct  → stable
	brokenP99Ms = 200.0 // p99 at/above this OR success < brokenSRPct → broken
	stableSRPct = 99.0
	brokenSRPct = 95.0

	minSamplesForP99 = 1000
)

var waveLabels = map[int]string{
	1: "Limit Orders",
	2: "Market Orders",
	3: "Cancel Orders",
	4: "Mixed Sustained",
	5: "Chaos Testing",
	6: "BTC Multi-Instrument",
}

// requiredWaves are the waves every run must produce. Wave 6 is optional
// (only produced with the bot fleet's --multi flag).
var requiredWaves = []int{1, 2, 3, 4, 5}

// ErrNoResults is returned when there is nothing to score. Callers must NOT
// push anything to the leaderboard in this case.
var ErrNoResults = errors.New("no scoreable results")

// ── Types ───────────────────────────────────────────────────────────────────

type Result struct {
	BotID     int           `json:"bot_id"`
	OrderType string        `json:"order_type"`
	Latency   time.Duration `json:"latency_ns"`
	Success   bool          `json:"success"`
	Correct   bool          `json:"correct"`
	Wave      int           `json:"wave"`
	StartedAt int64         `json:"started_at_ns"` // unix ns — for real TPS
	// StepBots is the ramp-step size (number of bots in the step) this order was
	// fired in. It lets telemetry attribute results to the right ramp step
	// instead of guessing from position in the stream. 0 = untagged (old fleet).
	StepBots int `json:"step_bots"`
}

type WaveScore struct {
	WaveNum     int     `json:"wave_num"`
	Label       string  `json:"label"`
	P50         float64 `json:"p50_ms"`
	P90         float64 `json:"p90_ms"`
	P99         float64 `json:"p99_ms"`
	P999        float64 `json:"p999_ms"`
	SuccessRate float64 `json:"success_rate"`
	Correctness float64 `json:"correctness"`
	TPS         float64 `json:"tps"`
	Score       float64 `json:"score"`
}

type FinalScore struct {
	ContestantID string      `json:"contestant_id"`
	Waves        []WaveScore `json:"waves"`
	OverallScore float64     `json:"overall_score"`
	OverallP99   float64     `json:"overall_p99"`
	OverallP999  float64     `json:"overall_p999"`
	OverallSR    float64     `json:"overall_success_rate"`
}

type StepStats struct {
	BotCount int
	P99      float64
	SR       float64
}

type StepClass int

const (
	StepStable StepClass = iota
	StepDegraded
	StepBroken
)

type BreakingPoint struct {
	StableUpTo    int // largest step size such that it AND every smaller step were stable
	DegradationAt int // first step size classified degraded (0 = never)
	BreakingAt    int // first step size classified broken   (0 = never)
}

// ── Basic helpers ───────────────────────────────────────────────────────────

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// percentile returns the nearest-rank percentile of an ASCENDING-sorted slice.
// p is clamped to [0,100]; an empty slice yields 0.
func percentile(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if p < 0 {
		p = 0
	}
	if p > 100 {
		p = 100
	}
	// Multiply BEFORE dividing. The original `p/100.0*n` accumulates float error
	// and picked rank 1000 (the max) for p99.9 over 1000 samples instead of 999.
	rank := p * float64(n) / 100.0
	idx := int(math.Ceil(rank)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx > n-1 {
		idx = n - 1
	}
	return sorted[idx]
}

func sortedLatenciesMs(results []Result) []float64 {
	out := make([]float64, 0, len(results))
	for _, r := range results {
		out = append(out, ms(r.Latency))
	}
	sort.Float64s(out)
	return out
}

func newHistogram() *hdrhistogram.Histogram {
	return hdrhistogram.New(hdrMinUs, hdrMaxUs, hdrSigFig)
}

// recordLatency records d into h (microseconds). Values outside the histogram's
// range are clamped rather than silently dropped, and the return value reports
// whether clamping happened.
func recordLatency(h *hdrhistogram.Histogram, d time.Duration) (clamped bool) {
	us := d.Microseconds()
	if us < hdrMinUs {
		us, clamped = hdrMinUs, true
	}
	if us > hdrMaxUs {
		us, clamped = hdrMaxUs, true
	}
	_ = h.RecordValue(us) // cannot fail after clamping
	return clamped
}

func buildHistogram(results []Result) *hdrhistogram.Histogram {
	h := newHistogram()
	for _, r := range results {
		recordLatency(h, r.Latency)
	}
	return h
}

func quantileMs(h *hdrhistogram.Histogram, q float64) float64 {
	return float64(h.ValueAtQuantile(q)) / 1000.0
}

// computeScore is the single scoring formula:
//
//	score = (1000/(p99+1)) * (1000/(p999+1)) * successRate * correctness
//
// Rates are percentages (0–100). The bot fleet carries an identical copy
// (waveScore) and a test in each module pins both to the same expected values.
func computeScore(p99Ms, p999Ms, successRatePct, correctnessPct float64) float64 {
	return (1000.0 / (p99Ms + 1.0)) * (1000.0 / (p999Ms + 1.0)) *
		(successRatePct / 100.0) * (correctnessPct / 100.0)
}

// ── TPS ─────────────────────────────────────────────────────────────────────

// computeTPS = completed orders / wall-clock span from first send to last
// response. It returns 0 when timestamps are missing (old fleet) instead of
// inventing a number. NOTE: the span includes the idle gaps between ramp steps,
// so this is the *achieved average rate over the wave*, not engine capacity.
func computeTPS(results []Result) float64 {
	if len(results) == 0 {
		return 0
	}
	var minNs, maxNs int64 = math.MaxInt64, 0
	for _, r := range results {
		if r.StartedAt <= 0 {
			continue
		}
		if r.StartedAt < minNs {
			minNs = r.StartedAt
		}
		if end := r.StartedAt + int64(r.Latency); end > maxNs {
			maxNs = end
		}
	}
	if maxNs <= minNs {
		return 0
	}
	elapsed := float64(maxNs-minNs) / 1e9
	if elapsed < 0.001 {
		return 0
	}
	return float64(len(results)) / elapsed
}

// ── Wave scoring ────────────────────────────────────────────────────────────

func scoreWave(results []Result, waveNum int, label string) WaveScore {
	// An empty wave must never produce NaN (0/0) — json.Marshal rejects NaN and
	// the whole leaderboard write would silently fail.
	if len(results) == 0 {
		return WaveScore{WaveNum: waveNum, Label: label}
	}

	hist := newHistogram()
	success, correct := 0, 0
	for _, r := range results {
		recordLatency(hist, r.Latency)
		if r.Success {
			success++
		}
		if r.Correct {
			correct++
		}
	}
	total := float64(len(results))
	sr := float64(success) / total * 100
	cr := float64(correct) / total * 100
	p99 := quantileMs(hist, 99)
	p999 := quantileMs(hist, 99.9)

	return WaveScore{
		WaveNum:     waveNum,
		Label:       label,
		P50:         quantileMs(hist, 50),
		P90:         quantileMs(hist, 90),
		P99:         p99,
		P999:        p999,
		SuccessRate: sr,
		Correctness: cr,
		TPS:         computeTPS(results),
		Score:       computeScore(p99, p999, sr, cr),
	}
}

func labelFor(wave int) string {
	if l, ok := waveLabels[wave]; ok {
		return l
	}
	return fmt.Sprintf("Wave %d", wave)
}

func groupByWave(results []Result) map[int][]Result {
	m := map[int][]Result{}
	for _, r := range results {
		m[r.Wave] = append(m[r.Wave], r)
	}
	return m
}

// buildFinal scores every known wave present in results (1–6). Waves with no
// data are NOT scored as zero and do not dilute the average; their numbers are
// returned in `missing` (among the required waves 1–5) so the caller can warn.
// Results tagged with unknown wave numbers are ignored.
func buildFinal(contestantID string, results []Result) (FinalScore, []int, error) {
	byWave := groupByWave(results)

	var nums []int
	for n := range byWave {
		if _, known := waveLabels[n]; known && len(byWave[n]) > 0 {
			nums = append(nums, n)
		}
	}
	if len(nums) == 0 {
		return FinalScore{}, nil, ErrNoResults
	}
	sort.Ints(nums)

	var (
		waves      []WaveScore
		scoreSum   float64
		successSum int
		count      int
		all        []Result
	)
	for _, n := range nums {
		rs := byWave[n]
		ws := scoreWave(rs, n, labelFor(n))
		waves = append(waves, ws)
		scoreSum += ws.Score
		all = append(all, rs...)
		for _, r := range rs {
			count++
			if r.Success {
				successSum++
			}
		}
	}

	var missing []int
	for _, n := range requiredWaves {
		if len(byWave[n]) == 0 {
			missing = append(missing, n)
		}
	}

	lat := sortedLatenciesMs(all)
	return FinalScore{
		ContestantID: contestantID,
		Waves:        waves,
		OverallScore: scoreSum / float64(len(waves)),
		OverallP99:   percentile(lat, 99),
		OverallP999:  percentile(lat, 99.9),
		OverallSR:    float64(successSum) / float64(count) * 100,
	}, missing, nil
}

// ── Expected result count ───────────────────────────────────────────────────

// stepBotCounts mirrors the bot fleet's ramp: 10% → 50% → 100% of maxBots.
// Zero-sized steps are dropped. Keep identical to bot-fleet/fleet.go.
func stepBotCounts(maxBots int) []int {
	if maxBots <= 0 {
		return nil
	}
	first := maxBots / 10
	if first == 0 {
		first = 1
	}
	var out []int
	for _, n := range []int{first, maxBots / 2, maxBots} {
		// strictly increasing: drop zero-sized and duplicate steps (tiny fleets),
		// otherwise two steps would share a step size and be merged downstream.
		if n > 0 && (len(out) == 0 || n > out[len(out)-1]) {
			out = append(out, n)
		}
	}
	return out
}

func sumInts(xs []int) int {
	s := 0
	for _, x := range xs {
		s += x
	}
	return s
}

// expectedResults is how many results a full run produces: waves 1–4 each ramp
// through stepBotCounts(maxBots); the chaos wave is a single step of
// maxBots/2; the optional BTC wave ramps through stepBotCounts(maxBots/2).
func expectedResults(maxBots int, multi bool) int {
	total := 4*sumInts(stepBotCounts(maxBots)) + maxBots/2
	if multi {
		total += sumInts(stepBotCounts(maxBots / 2))
	}
	return total
}

// ── Ramp-step analysis ──────────────────────────────────────────────────────

type stepGroup struct {
	bots    int
	results []Result
}

// groupSteps attributes results to ramp steps. Results tagged with StepBots are
// grouped exactly (ascending). If the fleet is old and results are untagged, we
// fall back to splitting the stream *proportionally* to the step sizes — NOT
// equal thirds, because the steps are 10%/50%/100% of maxBots, i.e. 1:5:10.
func groupSteps(results []Result, maxBots, waveNum int) []stepGroup {
	tagged := map[int][]Result{}
	for _, r := range results {
		if r.StepBots > 0 {
			tagged[r.StepBots] = append(tagged[r.StepBots], r)
		}
	}
	if len(tagged) > 0 {
		keys := make([]int, 0, len(tagged))
		for k := range tagged {
			keys = append(keys, k)
		}
		sort.Ints(keys)
		out := make([]stepGroup, 0, len(keys))
		for _, k := range keys {
			out = append(out, stepGroup{bots: k, results: tagged[k]})
		}
		return out
	}

	// ── legacy fallback (untagged results, assumed to be in step order) ──
	switch waveNum {
	case 5: // chaos is a single step of maxBots/2
		if len(results) == 0 {
			return nil
		}
		return []stepGroup{{bots: maxBots / 2, results: results}}
	case 6:
		maxBots = maxBots / 2
	}
	counts := stepBotCounts(maxBots)
	n := len(results)
	if n < len(counts) || len(counts) == 0 {
		return nil
	}
	weight := sumInts(counts)
	var out []stepGroup
	cursor := 0
	for i, c := range counts {
		size := int(math.Round(float64(n) * float64(c) / float64(weight)))
		if i == len(counts)-1 || cursor+size > n {
			size = n - cursor
		}
		out = append(out, stepGroup{bots: c, results: results[cursor : cursor+size]})
		cursor += size
	}
	return out
}

func getStepStats(results []Result, maxBots, waveNum int) []StepStats {
	var stats []StepStats
	for _, g := range groupSteps(results, maxBots, waveNum) {
		if len(g.results) == 0 {
			continue
		}
		success := 0
		for _, r := range g.results {
			if r.Success {
				success++
			}
		}
		stats = append(stats, StepStats{
			BotCount: g.bots,
			P99:      percentile(sortedLatenciesMs(g.results), 99),
			SR:       float64(success) / float64(len(g.results)) * 100,
		})
	}
	return stats
}

// classifyStep has no gaps: every (p99, success-rate) pair maps to exactly one
// class. (The previous if/else chain left e.g. p99=30ms & success=97% unclassified.)
func classifyStep(s StepStats) StepClass {
	switch {
	case s.P99 >= brokenP99Ms || s.SR < brokenSRPct:
		return StepBroken
	case s.P99 < stableP99Ms && s.SR >= stableSRPct:
		return StepStable
	default:
		return StepDegraded
	}
}

// analyzeBreakingPoint expects steps in ASCENDING load order. StableUpTo only
// extends while every step so far was stable — a lucky stable step after a
// broken one does not count.
func analyzeBreakingPoint(steps []StepStats) BreakingPoint {
	var bp BreakingPoint
	stillStable := true
	for _, s := range steps {
		switch classifyStep(s) {
		case StepStable:
			if stillStable {
				bp.StableUpTo = s.BotCount
			}
		case StepDegraded:
			stillStable = false
			if bp.DegradationAt == 0 {
				bp.DegradationAt = s.BotCount
			}
		case StepBroken:
			stillStable = false
			if bp.BreakingAt == 0 {
				bp.BreakingAt = s.BotCount
			}
		}
	}
	return bp
}

func describeBreakingPoint(bp BreakingPoint) string {
	switch {
	case bp.BreakingAt > 0:
		return fmt.Sprintf("✗ Stable up to %d bots | breaking point at %d bots", bp.StableUpTo, bp.BreakingAt)
	case bp.DegradationAt > 0:
		return fmt.Sprintf("⚠ Stable up to %d bots | degradation starts at %d bots", bp.StableUpTo, bp.DegradationAt)
	default:
		return fmt.Sprintf("✓ Stable across all load levels (p99 < %.0fms throughout)", stableP99Ms)
	}
}

// ── Latency distribution buckets ────────────────────────────────────────────

type latencyBucket struct {
	Label string
	LoMs  float64 // inclusive
	HiMs  float64 // exclusive
}

var latencyBuckets = []latencyBucket{
	{"0-10ms", math.Inf(-1), 10},
	{"10-50ms", 10, 50},
	{"50-100ms", 50, 100},
	{"100-250ms", 100, 250},
	{"250-500ms", 250, 500},
	{"500ms+", 500, math.Inf(1)},
}

// bucketCounts assigns every result to exactly one bucket (half-open intervals),
// so the counts always sum to len(results).
func bucketCounts(results []Result) []int {
	counts := make([]int, len(latencyBuckets))
	for _, r := range results {
		v := ms(r.Latency)
		for i, b := range latencyBuckets {
			if v >= b.LoMs && v < b.HiMs {
				counts[i]++
				break
			}
		}
	}
	return counts
}