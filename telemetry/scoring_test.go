package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"
)

// ── helpers ─────────────────────────────────────────────────────────────────

func approx(t *testing.T, name string, got, want, relTol float64) {
	t.Helper()
	tol := math.Abs(want) * relTol
	if tol < 1e-9 {
		tol = 1e-9
	}
	if math.Abs(got-want) > tol {
		t.Fatalf("%s = %v, want %v (±%v)", name, got, want, tol)
	}
}

func msDur(v float64) time.Duration { return time.Duration(v * float64(time.Millisecond)) }

// mk builds n identical results.
func mk(n, wave, stepBots int, latencyMs float64, success, correct bool) []Result {
	out := make([]Result, n)
	for i := range out {
		out[i] = Result{BotID: i, Wave: wave, StepBots: stepBots, Latency: msDur(latencyMs), Success: success, Correct: correct}
	}
	return out
}

func cat(parts ...[]Result) []Result {
	var out []Result
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// ── percentile ──────────────────────────────────────────────────────────────

func TestPercentile(t *testing.T) {
	seq := func(n int) []float64 {
		s := make([]float64, n)
		for i := range s {
			s[i] = float64(i + 1)
		}
		return s
	}
	cases := []struct {
		name string
		in   []float64
		p    float64
		want float64
	}{
		{"empty", nil, 99, 0},
		{"single", []float64{7}, 99, 7},
		{"p50 of 1..100", seq(100), 50, 50},
		{"p99 of 1..100", seq(100), 99, 99},
		{"p100 is max", seq(100), 100, 100},
		{"p0 is min (no index -1)", seq(100), 0, 1},
		{"p99 of 10 samples is the 10th", seq(10), 99, 10},
		// Original formula p/100.0*n returned rank 1000 (the max) here; correct is 999.
		{"p99.9 of 1..1000 is 999", seq(1000), 99.9, 999},
		{"p>100 clamps", seq(10), 250, 10},
		{"p<0 clamps", seq(10), -5, 1},
	}
	for _, c := range cases {
		if got := percentile(c.in, c.p); got != c.want {
			t.Errorf("%s: percentile(p=%v) = %v, want %v", c.name, c.p, got, c.want)
		}
	}
}

// ── histogram recording ─────────────────────────────────────────────────────

func TestRecordLatencyClampsInsteadOfDropping(t *testing.T) {
	h := newHistogram()
	if recordLatency(h, 5*time.Millisecond) {
		t.Error("normal latency must not be reported as clamped")
	}
	if !recordLatency(h, 90*time.Second) {
		t.Error("90s latency exceeds the 60s range and should be clamped")
	}
	if !recordLatency(h, 0) {
		t.Error("0 latency is below the 1µs minimum and should be clamped")
	}
	if !recordLatency(h, -time.Second) {
		t.Error("negative latency should be clamped")
	}
	if h.TotalCount() != 4 {
		t.Fatalf("all 4 samples must be recorded, got %d", h.TotalCount())
	}
}

// ── scoreWave ───────────────────────────────────────────────────────────────

func TestScoreWaveEmptyIsNotNaN(t *testing.T) {
	ws := scoreWave(nil, 5, "Chaos Testing")
	if ws.WaveNum != 5 || ws.Label != "Chaos Testing" {
		t.Fatalf("metadata lost: %+v", ws)
	}
	for name, v := range map[string]float64{"score": ws.Score, "sr": ws.SuccessRate, "cr": ws.Correctness, "p99": ws.P99} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			t.Errorf("%s = %v; must be finite", name, v)
		}
	}
	if _, err := json.Marshal(ws); err != nil {
		t.Fatalf("empty wave must be JSON-serialisable: %v", err)
	}
}

func TestScoreWavePercentiles(t *testing.T) {
	var rs []Result
	for i := 1; i <= 100; i++ {
		rs = append(rs, Result{Wave: 1, Latency: msDur(float64(i)), Success: true, Correct: true})
	}
	ws := scoreWave(rs, 1, "Limit Orders")
	// HdrHistogram (3 significant digits) reports the top of the value's bucket,
	// so allow 0.2% relative error.
	approx(t, "p50", ws.P50, 50, 0.002)
	approx(t, "p90", ws.P90, 90, 0.002)
	approx(t, "p99", ws.P99, 99, 0.002)
	approx(t, "p99.9", ws.P999, 100, 0.002)
	approx(t, "success", ws.SuccessRate, 100, 1e-9)
	approx(t, "correct", ws.Correctness, 100, 1e-9)
}

func TestScoreWaveSubMillisecondResolution(t *testing.T) {
	// Old code clamped everything <1 ms to 1 ms, so a 250µs engine looked 4x slower.
	rs := mk(200, 1, 0, 0.25, true, true)
	ws := scoreWave(rs, 1, "x")
	approx(t, "p50", ws.P50, 0.25, 0.01)
	approx(t, "p99", ws.P99, 0.25, 0.01)
}

func TestScoreWaveSlowRequestsAreNotDropped(t *testing.T) {
	// Old code ignored RecordValue's error, silently discarding >60s samples
	// and making a hanging engine look fast at p99.9.
	rs := cat(mk(99, 1, 0, 10, true, true), mk(1, 1, 0, 90_000, false, false))
	ws := scoreWave(rs, 1, "x")
	approx(t, "p99.9 (clamped to 60s)", ws.P999, 60_000, 0.002)
	approx(t, "success", ws.SuccessRate, 99, 1e-9)
}

func TestScoreWaveSuccessAndCorrectness(t *testing.T) {
	var rs []Result
	for i := 0; i < 10; i++ {
		rs = append(rs, Result{Latency: msDur(10), Success: i < 8, Correct: i < 5})
	}
	ws := scoreWave(rs, 1, "x")
	approx(t, "success", ws.SuccessRate, 80, 1e-9)
	approx(t, "correct", ws.Correctness, 50, 1e-9)
}

func TestComputeScore(t *testing.T) {
	approx(t, "perfect 49ms", computeScore(49, 49, 100, 100), 400, 1e-9) // (1000/50)^2
	approx(t, "half success", computeScore(49, 49, 50, 100), 200, 1e-9)
	approx(t, "half correct", computeScore(49, 49, 100, 50), 200, 1e-9)
	approx(t, "worse tail", computeScore(9, 99, 100, 100), 100*10, 1e-9) // 100 * 10
	if computeScore(10, 10, 0, 100) != 0 {
		t.Error("0% success must score 0")
	}
}

func TestScoreWaveScoreMatchesFormula(t *testing.T) {
	rs := cat(mk(90, 1, 0, 20, true, true), mk(10, 1, 0, 20, false, false))
	ws := scoreWave(rs, 1, "x")
	approx(t, "score", ws.Score, computeScore(ws.P99, ws.P999, ws.SuccessRate, ws.Correctness), 1e-12)
}

// ── computeTPS ──────────────────────────────────────────────────────────────

func TestComputeTPS(t *testing.T) {
	base := time.Now().UnixNano()

	if computeTPS(nil) != 0 {
		t.Error("empty → 0")
	}

	// Old fleet: no StartedAt. Old code returned len/15 (e.g. 1600/15 = 106.7 for
	// every wave). We must return 0 rather than invent a number.
	if got := computeTPS(mk(1600, 1, 0, 10, true, true)); got != 0 {
		t.Errorf("results without timestamps must give 0 TPS, got %v", got)
	}

	// 100 orders, one every 10ms, each taking 10ms → span 990+10 = 1000ms → 100 TPS.
	var rs []Result
	for i := 0; i < 100; i++ {
		rs = append(rs, Result{StartedAt: base + int64(i)*int64(10*time.Millisecond), Latency: 10 * time.Millisecond})
	}
	approx(t, "tps", computeTPS(rs), 100, 1e-6)

	// Degenerate sub-millisecond span → 0, not a huge number.
	tiny := []Result{{StartedAt: base, Latency: 100 * time.Microsecond}, {StartedAt: base, Latency: 100 * time.Microsecond}}
	if got := computeTPS(tiny); got != 0 {
		t.Errorf("sub-ms span should yield 0, got %v", got)
	}
}

// ── buildFinal ──────────────────────────────────────────────────────────────

func TestBuildFinalNoResults(t *testing.T) {
	if _, _, err := buildFinal("c1", nil); !errors.Is(err, ErrNoResults) {
		t.Fatalf("want ErrNoResults, got %v", err)
	}
	// Only unknown wave numbers → also nothing scoreable.
	if _, _, err := buildFinal("c1", mk(5, 0, 0, 10, true, true)); !errors.Is(err, ErrNoResults) {
		t.Fatalf("wave 0 only: want ErrNoResults, got %v", err)
	}
}

func TestBuildFinalMissingWaveDoesNotProduceNaN(t *testing.T) {
	// Chaos wave (5) never arrived (e.g. consumer timeout). Old code produced
	// NaN scores and json.Marshal failed, so nothing reached the leaderboard.
	rs := cat(
		mk(100, 1, 0, 10, true, true),
		mk(100, 2, 0, 10, true, true),
		mk(100, 3, 0, 10, true, true),
		mk(100, 4, 0, 10, true, true),
	)
	final, missing, err := buildFinal("c1", rs)
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 1 || missing[0] != 5 {
		t.Fatalf("missing = %v, want [5]", missing)
	}
	if len(final.Waves) != 4 {
		t.Fatalf("scored %d waves, want 4", len(final.Waves))
	}
	for name, v := range map[string]float64{"score": final.OverallScore, "p99": final.OverallP99, "sr": final.OverallSR} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			t.Errorf("%s = %v; must be finite", name, v)
		}
	}
	if _, err := json.Marshal(final); err != nil {
		t.Fatalf("final score must serialise: %v", err)
	}
}

func TestBuildFinalIncludesWave6AndLabels(t *testing.T) {
	var rs []Result
	for w := 1; w <= 6; w++ {
		rs = append(rs, mk(20, w, 0, 10, true, true)...)
	}
	final, missing, err := buildFinal("c1", rs)
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 0 {
		t.Errorf("missing = %v, want none", missing)
	}
	if len(final.Waves) != 6 {
		t.Fatalf("got %d waves, want 6 (wave 6 was previously never scored)", len(final.Waves))
	}
	if final.Waves[5].WaveNum != 6 || final.Waves[5].Label != "BTC Multi-Instrument" {
		t.Errorf("wave 6 = %+v", final.Waves[5])
	}
	for i := 1; i < len(final.Waves); i++ {
		if final.Waves[i-1].WaveNum >= final.Waves[i].WaveNum {
			t.Error("waves must be sorted ascending")
		}
	}
}

func TestBuildFinalOverallScoreIsMeanOfWaveScores(t *testing.T) {
	// Fast wave vs slow wave → very different wave scores.
	rs := cat(mk(100, 1, 0, 9, true, true), mk(100, 2, 0, 99, true, true))
	final, _, err := buildFinal("c1", rs)
	if err != nil {
		t.Fatal(err)
	}
	want := (final.Waves[0].Score + final.Waves[1].Score) / 2
	approx(t, "overall", final.OverallScore, want, 1e-12)
	if final.Waves[0].Score <= final.Waves[1].Score {
		t.Error("faster wave must score higher")
	}
}

func TestBuildFinalIgnoresUnknownWavesAndPoolsSuccess(t *testing.T) {
	rs := cat(
		mk(50, 1, 0, 10, true, true),
		mk(50, 2, 0, 10, false, false),
		mk(1000, 99, 0, 1, true, true), // unknown wave: must not affect anything
	)
	final, _, err := buildFinal("c1", rs)
	if err != nil {
		t.Fatal(err)
	}
	if len(final.Waves) != 2 {
		t.Fatalf("scored %d waves, want 2", len(final.Waves))
	}
	approx(t, "pooled success", final.OverallSR, 50, 1e-9)
	if final.ContestantID != "c1" {
		t.Errorf("contestant = %q", final.ContestantID)
	}
}

func TestBuildFinalOverallPercentilesPoolAllWaves(t *testing.T) {
	// 990 fast + 10 slow across two waves → pooled p99 is 10 ms, p99.9 is 500 ms.
	rs := cat(mk(495, 1, 0, 10, true, true), mk(495, 2, 0, 10, true, true), mk(10, 2, 0, 500, true, true))
	final, _, _ := buildFinal("c1", rs)
	approx(t, "overall p99", final.OverallP99, 10, 1e-9)
	approx(t, "overall p99.9", final.OverallP999, 500, 1e-9)
}

// ── expected result count ───────────────────────────────────────────────────

func TestStepBotCounts(t *testing.T) {
	cases := map[int][]int{
		100:  {10, 50, 100},
		1000: {100, 500, 1000},
		5:    {1, 2, 5},
		3:    {1, 3}, // duplicates dropped so every step has a distinct size
		1:    {1},
		0:    nil,
		-4:   nil,
	}
	for in, want := range cases {
		if got := fmt.Sprint(stepBotCounts(in)); got != fmt.Sprint(want) {
			t.Fatalf("stepBotCounts(%d) = %v, want %v", in, got, want)
		}
	}
}

func TestExpectedResults(t *testing.T) {
	// 100 bots: waves 1-4 = (10+50+100)=160 each → 640, chaos = 50 → 690.
	// This is the count the orchestrator already hardcoded for blitz.
	cases := []struct {
		bots  int
		multi bool
		want  int
	}{
		{100, false, 690},
		{1000, false, 6900},
		{100, true, 770}, // + BTC wave: steps of 50 bots = 5+25+50 = 80
		{10, false, 69},
	}
	for _, c := range cases {
		if got := expectedResults(c.bots, c.multi); got != c.want {
			t.Errorf("expectedResults(%d, multi=%v) = %d, want %d", c.bots, c.multi, got, c.want)
		}
	}
}

// ── ramp-step attribution ───────────────────────────────────────────────────

// rampWave builds a realistic 100-bot wave: 10 fast, 50 medium, 100 slow orders.
func rampWave(tagged bool) []Result {
	tag := func(n int) int {
		if tagged {
			return n
		}
		return 0
	}
	return cat(
		mk(10, 1, tag(10), 5, true, true),
		mk(50, 1, tag(50), 20, true, true),
		mk(100, 1, tag(100), 300, true, true),
	)
}

func TestGetStepStatsTaggedResults(t *testing.T) {
	rs := rampWave(true)
	// Reverse the stream: tagged grouping must not depend on arrival order.
	for i, j := 0, len(rs)-1; i < j; i, j = i+1, j-1 {
		rs[i], rs[j] = rs[j], rs[i]
	}
	stats := getStepStats(rs, 100, 1)
	if len(stats) != 3 {
		t.Fatalf("got %d steps, want 3", len(stats))
	}
	want := []struct {
		bots int
		p99  float64
	}{{10, 5}, {50, 20}, {100, 300}}
	for i, w := range want {
		if stats[i].BotCount != w.bots {
			t.Errorf("step %d bots = %d, want %d", i, stats[i].BotCount, w.bots)
		}
		approx(t, "p99", stats[i].P99, w.p99, 1e-9)
		approx(t, "sr", stats[i].SR, 100, 1e-9)
	}
}

func TestGetStepStatsLegacyUsesProportionalSplitNotThirds(t *testing.T) {
	// Untagged results from an old fleet, in step order. The old code split 160
	// results into equal thirds (53/53/54), so "step 1" contained 43 results from
	// step 2 and every step was mis-attributed. Proportional split is 10/50/100.
	stats := getStepStats(rampWave(false), 100, 1)
	if len(stats) != 3 {
		t.Fatalf("got %d steps, want 3", len(stats))
	}
	approx(t, "step1 p99", stats[0].P99, 5, 1e-9)
	approx(t, "step2 p99", stats[1].P99, 20, 1e-9)
	approx(t, "step3 p99", stats[2].P99, 300, 1e-9)
	if stats[0].BotCount != 10 || stats[1].BotCount != 50 || stats[2].BotCount != 100 {
		t.Errorf("bot counts = %d/%d/%d", stats[0].BotCount, stats[1].BotCount, stats[2].BotCount)
	}
}

func TestGetStepStatsChaosIsSingleStep(t *testing.T) {
	// Chaos fires maxBots/2 orders in ONE step.
	tagged := mk(50, 5, 50, 12, true, true)
	stats := getStepStats(tagged, 100, 5)
	if len(stats) != 1 || stats[0].BotCount != 50 {
		t.Fatalf("tagged chaos: %+v", stats)
	}
	untagged := mk(50, 5, 0, 12, true, true)
	stats = getStepStats(untagged, 100, 5)
	if len(stats) != 1 || stats[0].BotCount != 50 {
		t.Fatalf("legacy chaos: %+v", stats)
	}
}

func TestGetStepStatsEdgeCases(t *testing.T) {
	if got := getStepStats(nil, 100, 1); got != nil {
		t.Errorf("empty → nil, got %v", got)
	}
	if got := getStepStats(mk(2, 1, 0, 5, true, true), 100, 1); got != nil {
		t.Errorf("too few untagged results to split into 3 steps → nil, got %v", got)
	}
}

// ── classification & breaking point ─────────────────────────────────────────

func TestClassifyStep(t *testing.T) {
	cases := []struct {
		p99, sr float64
		want    StepClass
	}{
		{30, 100, StepStable},
		{49.9, 99, StepStable},
		{50, 100, StepDegraded},   // boundary: p99 == 50
		{30, 97, StepDegraded},    // old code left this unclassified
		{30, 95, StepDegraded},    // boundary: sr == 95
		{30, 98.99, StepDegraded}, // just under stable success rate
		{30, 94.9, StepBroken},
		{199.9, 99, StepDegraded},
		{200, 100, StepBroken}, // boundary: p99 == 200
		{300, 50, StepBroken},
	}
	for _, c := range cases {
		if got := classifyStep(StepStats{P99: c.p99, SR: c.sr}); got != c.want {
			t.Errorf("classifyStep(p99=%v, sr=%v) = %v, want %v", c.p99, c.sr, got, c.want)
		}
	}
}

func TestAnalyzeBreakingPoint(t *testing.T) {
	stable := func(b int) StepStats { return StepStats{BotCount: b, P99: 10, SR: 100} }
	degraded := func(b int) StepStats { return StepStats{BotCount: b, P99: 80, SR: 98} }
	broken := func(b int) StepStats { return StepStats{BotCount: b, P99: 400, SR: 60} }

	cases := []struct {
		name  string
		steps []StepStats
		want  BreakingPoint
	}{
		{"empty", nil, BreakingPoint{}},
		{"all stable", []StepStats{stable(10), stable(50), stable(100)}, BreakingPoint{StableUpTo: 100}},
		{"stable→degraded→broken", []StepStats{stable(10), degraded(50), broken(100)}, BreakingPoint{StableUpTo: 10, DegradationAt: 50, BreakingAt: 100}},
		// A lucky stable step after a broken one must not extend StableUpTo.
		{"stable→broken→stable", []StepStats{stable(10), broken(50), stable(100)}, BreakingPoint{StableUpTo: 10, BreakingAt: 50}},
		{"degraded from the start", []StepStats{degraded(10), degraded(50), broken(100)}, BreakingPoint{StableUpTo: 0, DegradationAt: 10, BreakingAt: 100}},
		{"gap case p99<50 & sr=97 is degraded", []StepStats{stable(10), {BotCount: 50, P99: 30, SR: 97}}, BreakingPoint{StableUpTo: 10, DegradationAt: 50}},
	}
	for _, c := range cases {
		if got := analyzeBreakingPoint(c.steps); got != c.want {
			t.Errorf("%s: got %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestBreakingPointEndToEnd(t *testing.T) {
	// A realistic wave where the engine falls over at the 100-bot step. With the
	// old equal-thirds split this was misreported because steps were mixed.
	stats := getStepStats(rampWave(true), 100, 1)
	bp := analyzeBreakingPoint(stats)
	want := BreakingPoint{StableUpTo: 50, BreakingAt: 100}
	if bp != want {
		t.Fatalf("got %+v, want %+v", bp, want)
	}
}

func TestDescribeBreakingPoint(t *testing.T) {
	cases := []struct {
		bp       BreakingPoint
		contains string
	}{
		{BreakingPoint{StableUpTo: 50, BreakingAt: 100}, "breaking point at 100 bots"},
		{BreakingPoint{StableUpTo: 10, DegradationAt: 50}, "degradation starts at 50 bots"},
		{BreakingPoint{StableUpTo: 100}, "Stable across all load levels"},
	}
	for _, c := range cases {
		if got := describeBreakingPoint(c.bp); !contains(got, c.contains) {
			t.Errorf("describe(%+v) = %q, want it to contain %q", c.bp, got, c.contains)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// ── latency buckets ─────────────────────────────────────────────────────────

func TestBucketCounts(t *testing.T) {
	mkLat := func(vals ...float64) []Result {
		var rs []Result
		for _, v := range vals {
			rs = append(rs, Result{Latency: msDur(v)})
		}
		return rs
	}
	// idx: 0:<10  1:10-50  2:50-100  3:100-250  4:250-500  5:500+
	rs := mkLat(0, 9.999, 10, 49.9, 50, 99.9, 100, 249, 250, 499, 500, 90_000)
	got := bucketCounts(rs)
	want := []int{2, 2, 2, 2, 2, 2}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("buckets = %v, want %v", got, want)
		}
	}
	// Sub-zero (clock skew) and >60 s must still be counted exactly once.
	odd := bucketCounts(mkLat(-1, 70_000))
	total := 0
	for _, c := range odd {
		total += c
	}
	if total != 2 {
		t.Fatalf("every result must land in exactly one bucket, got %v", odd)
	}
}

func TestLabelFor(t *testing.T) {
	if labelFor(5) != "Chaos Testing" || labelFor(6) != "BTC Multi-Instrument" {
		t.Error("known labels wrong")
	}
	if labelFor(42) != "Wave 42" {
		t.Errorf("unknown wave label = %q", labelFor(42))
	}
}
