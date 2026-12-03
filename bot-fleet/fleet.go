package main

// fleet.go holds the bot fleet's load-generation and statistics logic. It
// imports only the standard library (no Redis / Redpanda / Cobra) so it can be
// unit-tested against an httptest server. I/O and the CLI live in main.go.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"sort"
	"sync"
	"time"
)

// ── Types ───────────────────────────────────────────────────────────────────

type Order struct {
	BotID    int     `json:"bot_id"`
	Type     string  `json:"type"`
	Side     string  `json:"side"`
	Price    float64 `json:"price"`
	Quantity int     `json:"quantity"`
}

type Result struct {
	BotID        int           `json:"bot_id"`
	OrderType    string        `json:"order_type"`
	Latency      time.Duration `json:"latency_ns"`
	StartedAt    int64         `json:"started_at_ns"`
	Success      bool          `json:"success"`
	ContestantID string        `json:"contestant_id"`
	Correct      bool          `json:"correct"`
	Wave         int           `json:"wave"`
	Instrument   string        `json:"instrument"`
	// StepBots is the size of the ramp step this order was fired in. Telemetry
	// uses it to attribute results to the right step (the old code guessed from
	// position in the stream, which mixed steps together).
	StepBots int `json:"step_bots"`
}

type WaveResult struct {
	WaveNum   int
	Label     string
	OrderType string
	BotCount  int
	Results   []Result
	P50       float64
	P99       float64
	SR        float64
	CR        float64
}

// ── HTTP client ─────────────────────────────────────────────────────────────

const maxBodyBytes = 1 << 20 // never read more than 1 MiB of a response

// httpClient is shared by every bot. The previous code used http.DefaultClient
// (no timeout → a hung engine blocked the fleet forever) and never drained
// response bodies (→ no keep-alive reuse, so every order paid a TCP handshake).
var httpClient = &http.Client{
	Timeout: 10 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        2048,
		MaxIdleConnsPerHost: 2048,
		IdleConnTimeout:     90 * time.Second,
	},
}

// drainAndClose reads (a bounded amount of) the body so the connection can be
// reused, then closes it. Safe to call on every code path.
func drainAndClose(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxBodyBytes))
	_ = resp.Body.Close()
}

// postOrder POSTs an order and decodes the JSON reply. A non-200 status or a
// non-JSON body is an error.
func postOrder(targetURL string, o Order) (map[string]interface{}, error) {
	payload, err := json.Marshal(o)
	if err != nil {
		return nil, err
	}
	resp, err := httpClient.Post(targetURL+"/order", "application/json", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	var m map[string]interface{}
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("invalid JSON reply: %w", err)
	}
	return m, nil
}

// ── Order generation ────────────────────────────────────────────────────────

func makeOrder(botID int, orderType string, instrument string) Order {
	sides := []string{"buy", "sell"}
	side := sides[rand.Intn(2)]
	basePrice := 1820.0
	if instrument == "BTC" {
		basePrice = 95000.0
	}
	price := basePrice + (rand.Float64()*20 - 10)

	switch orderType {
	case "limit":
		return Order{BotID: botID, Type: "limit", Side: side, Price: price, Quantity: rand.Intn(5) + 1}
	case "market":
		return Order{BotID: botID, Type: "market", Side: side, Quantity: rand.Intn(5) + 1}
	case "cancel":
		return Order{BotID: botID, Type: "cancel", Side: side, Quantity: 1}
	case "chaos":
		chaosTypes := []Order{
			{BotID: botID, Type: "limit", Side: "buy", Price: 0, Quantity: 1},
			{BotID: botID, Type: "limit", Side: "sell", Price: 999999999, Quantity: 1},
			{BotID: botID, Type: "limit", Side: "buy", Price: price, Quantity: 0},
			{BotID: botID, Type: "cancel", Side: "buy", Quantity: 1},
			{BotID: botID, Type: "market", Side: side, Quantity: 10000},
		}
		return chaosTypes[rand.Intn(len(chaosTypes))]
	default:
		r := rand.Intn(10)
		if r < 6 {
			return Order{BotID: botID, Type: "limit", Side: side, Price: price, Quantity: rand.Intn(5) + 1}
		} else if r < 9 {
			return Order{BotID: botID, Type: "market", Side: side, Quantity: rand.Intn(5) + 1}
		}
		return Order{BotID: botID, Type: "cancel", Side: side, Quantity: 1}
	}
}

// ── Correctness probes ──────────────────────────────────────────────────────

// validateCorrectness checks the book after a limit order. A transport error,
// non-200 status or undecodable body counts as incorrect (previously a decode
// failure silently passed).
func validateCorrectness(targetURL string, order Order) bool {
	if order.Type != "limit" {
		return true
	}
	resp, err := httpClient.Get(targetURL + "/orderbook")
	if err != nil {
		return false
	}
	defer drainAndClose(resp)
	if resp.StatusCode != http.StatusOK {
		return false
	}

	var book map[string]interface{}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxBodyBytes)).Decode(&book); err != nil {
		return false
	}

	bestBid, hasBid := book["best_bid"].(float64)
	bestAsk, hasAsk := book["best_ask"].(float64)

	if order.Side == "buy" && hasBid {
		return bestBid <= order.Price+10
	}
	if order.Side == "sell" && hasAsk {
		return bestAsk >= order.Price-10
	}
	return true
}

func validateDepth(targetURL string) bool {
	resp, err := httpClient.Get(targetURL + "/orderbook/depth")
	if err != nil {
		return false
	}
	defer drainAndClose(resp)
	if resp.StatusCode != http.StatusOK {
		return false
	}

	var depth map[string]interface{}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxBodyBytes)).Decode(&depth); err != nil {
		return false
	}

	bids, hasBids := depth["bids"]
	asks, hasAsks := depth["asks"]
	if !hasBids || !hasAsks {
		return false
	}

	bidsSlice, _ := bids.([]interface{})
	asksSlice, _ := asks.([]interface{})
	return len(bidsSlice) > 0 && len(asksSlice) > 0
}

// ptpPause is the gap between the two resting orders so their timestamps differ.
var ptpPause = 10 * time.Millisecond

// runPriceTimePriorityTest rests two same-price buys (A then B), sends a market
// sell, and asserts the fill went to A. It fails closed: if the engine does not
// return order IDs / filled_order_id the property cannot be verified → false.
func runPriceTimePriorityTest(targetURL string) bool {
	fmt.Printf("\n[Price-Time Priority Test]\n")
	fmt.Println("  Sending Bot A limit buy at 1820.00...")

	resultA, err := postOrder(targetURL, Order{BotID: 9001, Type: "limit", Side: "buy", Price: 1820.00, Quantity: 5})
	if err != nil {
		fmt.Println("  ✗ Bot A order failed:", err)
		return false
	}
	orderIDA, _ := resultA["order_id"].(string)
	fmt.Printf("  Bot A order accepted: %s\n", orderIDA)

	time.Sleep(ptpPause)

	fmt.Println("  Sending Bot B limit buy at 1820.00 (same price, later time)...")
	resultB, err := postOrder(targetURL, Order{BotID: 9002, Type: "limit", Side: "buy", Price: 1820.00, Quantity: 5})
	if err != nil {
		fmt.Println("  ✗ Bot B order failed:", err)
		return false
	}
	orderIDB, _ := resultB["order_id"].(string)
	fmt.Printf("  Bot B order accepted: %s\n", orderIDB)

	fmt.Println("  Sending market sell qty 5 — should fill Bot A first...")
	resultSell, err := postOrder(targetURL, Order{BotID: 9003, Type: "market", Side: "sell", Quantity: 5})
	if err != nil {
		fmt.Println("  ✗ Market sell failed:", err)
		return false
	}

	// Both IDs are required. Previously an engine that returned no order_id AND
	// no meaningful filled_order_id ("" == "") could be scored as correct.
	if orderIDA == "" || orderIDB == "" {
		fmt.Println("  ⚠ Engine did not return order_id for resting orders — cannot verify price-time priority")
		return false
	}
	filledID, hasFill := resultSell["filled_order_id"].(string)
	if !hasFill || filledID == "" {
		fmt.Println("  ⚠ Engine does not report filled_order_id — cannot verify price-time priority")
		fmt.Println("  ⚠ Add 'filled_order_id' to your /order response to enable this check")
		return false
	}

	if filledID == orderIDA {
		fmt.Println("  ✓ Price-time priority CORRECT — Bot A filled first")
		return true
	}
	fmt.Printf("  ✗ Price-time priority VIOLATED — filled %s instead of %s\n", filledID, orderIDA)
	return false
}

// ── Load generation ─────────────────────────────────────────────────────────

// runBot fires ONE order and reports one Result. Latency covers the full
// request/response cycle (send → body fully read). The extra correctness GET
// happens AFTER the latency is taken, so it never pollutes the number — but it
// does add load to the target on limit-order waves.
func runBot(botID, stepBots int, targetURL, contestantID, orderType string, waveNum int, instrument string, wg *sync.WaitGroup, results chan<- Result) {
	defer wg.Done()

	order := makeOrder(botID, orderType, instrument)
	payload, _ := json.Marshal(order)

	res := Result{
		BotID: botID, OrderType: order.Type, ContestantID: contestantID,
		Wave: waveNum, Instrument: instrument, StepBots: stepBots,
	}

	start := time.Now()
	res.StartedAt = start.UnixNano()
	resp, err := httpClient.Post(targetURL+"/order", "application/json", bytes.NewReader(payload))
	if err != nil {
		res.Latency = time.Since(start)
		results <- res // Success=false, Correct=false
		return
	}
	ok := resp.StatusCode == http.StatusOK
	drainAndClose(resp) // also fixes the old leak on non-200 responses
	res.Latency = time.Since(start)

	if !ok {
		results <- res
		return
	}
	res.Success = true
	res.Correct = validateCorrectness(targetURL, order)
	results <- res
}

// spawnRate is the open-loop arrival rate (orders/sec) for a step of numBots.
// It is a variable so tests can run fast.
var spawnRate = func(numBots int) int {
	r := numBots / 5
	if r < 1 {
		r = 1
	}
	return r
}

// spawnBots fires numBots one-shot bots at a constant rate. Arrivals are
// open-loop: the ticker keeps firing regardless of how slowly earlier requests
// complete, so a slow engine cannot throttle the offered load.
func spawnBots(targetURL, contestantID string, numBots int, orderType string, waveNum int, instrument string) []Result {
	if numBots <= 0 {
		return nil
	}
	resultsChan := make(chan Result, numBots) // exactly one result per bot
	var wg sync.WaitGroup

	interval := time.Second / time.Duration(spawnRate(numBots))
	if interval < time.Microsecond {
		interval = time.Microsecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for i := 0; i < numBots; i++ {
		<-ticker.C
		wg.Add(1)
		go runBot(i, numBots, targetURL, contestantID, orderType, waveNum, instrument, &wg, resultsChan)
	}

	wg.Wait()
	close(resultsChan)

	results := make([]Result, 0, numBots)
	for r := range resultsChan {
		results = append(results, r)
	}
	return results
}

// ── Statistics ──────────────────────────────────────────────────────────────

// percentile returns the nearest-rank percentile of an ASCENDING-sorted slice.
// Identical to telemetry's implementation (p*n before dividing: the old
// p/100*n form picked the wrong rank for e.g. p99.9 over 1000 samples).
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
	idx := int(math.Ceil(p*float64(n)/100.0)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx > n-1 {
		idx = n - 1
	}
	return sorted[idx]
}

func computeWaveStats(results []Result) (p50, p99, successRate, correctness float64) {
	if len(results) == 0 {
		return
	}
	lat := make([]float64, 0, len(results))
	success, correct := 0, 0
	for _, r := range results {
		lat = append(lat, float64(r.Latency)/float64(time.Millisecond))
		if r.Success {
			success++
		}
		if r.Correct {
			correct++
		}
	}
	sort.Float64s(lat)
	n := float64(len(results))
	return percentile(lat, 50), percentile(lat, 99), float64(success) / n * 100, float64(correct) / n * 100
}

// ── Waves ───────────────────────────────────────────────────────────────────

// stepBotCounts is the ramp: 10% → 50% → 100% of maxBots (zero-sized steps
// dropped). Keep identical to telemetry/scoring.go.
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

func runWave(waveNum int, label string, orderType string, targetURL string, contestantID string, maxBots int, duration time.Duration, instrument string) WaveResult {
	fmt.Printf("\n[Wave %d - %s - %s] duration: %v\n", waveNum, label, instrument, duration)

	steps := stepBotCounts(maxBots)
	var stepDuration time.Duration
	if len(steps) > 0 {
		stepDuration = duration / time.Duration(len(steps))
	}

	var allResults []Result
	for _, bots := range steps {
		fmt.Printf("  %d bots firing...\n", bots)
		results := spawnBots(targetURL, contestantID, bots, orderType, waveNum, instrument)
		allResults = append(allResults, results...)
		p50, p99, sr, cr := computeWaveStats(results)
		fmt.Printf("  → p50=%.1fms p99=%.1fms success=%.1f%% correct=%.1f%%\n", p50, p99, sr, cr)
		time.Sleep(stepDuration)
	}

	p50, p99, sr, cr := computeWaveStats(allResults)
	return WaveResult{WaveNum: waveNum, Label: label, OrderType: orderType, BotCount: maxBots, Results: allResults, P50: p50, P99: p99, SR: sr, CR: cr}
}

func runChaosWave(waveNum int, targetURL string, contestantID string, maxBots int, duration time.Duration) WaveResult {
	fmt.Printf("\n[Wave %d - Chaos Testing] duration: %v\n", waveNum, duration)
	fmt.Println("  Firing edge case orders — zero price, extreme price, zero qty, huge qty...")

	results := spawnBots(targetURL, contestantID, maxBots, "chaos", waveNum, "ETH")
	p50, p99, sr, cr := computeWaveStats(results)

	fmt.Printf("  → p50=%.1fms p99=%.1fms success=%.1f%% correct=%.1f%%\n", p50, p99, sr, cr)
	fmt.Printf("  Engine resilience: if success=100%% engine handled all edge cases gracefully\n")

	return WaveResult{WaveNum: waveNum, Label: "Chaos", OrderType: "chaos", BotCount: maxBots, Results: results, P50: p50, P99: p99, SR: sr, CR: cr}
}

// runAllWaves runs waves 1–5 (plus 6 when multi) in order. onWave is called as
// each wave finishes; last is true for the final wave.
func runAllWaves(targetURL, contestantID string, maxBots int, waveDuration time.Duration, multi bool, onWave func(w WaveResult, last bool)) []WaveResult {
	totalWaves := 5
	if multi {
		totalWaves = 6
	}
	var waves []WaveResult
	emit := func(w WaveResult) {
		waves = append(waves, w)
		if onWave != nil {
			onWave(w, len(waves) == totalWaves)
		}
	}

	emit(runWave(1, "Limit Orders", "limit", targetURL, contestantID, maxBots, waveDuration, "ETH"))
	emit(runWave(2, "Market Orders", "market", targetURL, contestantID, maxBots, waveDuration, "ETH"))
	emit(runWave(3, "Cancel Orders", "cancel", targetURL, contestantID, maxBots, waveDuration, "ETH"))
	emit(runWave(4, "Mixed Sustained", "mixed", targetURL, contestantID, maxBots, waveDuration, "ETH"))
	emit(runChaosWave(5, targetURL, contestantID, maxBots/2, waveDuration))
	if multi {
		emit(runWave(6, "BTC Multi-Instrument", "mixed", targetURL, contestantID, maxBots/2, waveDuration, "BTC"))
	}
	return waves
}

// allResults flattens every wave's results into a fresh slice. (The old nested
// append(w1.Results, append(...)...) could write into a wave's backing array.)
func allResults(waves []WaveResult) []Result {
	n := 0
	for _, w := range waves {
		n += len(w.Results)
	}
	out := make([]Result, 0, n)
	for _, w := range waves {
		out = append(out, w.Results...)
	}
	return out
}

// ── Live progress (provisional score) ───────────────────────────────────────

// WaveProgress is written to Redis after each wave so the leaderboard can show
// live updates without waiting for telemetry.
type WaveProgress struct {
	WaveNum     int     `json:"wave_num"`
	Label       string  `json:"label"`
	P50         float64 `json:"p50_ms"`
	P99         float64 `json:"p99_ms"`
	SuccessRate float64 `json:"success_rate"`
	Correctness float64 `json:"correctness"`
	Score       float64 `json:"score"`
	Done        bool    `json:"done"`
}

type LiveWaveEntry struct {
	WaveNum     int     `json:"wave_num"`
	Label       string  `json:"label"`
	P50         float64 `json:"p50_ms"`
	P99         float64 `json:"p99_ms"`
	SuccessRate float64 `json:"success_rate"`
	Correctness float64 `json:"correctness"`
	Score       float64 `json:"score"`
}

// waveScore is the same formula telemetry uses (computeScore there):
//
//	score = (1000/(p99+1)) * (1000/(p999+1)) * successRate * correctness
//
// The fleet has no p99.9, so callers pass p99 for both until telemetry
// overwrites the provisional score with the exact one.
func waveScore(p99, p999, sr, cr float64) float64 {
	return (1000.0 / (p99 + 1.0)) * (1000.0 / (p999 + 1.0)) * (sr / 100.0) * (cr / 100.0)
}

// appendProgress adds a wave's progress record, REPLACING any existing record
// for the same wave number so re-pushing a wave is idempotent.
func appendProgress(progress []WaveProgress, wave WaveResult, done bool) []WaveProgress {
	rec := WaveProgress{
		WaveNum:     wave.WaveNum,
		Label:       wave.Label,
		P50:         wave.P50,
		P99:         wave.P99,
		SuccessRate: wave.SR,
		Correctness: wave.CR,
		Score:       waveScore(wave.P99, wave.P99, wave.SR, wave.CR),
		Done:        done,
	}
	for i := range progress {
		if progress[i].WaveNum == wave.WaveNum {
			progress[i] = rec
			return progress
		}
	}
	return append(progress, rec)
}

// summarizeProgress builds the provisional leaderboard numbers. The running
// score is the MEAN of completed wave scores — the same aggregation telemetry
// uses for the final score — so the leaderboard number stays on one scale and
// does not collapse when telemetry overwrites it. (The old code SUMMED waves
// live and averaged them in the final score.)
func summarizeProgress(progress []WaveProgress) (runningScore, overallP99, overallSR float64, entries []LiveWaveEntry) {
	if len(progress) == 0 {
		return
	}
	for _, w := range progress {
		runningScore += w.Score
		if w.P99 > overallP99 {
			overallP99 = w.P99 // conservative proxy: worst wave p99
		}
		overallSR += w.SuccessRate
		entries = append(entries, LiveWaveEntry{
			WaveNum: w.WaveNum, Label: w.Label, P50: w.P50, P99: w.P99,
			SuccessRate: w.SuccessRate, Correctness: w.Correctness, Score: w.Score,
		})
	}
	n := float64(len(progress))
	return runningScore / n, overallP99, overallSR / n, entries
}