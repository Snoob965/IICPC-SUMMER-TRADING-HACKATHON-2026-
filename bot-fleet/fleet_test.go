package main

import (
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ── helpers ─────────────────────────────────────────────────────────────────

func approx(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Fatalf("%s = %v, want %v (±%v)", name, got, want, tol)
	}
}

// fastRate makes spawnBots fire (almost) instantly for the duration of a test.
func fastRate(t *testing.T) {
	t.Helper()
	old := spawnRate
	spawnRate = func(int) int { return 5000 }
	t.Cleanup(func() { spawnRate = old })
}

func setClientTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	old := httpClient.Timeout
	httpClient.Timeout = d
	t.Cleanup(func() { httpClient.Timeout = old })
}

type engineStats struct {
	orders      int64
	books       int64
	inflight    int64
	maxInflight int64
	mu          sync.Mutex
	arrivals    []time.Time
}

// newEngine is a well-behaved fake matching engine. orderDelay simulates a slow
// engine. Its order book always has best_bid=1815 / best_ask=1825.
func newEngine(t *testing.T, orderDelay time.Duration) (*httptest.Server, *engineStats) {
	t.Helper()
	st := &engineStats{}
	mux := http.NewServeMux()
	mux.HandleFunc("/order", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&st.orders, 1)
		st.mu.Lock()
		st.arrivals = append(st.arrivals, time.Now())
		st.mu.Unlock()
		cur := atomic.AddInt64(&st.inflight, 1)
		for {
			m := atomic.LoadInt64(&st.maxInflight)
			if cur <= m || atomic.CompareAndSwapInt64(&st.maxInflight, m, cur) {
				break
			}
		}
		time.Sleep(orderDelay)
		atomic.AddInt64(&st.inflight, -1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"order_id":"x","status":"accepted"}`))
	})
	mux.HandleFunc("/orderbook", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&st.books, 1)
		_, _ = w.Write([]byte(`{"best_bid":1815,"best_ask":1825}`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, st
}

func fireOne(url, orderType string) Result {
	var wg sync.WaitGroup
	ch := make(chan Result, 1)
	wg.Add(1)
	runBot(7, 42, url, "c1", orderType, 3, "ETH", &wg, ch)
	return <-ch
}

// ── percentile & stats ──────────────────────────────────────────────────────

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
		{"p99 of 10 samples is the 10th", seq(10), 99, 10}, // old fleet code returned the 9th
		{"p99.9 of 1..1000 is 999", seq(1000), 99.9, 999},
		{"p0", seq(10), 0, 1},
		{"p>100 clamps", seq(10), 500, 10},
	}
	for _, c := range cases {
		if got := percentile(c.in, c.p); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestComputeWaveStats(t *testing.T) {
	p50, p99, sr, cr := computeWaveStats(nil)
	if p50 != 0 || p99 != 0 || sr != 0 || cr != 0 {
		t.Fatalf("empty must be all zero, got %v %v %v %v", p50, p99, sr, cr)
	}

	var rs []Result
	for i := 1; i <= 100; i++ {
		rs = append(rs, Result{Latency: time.Duration(i) * time.Millisecond, Success: i <= 90, Correct: i <= 75})
	}
	p50, p99, sr, cr = computeWaveStats(rs)
	approx(t, "p50", p50, 50, 1e-9)
	approx(t, "p99", p99, 99, 1e-9)
	approx(t, "success", sr, 90, 1e-9)
	approx(t, "correct", cr, 75, 1e-9)
}

func TestStepBotCounts(t *testing.T) {
	cases := map[int][]int{100: {10, 50, 100}, 1000: {100, 500, 1000}, 5: {1, 2, 5}, 3: {1, 3}, 1: {1}, 0: nil, -4: nil}
	for in, want := range cases {
		got := stepBotCounts(in)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("stepBotCounts(%d) = %v, want %v", in, got, want)
		}
	}
}

// ── order generation ────────────────────────────────────────────────────────

func TestMakeOrderShapes(t *testing.T) {
	for i := 0; i < 1000; i++ {
		o := makeOrder(1, "limit", "ETH")
		if o.Type != "limit" || o.Price < 1810 || o.Price > 1830 || o.Quantity < 1 || o.Quantity > 5 {
			t.Fatalf("bad ETH limit order: %+v", o)
		}
		b := makeOrder(1, "limit", "BTC")
		if b.Price < 94990 || b.Price > 95010 {
			t.Fatalf("BTC price not near 95000: %+v", b)
		}
		m := makeOrder(1, "market", "ETH")
		if m.Type != "market" || m.Price != 0 || m.Quantity < 1 || m.Quantity > 5 {
			t.Fatalf("bad market order: %+v", m)
		}
		c := makeOrder(1, "cancel", "ETH")
		if c.Type != "cancel" || c.Quantity != 1 {
			t.Fatalf("bad cancel order: %+v", c)
		}
	}
}

func TestMakeOrderChaosCoversAllEdgeCases(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 3000; i++ {
		o := makeOrder(1, "chaos", "ETH")
		switch {
		case o.Type == "limit" && o.Price == 0:
			seen["zero price"] = true
		case o.Type == "limit" && o.Price == 999999999:
			seen["extreme price"] = true
		case o.Type == "limit" && o.Quantity == 0:
			seen["zero qty"] = true
		case o.Type == "cancel":
			seen["cancel"] = true
		case o.Type == "market" && o.Quantity == 10000:
			seen["huge qty"] = true
		default:
			t.Fatalf("unexpected chaos order: %+v", o)
		}
	}
	for _, k := range []string{"zero price", "extreme price", "zero qty", "cancel", "huge qty"} {
		if !seen[k] {
			t.Errorf("chaos wave never produced: %s", k)
		}
	}
}

func TestMakeOrderMixedRatio(t *testing.T) {
	counts := map[string]int{}
	const n = 20000
	for i := 0; i < n; i++ {
		counts[makeOrder(1, "mixed", "ETH").Type]++
	}
	// Documented mix: 60% limit, 30% market, 10% cancel.
	approx(t, "limit share", float64(counts["limit"])/n, 0.60, 0.03)
	approx(t, "market share", float64(counts["market"])/n, 0.30, 0.03)
	approx(t, "cancel share", float64(counts["cancel"])/n, 0.10, 0.03)
}

// ── runBot ──────────────────────────────────────────────────────────────────

func TestRunBotSuccess(t *testing.T) {
	srv, st := newEngine(t, 0)
	r := fireOne(srv.URL, "limit")
	if !r.Success || !r.Correct {
		t.Fatalf("want success+correct, got %+v", r)
	}
	if r.BotID != 7 || r.StepBots != 42 || r.Wave != 3 || r.ContestantID != "c1" || r.Instrument != "ETH" || r.OrderType != "limit" {
		t.Fatalf("metadata not propagated: %+v", r)
	}
	if r.StartedAt <= 0 || r.Latency <= 0 {
		t.Fatalf("timing missing: %+v", r)
	}
	if atomic.LoadInt64(&st.books) != 1 {
		t.Errorf("limit order should trigger exactly one correctness GET, got %d", st.books)
	}
}

func TestRunBotNonLimitSkipsCorrectnessGET(t *testing.T) {
	srv, st := newEngine(t, 0)
	r := fireOne(srv.URL, "market")
	if !r.Success || !r.Correct {
		t.Fatalf("got %+v", r)
	}
	if atomic.LoadInt64(&st.books) != 0 {
		t.Errorf("market order must not call /orderbook")
	}
}

func TestRunBotServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()
	r := fireOne(srv.URL, "limit")
	if r.Success || r.Correct {
		t.Fatalf("500 must be Success=false, Correct=false: %+v", r)
	}
	if r.Latency <= 0 || r.StepBots != 42 {
		t.Fatalf("failed result must still carry latency and metadata: %+v", r)
	}
}

func TestRunBotConnectionRefused(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	r := fireOne(url, "limit")
	if r.Success || r.Correct {
		t.Fatalf("unreachable engine must fail: %+v", r)
	}
}

func TestRunBotTimesOutInsteadOfHanging(t *testing.T) {
	// Old code used http.DefaultClient (no timeout): a hung engine hung the fleet.
	setClientTimeout(t, 100*time.Millisecond)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(400 * time.Millisecond)
	}))
	defer srv.Close()

	begin := time.Now()
	r := fireOne(srv.URL, "market")
	elapsed := time.Since(begin)

	if r.Success {
		t.Fatal("timed-out request must not be a success")
	}
	if elapsed > 300*time.Millisecond {
		t.Fatalf("bot waited %v; the client timeout should have fired at ~100ms", elapsed)
	}
	if r.Latency < 90*time.Millisecond {
		t.Errorf("timeout latency should be recorded (~100ms), got %v", r.Latency)
	}
}

func TestRunBotLatencyIncludesBodyRead(t *testing.T) {
	// Headers arrive immediately, the body 80ms later. Latency must cover the
	// full response, not just time-to-first-byte.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		time.Sleep(80 * time.Millisecond)
		_, _ = w.Write([]byte(`{"order_id":"x"}`))
	}))
	defer srv.Close()
	r := fireOne(srv.URL, "market")
	if !r.Success {
		t.Fatalf("got %+v", r)
	}
	if r.Latency < 75*time.Millisecond {
		t.Fatalf("latency = %v; must include the 80ms body delay", r.Latency)
	}
}

func TestConnectionsAreReused(t *testing.T) {
	// Old code never drained response bodies, so keep-alive connections were
	// discarded and every order paid a fresh TCP handshake. (It also never
	// closed the body at all on non-200 responses.)
	for _, tc := range []struct {
		name   string
		status int
	}{{"200 path", 200}, {"500 path", 500}} {
		t.Run(tc.name, func(t *testing.T) {
			httpClient.CloseIdleConnections()
			var mu sync.Mutex
			newConns := 0

			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/orderbook" {
					_, _ = w.Write([]byte(`{"best_bid":1815,"best_ask":1825}`))
					return
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"order_id":"x"}`))
			}))
			srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
				if s == http.StateNew {
					mu.Lock()
					newConns++
					mu.Unlock()
				}
			}
			srv.Start()
			defer srv.Close()

			for i := 0; i < 20; i++ {
				fireOne(srv.URL, "limit")
			}
			mu.Lock()
			defer mu.Unlock()
			if newConns > 3 {
				t.Fatalf("20 sequential orders opened %d connections; keep-alive reuse is broken", newConns)
			}
		})
	}
}

// ── validateCorrectness / validateDepth ─────────────────────────────────────

func staticServer(status int, body string, hits *int64) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			atomic.AddInt64(hits, 1)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
}

func TestValidateCorrectness(t *testing.T) {
	limitBuy := Order{Type: "limit", Side: "buy", Price: 1820}
	limitSell := Order{Type: "limit", Side: "sell", Price: 1820}

	cases := []struct {
		name   string
		order  Order
		status int
		body   string
		want   bool
	}{
		{"buy, best bid within tolerance", limitBuy, 200, `{"best_bid":1825}`, true},
		{"buy, best bid exactly price+10", limitBuy, 200, `{"best_bid":1830}`, true},
		{"buy, best bid absurdly high", limitBuy, 200, `{"best_bid":1831}`, false},
		{"sell, best ask within tolerance", limitSell, 200, `{"best_ask":1815}`, true},
		{"sell, best ask absurdly low", limitSell, 200, `{"best_ask":1809}`, false},
		{"no best_bid field → nothing to contradict", limitBuy, 200, `{}`, true},
		{"server error", limitBuy, 500, `{"best_bid":1820}`, false},
		{"invalid JSON (old code passed this)", limitBuy, 200, `not json`, false},
	}
	for _, c := range cases {
		srv := staticServer(c.status, c.body, nil)
		if got := validateCorrectness(srv.URL, c.order); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
		srv.Close()
	}

	// Market and cancel orders are never checked and never hit the network.
	var hits int64
	srv := staticServer(200, `{}`, &hits)
	defer srv.Close()
	for _, ty := range []string{"market", "cancel"} {
		if !validateCorrectness(srv.URL, Order{Type: ty}) {
			t.Errorf("%s order must always be correct", ty)
		}
	}
	if hits != 0 {
		t.Errorf("non-limit orders made %d requests, want 0", hits)
	}
}

func TestValidateDepth(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"both sides populated", 200, `{"bids":[[1,1]],"asks":[[2,1]]}`, true},
		{"empty bids", 200, `{"bids":[],"asks":[[2,1]]}`, false},
		{"empty asks", 200, `{"bids":[[1,1]],"asks":[]}`, false},
		{"missing keys", 200, `{}`, false},
		{"404", 404, `{"bids":[[1,1]],"asks":[[2,1]]}`, false},
		{"invalid JSON", 200, `<html>`, false},
	}
	for _, c := range cases {
		srv := staticServer(c.status, c.body, nil)
		if got := validateDepth(srv.URL); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
		srv.Close()
	}
}

// ── price-time priority probe ───────────────────────────────────────────────

type ptpEngine struct {
	mu          sync.Mutex
	n           int
	resting     []string
	lifo        bool
	omitOrderID bool
	omitFill    bool
	emptyFill   bool
	fail        bool
}

func (e *ptpEngine) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if e.fail {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		var o Order
		_ = json.NewDecoder(r.Body).Decode(&o)
		e.mu.Lock()
		defer e.mu.Unlock()
		resp := map[string]interface{}{}
		switch o.Type {
		case "limit":
			e.n++
			id := fmt.Sprintf("ord-%d", e.n)
			e.resting = append(e.resting, id)
			if e.omitOrderID {
				resp["status"] = "ok"
			} else {
				resp["order_id"] = id
			}
		case "market":
			if len(e.resting) > 0 && !e.omitFill {
				pick := e.resting[0]
				if e.lifo {
					pick = e.resting[len(e.resting)-1]
				}
				if e.emptyFill {
					pick = ""
				}
				resp["filled_order_id"] = pick
			}
		}
		_ = json.NewEncoder(w).Encode(resp)
	})
}

func TestPriceTimePriorityProbe(t *testing.T) {
	old := ptpPause
	ptpPause = 0
	t.Cleanup(func() { ptpPause = old })

	cases := []struct {
		name string
		eng  *ptpEngine
		want bool
	}{
		{"FIFO engine passes", &ptpEngine{}, true},
		{"LIFO engine is caught", &ptpEngine{lifo: true}, false},
		{"engine without filled_order_id cannot be verified", &ptpEngine{omitFill: true}, false},
		// Old code: orderIDA == "" and filledID == "" compared equal → reported CORRECT.
		{"no order_id + empty filled_order_id must fail closed", &ptpEngine{omitOrderID: true, emptyFill: true}, false},
		{"engine returning 500", &ptpEngine{fail: true}, false},
	}
	for _, c := range cases {
		srv := httptest.NewServer(c.eng.handler())
		if got := runPriceTimePriorityTest(srv.URL); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
		srv.Close()
	}
}

// ── spawnBots: concurrency model ────────────────────────────────────────────

func TestSpawnBotsReturnsOneResultPerBot(t *testing.T) {
	fastRate(t)
	srv, st := newEngine(t, 0)
	rs := spawnBots(srv.URL, "c1", 50, "market", 2, "ETH")
	if len(rs) != 50 || atomic.LoadInt64(&st.orders) != 50 {
		t.Fatalf("results=%d orders=%d, want 50/50", len(rs), st.orders)
	}
	ids := make([]int, 0, 50)
	for _, r := range rs {
		if !r.Success || r.StepBots != 50 || r.Wave != 2 {
			t.Fatalf("bad result: %+v", r)
		}
		ids = append(ids, r.BotID)
	}
	sort.Ints(ids)
	for i, id := range ids {
		if id != i {
			t.Fatalf("bot IDs must be unique 0..49, got %v", ids)
		}
	}
}

func TestSpawnBotsZero(t *testing.T) {
	if got := spawnBots("http://127.0.0.1:1", "c", 0, "limit", 1, "ETH"); got != nil {
		t.Errorf("0 bots → nil, got %v", got)
	}
	if got := spawnBots("http://127.0.0.1:1", "c", -3, "limit", 1, "ETH"); got != nil {
		t.Errorf("negative bots → nil, got %v", got)
	}
}

func TestSpawnBotsIsOpenLoop(t *testing.T) {
	// Engine takes 200ms per order. A closed-loop generator would need
	// 20 × 200ms = 4s and keep ~1 request in flight. Open-loop arrivals finish
	// in ~0.2s with ~all 20 in flight at once: a slow engine cannot throttle
	// the offered load.
	fastRate(t)
	srv, st := newEngine(t, 200*time.Millisecond)

	begin := time.Now()
	rs := spawnBots(srv.URL, "c1", 20, "market", 1, "ETH")
	elapsed := time.Since(begin)

	if len(rs) != 20 {
		t.Fatalf("got %d results", len(rs))
	}
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("took %v: arrivals are waiting for responses (closed-loop)", elapsed)
	}
	if m := atomic.LoadInt64(&st.maxInflight); m < 10 {
		t.Fatalf("max in-flight = %d; open-loop arrivals should overlap heavily", m)
	}
}

func TestSpawnBotsPacesArrivals(t *testing.T) {
	old := spawnRate
	spawnRate = func(int) int { return 100 } // one order every 10ms
	t.Cleanup(func() { spawnRate = old })
	srv, st := newEngine(t, 0)

	spawnBots(srv.URL, "c1", 30, "market", 1, "ETH")

	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.arrivals) != 30 {
		t.Fatalf("arrivals = %d", len(st.arrivals))
	}
	spread := st.arrivals[len(st.arrivals)-1].Sub(st.arrivals[0])
	if spread < 200*time.Millisecond || spread > 700*time.Millisecond {
		t.Fatalf("30 orders at 100/s should span ~290ms, spanned %v", spread)
	}
}

func TestSpawnRateDefault(t *testing.T) {
	// The default is bots/5 per second, minimum 1 (so --bots 1000 peaks at 200/s
	// and the orchestrator's --bots 100 at 20/s).
	cases := map[int]int{1000: 200, 100: 20, 500: 100, 3: 1, 1: 1}
	for bots, want := range cases {
		if got := spawnRate(bots); got != want {
			t.Errorf("spawnRate(%d) = %d, want %d", bots, got, want)
		}
	}
}

// ── waves ───────────────────────────────────────────────────────────────────

func TestRunWaveTagsRampSteps(t *testing.T) {
	fastRate(t)
	srv, _ := newEngine(t, 0)
	w := runWave(1, "Limit Orders", "limit", srv.URL, "c1", 20, 0, "ETH")

	if len(w.Results) != 32 { // 2 + 10 + 20
		t.Fatalf("results = %d, want 32", len(w.Results))
	}
	byStep := map[int]int{}
	for _, r := range w.Results {
		byStep[r.StepBots]++
		if r.Wave != 1 {
			t.Fatalf("wave tag = %d", r.Wave)
		}
	}
	if byStep[2] != 2 || byStep[10] != 10 || byStep[20] != 20 {
		t.Fatalf("step tags = %v, want {2:2 10:10 20:20}", byStep)
	}
	if w.WaveNum != 1 || w.Label != "Limit Orders" || w.BotCount != 20 || w.SR != 100 || w.CR != 100 {
		t.Fatalf("wave summary wrong: %+v", w)
	}
}

func TestRunAllWavesResultCounts(t *testing.T) {
	fastRate(t)
	srv, _ := newEngine(t, 0)

	// 100 bots is what the orchestrator uses. Waves 1–4 each ramp 10+50+100 = 160;
	// chaos is one step of 50 → 690 total. Telemetry's TestExpectedResults pins
	// the same 690, so the two modules cannot silently drift apart.
	var calls, lasts int
	var order []int
	waves := runAllWaves(srv.URL, "c1", 100, 0, false, func(w WaveResult, last bool) {
		calls++
		order = append(order, w.WaveNum)
		if last {
			lasts++
		}
	})
	if len(waves) != 5 || calls != 5 || lasts != 1 {
		t.Fatalf("waves=%d callbacks=%d last-flags=%d, want 5/5/1", len(waves), calls, lasts)
	}
	if fmt.Sprint(order) != "[1 2 3 4 5]" {
		t.Fatalf("wave order = %v", order)
	}
	for i, want := range []int{160, 160, 160, 160, 50} {
		if got := len(waves[i].Results); got != want {
			t.Errorf("wave %d produced %d results, want %d", i+1, got, want)
		}
	}
	if total := len(allResults(waves)); total != 690 {
		t.Fatalf("total = %d, want 690", total)
	}
}

func TestRunAllWavesMultiAddsBTC(t *testing.T) {
	fastRate(t)
	srv, _ := newEngine(t, 0)
	var lastWave int
	waves := runAllWaves(srv.URL, "c1", 100, 0, true, func(w WaveResult, last bool) {
		if last {
			lastWave = w.WaveNum
		}
	})
	if len(waves) != 6 || lastWave != 6 {
		t.Fatalf("waves=%d last=%d, want 6/6", len(waves), lastWave)
	}
	btc := waves[5]
	if btc.Label != "BTC Multi-Instrument" || len(btc.Results) != 80 { // 5+25+50
		t.Fatalf("BTC wave: label=%q results=%d", btc.Label, len(btc.Results))
	}
	for _, r := range btc.Results {
		if r.Instrument != "BTC" {
			t.Fatalf("BTC wave contains %q order", r.Instrument)
		}
	}
	if total := len(allResults(waves)); total != 770 {
		t.Fatalf("total = %d, want 770", total)
	}
}

func TestAllResultsDoesNotAliasInputs(t *testing.T) {
	a := make([]Result, 2, 10) // spare capacity: the old nested append would write into it
	b := []Result{{BotID: 100}}
	waves := []WaveResult{{Results: a}, {Results: b}}
	out := allResults(waves)
	if len(out) != 3 || out[2].BotID != 100 {
		t.Fatalf("out = %+v", out)
	}
	if a[:3][2].BotID != 0 {
		t.Fatal("allResults wrote into the first wave's backing array")
	}
}

// ── live progress ───────────────────────────────────────────────────────────

func TestWaveScoreMatchesTelemetryFormula(t *testing.T) {
	// Same expected values as telemetry's TestComputeScore.
	approx(t, "49/49/100/100", waveScore(49, 49, 100, 100), 400, 1e-9)
	approx(t, "half success", waveScore(49, 49, 50, 100), 200, 1e-9)
	approx(t, "half correct", waveScore(49, 49, 100, 50), 200, 1e-9)
	approx(t, "worse tail", waveScore(9, 99, 100, 100), 1000, 1e-9)
	if waveScore(10, 10, 0, 100) != 0 {
		t.Error("0% success must score 0")
	}
}

func TestAppendProgressReplacesSameWave(t *testing.T) {
	w1 := WaveResult{WaveNum: 1, Label: "Limit Orders", P99: 49, SR: 100, CR: 100}
	w2 := WaveResult{WaveNum: 2, Label: "Market Orders", P99: 49, SR: 50, CR: 100}

	var p []WaveProgress
	p = appendProgress(p, w1, false)
	p = appendProgress(p, w2, false)
	if len(p) != 2 {
		t.Fatalf("len = %d", len(p))
	}
	// Re-pushing wave 1 must not duplicate it.
	w1.SR = 80
	p = appendProgress(p, w1, true)
	if len(p) != 2 {
		t.Fatalf("re-push duplicated the wave: len = %d", len(p))
	}
	approx(t, "replaced SR", p[0].SuccessRate, 80, 1e-9)
	if !p[0].Done {
		t.Error("Done flag not updated")
	}
	approx(t, "wave 2 score kept", p[1].Score, 200, 1e-9)
}

func TestSummarizeProgressIsMeanNotSum(t *testing.T) {
	// The old live score SUMMED wave scores while telemetry's final score AVERAGED
	// them, so a contestant's score collapsed ~5x when telemetry overwrote it.
	p := []WaveProgress{
		{WaveNum: 1, Score: 400, P99: 49, SuccessRate: 100},
		{WaveNum: 2, Score: 200, P99: 80, SuccessRate: 90},
	}
	running, p99, sr, entries := summarizeProgress(p)
	approx(t, "running", running, 300, 1e-9)
	approx(t, "overall p99 (worst wave)", p99, 80, 1e-9)
	approx(t, "overall SR (mean)", sr, 95, 1e-9)
	if len(entries) != 2 || entries[1].WaveNum != 2 || entries[1].Score != 200 {
		t.Fatalf("entries = %+v", entries)
	}

	running, _, _, _ = summarizeProgress(p[:1])
	approx(t, "single wave = its own score", running, 400, 1e-9)

	running, p99, sr, entries = summarizeProgress(nil)
	if running != 0 || p99 != 0 || sr != 0 || entries != nil {
		t.Fatal("empty progress must give zeros")
	}
}

func TestHTTPClientDefaults(t *testing.T) {
	// http.DefaultClient has no timeout and keeps only 2 idle connections per host.
	if httpClient.Timeout <= 0 {
		t.Fatal("httpClient must have a timeout so a hung engine cannot hang the fleet")
	}
	tr, ok := httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatal("httpClient must use a tuned *http.Transport")
	}
	if tr.MaxIdleConnsPerHost < 100 {
		t.Fatalf("MaxIdleConnsPerHost = %d; with hundreds of concurrent bots the default of 2 forces connection churn", tr.MaxIdleConnsPerHost)
	}
}