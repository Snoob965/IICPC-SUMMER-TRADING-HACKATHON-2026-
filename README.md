# Distributed Matching Engine Benchmarking Platform

A platform that evaluates contestant-submitted trading engines by containerizing them, load-testing them with an open-loop bot fleet, and scoring them on tail latency, success rate and correctness, streamed to a live leaderboard.

Built for **IICPC Summer Hackathon 2026**. Today everything runs on a single host; the bot fleet is one process.

---

## What It Does

Contestants submit a Linux binary that implements a matching engine / order book. The platform:

1. Runs it in Docker with CPU, memory and PID limits (`--cpus=1 --memory=256m --pids-limit=128`)
2. Fires a ramped, constant-rate stream of orders at it (limit, market, cancel, mixed, chaos)
3. Records every request's latency and outcome, and publishes the raw results to Redpanda
4. Scores p50/p90/p99/p99.9 latency, success rate and correctness, then writes the result to a live leaderboard

---

## Load Model

- **Open-loop arrivals.** A ticker fires one goroutine per order at `bots / 5` orders per second, regardless of how slowly earlier requests complete, so a slow engine cannot throttle the offered load.
- **Ramp.** Every wave steps through 10% → 50% → 100% of `--bots`. At `--bots 1000` that is 20 → 100 → 200 orders/s.
- **Waves.** Limit, Market, Cancel, Mixed Sustained and Chaos (zero/extreme price, zero/10,000 quantity). `--multi` adds a BTC wave.
- **Order count.** A full run sends `6.9 × bots` orders (690 at 100 bots, 6,900 at 1000 bots).
- **Duration.** Each ramp step takes about 5 s just to spawn, so a run takes roughly 92 s regardless of `--mode`. The mode's nominal duration only adds idle time between steps.
- **Shared HTTP client** with a 10 s timeout and keep-alive reuse; latency covers the full response including the body.

---

## Benchmark Numbers

Measured on 3 Dec 2026: `--bots 1000`, 6,900 orders, one run of `bot-fleet` followed by `telemetry`.

**Setup:** MacBook Air, Docker Desktop, local Redpanda and Redis, target = `dummy-target` (a mutex-and-map mock) running in a container.

**These latencies measure the harness plus Docker port-forwarding plus a trivial mock server. They are not matching-engine latency.**

| Wave | Orders | P50 | P90 | P99 | P99.9 | Success | Avg rate* |
|------|-------:|----:|----:|----:|------:|--------:|----------:|
| Limit Orders | 1,600 | 0.99 ms | 1.49 ms | 2.46 ms | 4.87 ms | 100% | 82 /s |
| Market Orders | 1,600 | 1.02 ms | 1.58 ms | 2.63 ms | 5.94 ms | 100% | 82 /s |
| Cancel Orders | 1,600 | 1.05 ms | 1.52 ms | 1.98 ms | 4.04 ms | 100% | 82 /s |
| Mixed Sustained | 1,600 | 0.99 ms | 1.46 ms | 1.99 ms | 2.54 ms | 100% | 82 /s |
| Chaos | 500 | 1.07 ms | 1.49 ms | 1.99 ms | 4.39 ms | 100% | 100 /s |
| **Overall** | **6,900** | **1.01 ms** | **1.51 ms** | **2.32 ms** | **5.60 ms** | **100%** | |

\* Orders completed divided by the wall-clock span of the wave, including the idle gaps between ramp steps. It is the achieved average rate, not engine capacity. The offered rate at the peak step is 200 orders/s.

- HdrHistogram p99 agrees with the fleet's exact sorted p99 to within 2% (rounding).
- No breaking point was found: at 200 orders/s the mock target is never stressed (about 0.2 requests in flight on average). Finding a breaking point needs a heavier target or a higher offered rate.
- Telemetry re-reads the topic from the start, so a run can be replayed: rescoring the same 6,900 results takes about 0.1 s (median of three runs) and produces identical scores.
- Correctness is deliberately not reported here. `dummy-target` returns a random order book (it can even be crossed), so the correctness probe's result on it is noise.

---

## Architecture

```
Sandbox (Docker)  →  Orchestrator  →  Bot Fleet (open-loop load generator)
                                            │  per-wave provisional scores → Redis
                                            ↓
                                        Redpanda  (one topic per contestant)
                                            ↓
                          Telemetry (HdrHistogram scoring) → Redis ranking + scores
                                            ↓
                                  Leaderboard backend → WebSocket UI
```

`ARCHITECTURE.md` has the longer design write-up; where it disagrees with this README, this README reflects the code.

---

## Project Structure

```
├── bot-fleet/       # fleet.go (load + stats, unit-tested) · main.go (CLI, Redis, Redpanda)
├── telemetry/       # scoring.go (scoring + analysis, unit-tested) · main.go (consume, report, push)
├── orchestrator/    # watches submissions, runs fleet then telemetry
├── sandbox/         # Docker sandboxing engine for contestant submissions
├── leaderboard/     # backend (API + WebSocket) and frontend (static page)
├── dummy-target/    # local mock engine for testing
├── infra/           # docker-compose.yml (Redpanda, Redis, TimescaleDB)
└── ARCHITECTURE.md
```

---

## Running Locally

**Full pipeline (upload a binary, watch it get scored):**

```bash
# 1. Infrastructure
docker compose -f infra/docker-compose.yml up -d

# 2. A Linux binary to submit (the mock engine, built for your CPU)
cd dummy-target && CGO_ENABLED=0 GOOS=linux GOARCH=$(go env GOARCH) go build -o /tmp/dummy-linux main.go && cd ..

# 3. Build the binaries the orchestrator runs
cd bot-fleet  && go build -o ../orchestrator/botfleet_bin . && cd ..
cd telemetry  && go build -o ../orchestrator/telemetry_bin . && cd ..

# 4. Services, each in its own terminal
cd sandbox && go run .                        # :8080
cd orchestrator && go run .                   # must run from this folder
cd leaderboard/backend && go run .            # :8081

# 5. Submit
curl -F "binary=@/tmp/dummy-linux" -F "contestant_id=test_001" http://localhost:8080/upload

# 6. Open the leaderboard (a static page; the backend does not serve it)
open leaderboard/frontend/index.html
```

**Manual benchmark against a running target:**

```bash
docker exec infra-redpanda-1 rpk topic create bench-1000
cd bot-fleet && go run . --bots 1000 --mode blitz --contestant bench_001 --topic bench-1000 --target http://localhost:8158
cd ../telemetry && go run . --contestant bench_001 --maxbots 1000 --topic bench-1000
```

Telemetry derives the expected result count from `--maxbots`; pass `--multi` if the fleet ran with `--multi`.

**Tests:**

```bash
cd bot-fleet  && go test -race ./...
cd telemetry  && go test -race ./...
```

---

## Testing

57 unit tests (29 bot-fleet, 28 telemetry), run with the race detector. The bot-fleet tests run against `httptest` fake engines (well-behaved, slow, hanging, erroring, FIFO and LIFO matching), and cover:

- Open-loop behaviour: arrivals overlap and stay paced even when the engine is slow
- Timeouts, keep-alive connection reuse, and that latency includes the response body
- The price-time-priority probe, including that it fails closed when an engine omits order IDs
- Percentile ranks, scoring, ramp-step attribution, breaking-point classification, and empty-wave handling (no NaN scores)

Each bug fix has a regression test.

---

## Contestant API Contract

What the fleet actually calls:

```
POST /order            place a limit, market or cancel-typed order
GET  /orderbook        {"best_bid": ..., "best_ask": ...}
GET  /orderbook/depth  optional: {"bids": [...], "asks": [...]}
```

For the price-time-priority check, `POST /order` must return `order_id` for resting orders and `filled_order_id` when a market order fills.

**Order payload:**
```json
{ "bot_id": 1, "type": "limit", "side": "buy", "price": 1820.50, "quantity": 3 }
```

---

## Scoring Formula

```
wave_score    = (1000 / (p99_ms + 1)) × (1000 / (p99.9_ms + 1)) × (success_rate / 100) × (correctness / 100)
overall_score = mean of the wave scores
```

For example, p99 = p99.9 = 49 ms with 100% success and 100% correctness scores 400. The live score shown during a run is a provisional estimate (the fleet uses p99 as a stand-in for p99.9); telemetry replaces it with the exact score when the run finishes.

---

## Known Limitations

- **Correctness probe is weak.** For limit orders it only checks that the best bid/ask is within ±10 of the order's price. It cannot detect an engine that accepts and discards orders.
- **Cancel wave sends cancels without order IDs**, so it does not exercise a real cancel path.
- **Price-time probe assumes a clean book.** If earlier orders rest at the same price, a correct engine can fill an older order first and be flagged.
- **Mock-target latency** includes Docker port-forwarding; do not read it as engine speed.
- **The sandbox validator** runs once at startup, before any orders, so it passes vacuously.
- **The load generator is one process on one host.** The rate is fixed at `bots / 5` per second; there is no `--rate` flag yet.

---

## Tech Stack

| Layer | Technology | Why |
|---|---|---|
| Bot Fleet | Go, goroutine per order | Cheap concurrency; open-loop pacing from a single ticker |
| Message Queue | Redpanda | Kafka-compatible, no ZooKeeper; topic replay gives deterministic rescoring |
| Latency Stats | HdrHistogram | Fixed memory, bounded error, tail percentiles |
| Leaderboard Store | Redis (sorted set + hash) | O(log N) ranking, atomic multi-key writes with MULTI/EXEC |
| Sandboxing | Docker | CPU, memory and PID limits, isolation |

---

## Team

| Member | Role |
|---|---|
| Upanshu Smit (stevie-x) | Bot Fleet + Telemetry Ingester |
| Abhisoumya Kapoor (The-Asterix) | Submission & Sandboxing Engine |
| Shubhayu Brahmachari (Snoob965) | Leaderboard Frontend + IaC |