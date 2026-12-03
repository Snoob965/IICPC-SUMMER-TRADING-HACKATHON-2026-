package main

// main.go is the I/O shell: consume from Redpanda, print reports, write to Redis.
// All scoring logic lives in scoring.go (unit-tested, no infra imports).

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

var ctx = context.Background()

// consumeFromRedpanda reads from a per-contestant topic.
// It stops when expectedCount messages arrive OR the deadline passes —
// whichever comes first. This prevents indefinite blocking on crashes or
// short-runs (chaos wave, partial bot fleet, etc.).
func consumeFromRedpanda(topic string, expectedCount int, timeout time.Duration) []Result {
	client, err := kgo.NewClient(
		kgo.SeedBrokers("localhost:19092"),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		fmt.Println("Redpanda connection error:", err)
		return nil
	}
	defer client.Close()

	deadline := time.Now().Add(timeout)
	var results []Result
	badRecords := 0

	for len(results) < expectedCount {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			fmt.Printf("⚠  Telemetry timeout reached — collected %d/%d results, scoring what we have\n",
				len(results), expectedCount)
			break
		}

		pollCtx, cancel := context.WithTimeout(ctx, remaining)
		fetches := client.PollFetches(pollCtx)
		cancel()

		// Surface real fetch errors (broker down, auth, ...). Previously these
		// were ignored, so a dead broker spun a hot loop until the deadline.
		realErr := false
		for _, fe := range fetches.Errors() {
			if errors.Is(fe.Err, context.DeadlineExceeded) || errors.Is(fe.Err, context.Canceled) {
				continue
			}
			realErr = true
			fmt.Printf("⚠  fetch error on %s[%d]: %v\n", fe.Topic, fe.Partition, fe.Err)
		}
		if realErr {
			time.Sleep(250 * time.Millisecond) // back off instead of spinning
		}

		fetches.EachRecord(func(r *kgo.Record) {
			var result Result
			if err := json.Unmarshal(r.Value, &result); err != nil {
				badRecords++
				return
			}
			results = append(results, result)
		})
	}

	if badRecords > 0 {
		fmt.Printf("⚠  Skipped %d undecodable records\n", badRecords)
	}
	fmt.Printf("Consumed %d results from topic %s\n", len(results), topic)
	return results
}

func checkSampleSize(n, waveNum int) {
	if n < minSamplesForP99 {
		fmt.Printf("⚠  Wave %d: only %d samples — p99 may not be statistically reliable (need %d+). Run with --bots 1000 for valid p99.\n", waveNum, n, minSamplesForP99)
	}
}

func printHDRHistogram(results []Result) {
	if len(results) == 0 {
		return
	}
	hist := buildHistogram(results)

	fmt.Printf("\n--- Latency Histogram (HDR) ---\n")
	fmt.Printf("Min: %.3fms  Max: %.3fms  Mean: %.2fms\n",
		float64(hist.Min())/1000, float64(hist.Max())/1000, hist.Mean()/1000)
	fmt.Printf("P50: %.2fms  P90: %.2fms  P99: %.2fms  P99.9: %.2fms\n\n",
		quantileMs(hist, 50), quantileMs(hist, 90), quantileMs(hist, 99), quantileMs(hist, 99.9))

	counts := bucketCounts(results)
	total := float64(len(results))
	for i, b := range latencyBuckets {
		pct := float64(counts[i]) / total * 100
		fmt.Printf("%-12s │%s %d (%.1f%%)\n", b.Label, strings.Repeat("█", int(pct/2)), counts[i], pct)
	}
}

func detectBreakingPoint(waveMap map[int][]Result, maxBots int) {
	fmt.Printf("\n--- Breaking Point Analysis ---\n")
	for _, waveNum := range []int{1, 2, 3, 4, 5, 6} {
		steps := getStepStats(waveMap[waveNum], maxBots, waveNum)
		if len(steps) == 0 {
			continue
		}
		fmt.Printf("Wave %d %-20s %s\n", waveNum, labelFor(waveNum), describeBreakingPoint(analyzeBreakingPoint(steps)))
	}
}

func printFinalScore(final FinalScore) {
	fmt.Printf("\n╔══════════════════════════════════════════════╗\n")
	fmt.Printf("║           TELEMETRY SCORING REPORT          ║\n")
	fmt.Printf("╚══════════════════════════════════════════════╝\n")
	fmt.Printf("Contestant: %s\n", final.ContestantID)

	for _, w := range final.Waves {
		status := "✓"
		if w.SuccessRate < 95 {
			status = "⚠"
		}
		if w.SuccessRate < 80 {
			status = "✗"
		}
		fmt.Printf("\nWave %d %-20s %s\n", w.WaveNum, w.Label, status)
		fmt.Printf("  P50: %.2fms  P90: %.2fms  P99: %.2fms  P99.9: %.2fms\n", w.P50, w.P90, w.P99, w.P999)
		fmt.Printf("  Success: %.1f%%  Correct: %.1f%%  TPS: %.1f\n", w.SuccessRate, w.Correctness, w.TPS)
		fmt.Printf("  Wave Score: %.4f\n", w.Score)
	}

	fmt.Printf("\n──────────────────────────────────────────────\n")
	fmt.Printf("Overall P99:     %.2fms\n", final.OverallP99)
	fmt.Printf("Overall P99.9:   %.2fms\n", final.OverallP999)
	fmt.Printf("Overall Success: %.1f%%\n", final.OverallSR)
	fmt.Printf("FINAL SCORE:     %.4f\n", final.OverallScore)
	fmt.Printf("──────────────────────────────────────────────\n")
}

// pushLeaderboard writes the final score. The score blob and the ranking entry
// are written in ONE MULTI/EXEC transaction so the leaderboard never shows a
// ranking without its blob (or vice versa). Errors are returned, not ignored.
func pushLeaderboard(rdb *redis.Client, final FinalScore) error {
	data, err := json.Marshal(final)
	if err != nil {
		return fmt.Errorf("marshal final score: %w", err)
	}
	histJSON, err := json.Marshal(map[string]interface{}{
		"timestamp":     time.Now().Unix(),
		"overall_score": final.OverallScore,
		"overall_p99":   final.OverallP99,
		"overall_sr":    final.OverallSR,
		"waves":         final.Waves,
	})
	if err != nil {
		return fmt.Errorf("marshal history entry: %w", err)
	}

	pipe := rdb.TxPipeline()
	pipe.HSet(ctx, "leaderboard:scores", final.ContestantID, data)
	pipe.ZAdd(ctx, "leaderboard:ranking", redis.Z{Score: final.OverallScore, Member: final.ContestantID})
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("write score+ranking: %w", err)
	}

	// Replace the placeholder entry pushed at upload time (index 0 = most recent).
	// LSET errors on an empty list, so fall back to LPUSH when there is none.
	histKey := fmt.Sprintf("leaderboard:history:%s", final.ContestantID)
	n, err := rdb.LLen(ctx, histKey).Result()
	if err != nil {
		return fmt.Errorf("read history length: %w", err)
	}
	if n > 0 {
		err = rdb.LSet(ctx, histKey, 0, histJSON).Err()
	} else {
		err = rdb.LPush(ctx, histKey, histJSON).Err()
	}
	if err != nil {
		return fmt.Errorf("write history: %w", err)
	}

	fmt.Printf("\nScore pushed to leaderboard for %s — overall: %.4f\n", final.ContestantID, final.OverallScore)
	return nil
}

func main() {
	expected := flag.Int("expected", 0, "Expected number of results (0 = derive from --maxbots and --multi)")
	contestantID := flag.String("contestant", "contestant_001", "Contestant ID to score")
	maxBots := flag.Int("maxbots", 100, "Max bots used in the stress test")
	multi := flag.Bool("multi", false, "Bot fleet ran with --multi (adds the BTC wave)")
	topic := flag.String("topic", "bot-results", "Redpanda topic to consume from")
	timeoutSecs := flag.Int("timeout", 300, "Max seconds to wait for results before scoring partial data")
	flag.Parse()

	// Derive the expected count from the same ramp the fleet uses, instead of
	// trusting a per-mode constant that never matched the number of bots.
	want := *expected
	if want <= 0 {
		want = expectedResults(*maxBots, *multi)
	}

	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

	allResults := consumeFromRedpanda(*topic, want, time.Duration(*timeoutSecs)*time.Second)

	final, missing, err := buildFinal(*contestantID, allResults)
	if err != nil {
		// Nothing to score: do NOT overwrite the leaderboard with zeros/NaN.
		fmt.Printf("✗ Cannot score %s: %v (consumed %d records)\n", *contestantID, err, len(allResults))
		os.Exit(2)
	}
	for _, w := range missing {
		fmt.Printf("⚠  Wave %d (%s) produced no results — excluded from the average, not scored as zero\n", w, labelFor(w))
	}

	waveMap := groupByWave(allResults)
	for _, ws := range final.Waves {
		checkSampleSize(len(waveMap[ws.WaveNum]), ws.WaveNum)
	}

	printFinalScore(final)
	printHDRHistogram(allResults)
	detectBreakingPoint(waveMap, *maxBots)

	if err := pushLeaderboard(rdb, final); err != nil {
		fmt.Println("✗ Leaderboard push failed:", err)
		os.Exit(1)
	}
}