package main

// main.go is the I/O shell: CLI flags, Redis progress writes, Redpanda produce.
// Load generation and statistics live in fleet.go (unit-tested).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"
	"github.com/twmb/franz-go/pkg/kgo"
)

var ctx = context.Background()

var TestModes = map[string]time.Duration{
	"blitz":    40 * time.Second,
	"standard": 90 * time.Second,
	"marathon": 180 * time.Second,
}

// pushToRedpanda produces every result to the topic in one batch. It returns an
// error (the old version printed and swallowed it, so a failed produce looked
// like success and telemetry then waited out its whole timeout).
func pushToRedpanda(results []Result, topic string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:19092"))
	if err != nil {
		return fmt.Errorf("redpanda connection: %w", err)
	}
	defer client.Close()

	records := make([]*kgo.Record, 0, len(results))
	for _, r := range results {
		data, err := json.Marshal(r)
		if err != nil {
			return fmt.Errorf("marshal result: %w", err)
		}
		records = append(records, &kgo.Record{Topic: topic, Value: data})
	}

	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return fmt.Errorf("redpanda produce: %w", err)
	}
	fmt.Printf("\nPushed %d total results to Redpanda topic: %s\n", len(results), topic)
	return nil
}

func progressKeyFor(contestantID string) string {
	return fmt.Sprintf("leaderboard:progress:%s", contestantID)
}

// pushWaveProgress writes the completed wave's stats + a PROVISIONAL running
// score to Redis so the leaderboard updates wave-by-wave. Telemetry overwrites
// it with the exact final score. The progress blob, score blob and ranking are
// written in one MULTI/EXEC so readers never see them out of sync.
func pushWaveProgress(rdb *redis.Client, contestantID string, wave WaveResult, totalWaves int, done bool) error {
	progressKey := progressKeyFor(contestantID)

	var progress []WaveProgress
	existing, err := rdb.Get(ctx, progressKey).Result()
	switch {
	case err == nil:
		if jerr := json.Unmarshal([]byte(existing), &progress); jerr != nil {
			progress = nil // corrupt blob: start fresh rather than fail the run
		}
	case errors.Is(err, redis.Nil):
		// first wave of this run
	default:
		return fmt.Errorf("read progress: %w", err)
	}

	progress = appendProgress(progress, wave, done)
	runningScore, overallP99, overallSR, entries := summarizeProgress(progress)

	progressJSON, err := json.Marshal(progress)
	if err != nil {
		return fmt.Errorf("marshal progress: %w", err)
	}

	username, _ := rdb.HGet(ctx, "contestant:"+contestantID+":meta", "username").Result()
	liveStatus := "running"
	if done {
		liveStatus = "" // telemetry will overwrite with full data shortly
	}
	blobJSON, err := json.Marshal(map[string]interface{}{
		"contestant_id":        contestantID,
		"username":             username,
		"overall_score":        runningScore,
		"overall_p99":          overallP99,
		"overall_p999":         overallP99, // proxy until telemetry computes the real value
		"overall_success_rate": overallSR,
		"status":               liveStatus,
		"waves":                entries,
	})
	if err != nil {
		return fmt.Errorf("marshal live blob: %w", err)
	}

	pipe := rdb.TxPipeline()
	pipe.Set(ctx, progressKey, progressJSON, 2*time.Hour)
	pipe.HSet(ctx, "leaderboard:scores", contestantID, blobJSON)
	pipe.ZAdd(ctx, "leaderboard:ranking", redis.Z{Score: runningScore, Member: contestantID})
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("write progress: %w", err)
	}

	fmt.Printf("[Progress] Wave %d/%d pushed for %s (running score: %.2f)\n",
		wave.WaveNum, totalWaves, contestantID, runningScore)
	return nil
}

func printFinalReport(waves []WaveResult, totalDuration time.Duration, mode string) {
	fmt.Printf("\n╔══════════════════════════════════════════════╗\n")
	fmt.Printf("║           STRESS TEST FINAL REPORT          ║\n")
	fmt.Printf("║  Mode: %-38s║\n", mode)
	fmt.Printf("╚══════════════════════════════════════════════╝\n")

	for _, w := range waves {
		status := "✓"
		if w.SR < 95 {
			status = "⚠"
		}
		if w.SR < 80 {
			status = "✗"
		}
		fmt.Printf("\nWave %d %-20s %s  p50=%.1fms  p99=%.1fms  success=%.1f%%  correct=%.1f%%\n",
			w.WaveNum, w.Label, status, w.P50, w.P99, w.SR, w.CR)
	}

	fmt.Printf("\n──────────────────────────────────────────────\n")
	fmt.Printf("Total Duration: %v\n", totalDuration)
	fmt.Printf("──────────────────────────────────────────────\n")
}

func getTargetURL(rdb *redis.Client, contestantID string, fallback string) string {
	port, err := rdb.Get(ctx, fmt.Sprintf("sandbox:%s:port", contestantID)).Result()
	if err != nil {
		fmt.Printf("No sandbox port found for %s, using fallback: %s\n", contestantID, fallback)
		return fallback
	}
	url := fmt.Sprintf("http://localhost:%s", port)
	fmt.Printf("Auto-discovered target: %s\n", url)
	return url
}

func main() {
	var numBots int
	var targetURL string
	var contestantID string
	var topic string
	var durationStr string
	var mode string
	var multiInstrument bool

	var rootCmd = &cobra.Command{
		Use:   "bot-fleet",
		Short: "Open-loop load generator for benchmarking matching engines",
		Run: func(cmd *cobra.Command, args []string) {
			if numBots <= 0 {
				fmt.Println("--bots must be > 0")
				os.Exit(1)
			}

			// --duration only applies when given explicitly WITHOUT --mode. Previously
			// --mode defaulted to "standard" and silently overrode --duration.
			useDuration := cmd.Flags().Changed("duration") && !cmd.Flags().Changed("mode")
			var totalDuration time.Duration
			if d, ok := TestModes[mode]; ok && !useDuration {
				totalDuration = d
				fmt.Printf("Mode: %s (%v)\n", mode, totalDuration)
			} else {
				var err error
				totalDuration, err = time.ParseDuration(durationStr)
				if err != nil {
					fmt.Println("Invalid duration. Use format like 60s, 90s, 120s or mode: blitz, standard, marathon")
					os.Exit(1)
				}
				mode = "custom"
			}

			rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
			if err := rdb.Ping(ctx).Err(); err != nil {
				fmt.Println("⚠ Redis unreachable — live progress and target discovery will not work:", err)
			}
			resolvedURL := getTargetURL(rdb, contestantID, targetURL)

			// Start every run from a clean slate. Progress used to accumulate across
			// runs for the same contestant (2h TTL), so a re-run summed old waves
			// into the live score.
			if err := rdb.Del(ctx, progressKeyFor(contestantID)).Err(); err != nil {
				fmt.Println("⚠ could not reset previous progress:", err)
			}

			fmt.Print("\nChecking orderbook depth endpoint... ")
			if validateDepth(resolvedURL) {
				fmt.Println("✓ /orderbook/depth supported")
			} else {
				fmt.Println("⚠ /orderbook/depth not found — depth scoring skipped")
			}

			fmt.Print("\nRunning price-time priority test... ")
			if runPriceTimePriorityTest(resolvedURL) {
				fmt.Println("✓ Price-time priority verified")
			} else {
				fmt.Println("⚠ Price-time priority could not be verified")
			}

			waveDuration := totalDuration / 6
			fmt.Printf("\n=== STRESS TEST: %v | %d bots | %s | mode=%s ===\n", totalDuration, numBots, contestantID, mode)

			totalWaves := 5
			if multiInstrument {
				totalWaves = 6
			}

			start := time.Now()
			waves := runAllWaves(resolvedURL, contestantID, numBots, waveDuration, multiInstrument,
				func(w WaveResult, last bool) {
					if err := pushWaveProgress(rdb, contestantID, w, totalWaves, last); err != nil {
						fmt.Printf("⚠ progress push failed for wave %d: %v\n", w.WaveNum, err)
					}
				})
			printFinalReport(waves, time.Since(start), mode)

			if err := pushToRedpanda(allResults(waves), topic); err != nil {
				fmt.Println("✗", err)
				os.Exit(1)
			}
		},
	}

	rootCmd.Flags().IntVarP(&numBots, "bots", "b", 1000, "Peak step size in bots; orders are paced open-loop at bots/5 per second")
	rootCmd.Flags().StringVarP(&targetURL, "target", "t", "http://localhost:8080", "Target URL fallback")
	rootCmd.Flags().StringVarP(&contestantID, "contestant", "c", "contestant_001", "Contestant ID")
	rootCmd.Flags().StringVarP(&topic, "topic", "p", "bot-results", "Redpanda topic")
	rootCmd.Flags().StringVarP(&durationStr, "duration", "d", "60s", "Total test duration")
	rootCmd.Flags().StringVarP(&mode, "mode", "m", "standard", "Test mode: blitz, standard, marathon")
	rootCmd.Flags().BoolVarP(&multiInstrument, "multi", "i", false, "Enable multi-instrument BTC+ETH testing")

	if err := rootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}