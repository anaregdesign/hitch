package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

const (
	baselineKeyCount = 256
	baselineDuration = 4 * time.Second
	baselineRepeats  = 3
)

type baselineScenario struct {
	name                    string
	readPercent, onePercent int
	workers, payload        int
	skewed                  bool
}

type baselineSample struct {
	category int
	latency  time.Duration
	outcome  string
}

func TestComposeBaseline(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_BENCH_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_BENCH_ENV to a running three-Store and two-Gateway fixture")
	}
	dir := filepath.Dir(env)
	roots := loadRoots(t, dir)
	client := newGatewayClient(t, roots, loadCertificate(t, filepath.Join(dir, "client")), "https://localhost:18451", "https://localhost:18452")
	space := keyspace(t, client, "default")
	ctx := t.Context()
	ready, cancel := context.WithTimeout(ctx, 20*time.Second)
	waitGet(t, ready, space, baselineKey(0, 0))
	cancel()
	for category := range 2 {
		for start := 0; start < baselineKeyCount; start += 64 {
			request := new(kv.ApplyRequest)
			for idx := start; idx < start+64; idx++ {
				request.Mutations = append(request.Mutations, baselinePut(baselineKey(category, idx), bytes.Repeat([]byte{'i'}, 256)))
			}
			response, err := space.Apply(ctx, request)
			if err != nil || response.GetApplied() == nil {
				t.Fatalf("populate baseline: %v, %v", response, err)
			}
		}
	}
	operator := loadCertificate(t, filepath.Join(dir, "operator"))
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{operator}}
	t.Cleanup(transport.CloseIdleConnections)
	scraper := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	scenarios := []baselineScenario{
		{"read-heavy-uniform", 85, 10, 8, 256, false}, {"write-heavy-uniform", 10, 60, 8, 256, false}, {"mixed-uniform", 55, 30, 8, 256, false},
		{"read-heavy-skew", 85, 10, 8, 256, true}, {"write-heavy-skew", 10, 60, 8, 256, true}, {"mixed-skew", 55, 30, 8, 256, true},
		{"held-out-write-mix", 30, 25, 16, 1024, false}, {"held-out-read-mix", 70, 15, 4, 1024, true},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			for repetition := range baselineRepeats {
				before := scrapeBaseline(t, scraper)
				samples, elapsed := runBaseline(ctx, space, scenario, repetition)
				after := scrapeBaseline(t, scraper)
				reportBaseline(t, repetition, samples, elapsed, before, after)
			}
		})
	}
}

func runBaseline(ctx context.Context, space kvKeyspace, scenario baselineScenario, repeat int) ([]baselineSample, time.Duration) {
	value := bytes.Repeat([]byte{'w'}, scenario.payload)
	results := make(chan []baselineSample, scenario.workers)
	start := time.Now()
	deadline := start.Add(baselineDuration)
	for id := range scenario.workers {
		go func() {
			rng := rand.New(rand.NewPCG(uint64(repeat+1), uint64(id+1)))
			var observed []baselineSample
			for time.Now().Before(deadline) && ctx.Err() == nil {
				selected := rng.IntN(100)
				keyNumber := rng.IntN(baselineKeyCount)
				if scenario.skewed && rng.IntN(10) < 9 {
					keyNumber = rng.IntN(16)
				}
				key := baselineKey(rng.IntN(2), keyNumber)
				sample := baselineSample{outcome: "ok"}
				point := time.Now()
				if selected < scenario.readPercent {
					response, err := space.Get(ctx, &kv.GetRequest{Key: key})
					sample.outcome = baselineOutcome(err)
					if err == nil && response.GetRecord() == nil {
						sample.outcome = "missing_initialized_key"
					}
				} else {
					sample.category = 1
					request := &kv.ApplyRequest{Mutations: []*kv.Mutation{baselinePut(key, value)}}
					if selected >= scenario.readPercent+scenario.onePercent {
						sample.category = 2
						request.Mutations = []*kv.Mutation{baselinePut(baselineKey(0, keyNumber), value), baselinePut(baselineKey(1, keyNumber), value)}
					}
					response, err := space.Apply(ctx, request)
					sample.outcome = baselineOutcome(err)
					if err == nil && response.GetConditionFailed() != nil {
						sample.outcome = "condition_failed"
					}
				}
				sample.latency = time.Since(point)
				observed = append(observed, sample)
			}
			results <- observed
		}()
	}
	var samples []baselineSample
	for range scenario.workers {
		samples = append(samples, (<-results)...)
	}
	return samples, time.Since(start)
}

func baselineKey(shard, index int) []byte {
	prefix := byte(0x28)
	if shard == 1 {
		prefix = 0xa8
	}
	return binary.BigEndian.AppendUint32([]byte{prefix, 'b', 'e', 'n', 'c', 'h'}, uint32(index))
}

func baselinePut(key, value []byte) *kv.Mutation {
	return &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}
}

func baselineOutcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, sdk.ErrUnknownCommit):
		return "unknown_commit"
	case errors.Is(err, sdk.ErrTransactionConflict):
		return "transaction_conflict"
	default:
		return connect.CodeOf(err).String()
	}
}

type baselineSignals struct {
	allocateCount, allocateSeconds, maintenanceCount, maintenanceBytes, maxApplyLag float64
	localCount, localSeconds                                                        float64
}

func scrapeBaseline(t *testing.T, client *http.Client) baselineSignals {
	t.Helper()
	var signals baselineSignals
	for id := 1; id <= 3; id++ {
		response, err := client.Get(fmt.Sprintf("https://localhost:%d/metrics", 18440+id))
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != http.StatusOK || err != nil {
			t.Fatalf("scrape Store %d: %s %v", id, response.Status, err)
		}
		for line := range strings.SplitSeq(string(data), "\n") {
			name, raw, found := strings.Cut(line, " ")
			if !found {
				continue
			}
			value, _ := strconv.ParseFloat(raw, 64)
			switch {
			case strings.HasPrefix(name, `hitch_store_rpc_duration_seconds_count{operation="allocate_timestamp",outcome="ok"`):
				signals.allocateCount += value
			case strings.HasPrefix(name, `hitch_store_rpc_duration_seconds_sum{operation="allocate_timestamp",outcome="ok"`):
				signals.allocateSeconds += value
			case name == `hitch_store_timestamp_duration_seconds_count{path="local",outcome="ok"}`:
				signals.localCount += value
			case name == `hitch_store_timestamp_duration_seconds_sum{path="local",outcome="ok"}`:
				signals.localSeconds += value
			case strings.HasPrefix(name, "hitch_store_maintenance_duration_seconds_count{"):
				signals.maintenanceCount += value
			case name == "hitch_store_maintenance_unlinked_bytes_total":
				signals.maintenanceBytes += value
			case name == "hitch_store_raft_max_apply_lag_entries":
				signals.maxApplyLag = max(signals.maxApplyLag, value)
			}
		}
	}
	return signals
}

func reportBaseline(t *testing.T, run int, samples []baselineSample, elapsed time.Duration, before, after baselineSignals) {
	t.Helper()
	count := after.allocateCount - before.allocateCount
	if count <= 0 {
		t.Fatal("baseline did not observe timestamp allocation metrics")
	}
	allocateMean := (after.allocateSeconds - before.allocateSeconds) / count
	t.Logf("run=%d elapsed=%s requests=%d attempted_ops_s=%.1f tso_ops_s=%.1f tso_mean_ms=%.3f sort_attempts=%.0f sort_unlinked_bytes=%.0f sampled_apply_lag=%.0f",
		run+1, elapsed.Round(time.Millisecond), len(samples), float64(len(samples))/elapsed.Seconds(), count/elapsed.Seconds(), 1000*allocateMean,
		after.maintenanceCount-before.maintenanceCount, after.maintenanceBytes-before.maintenanceBytes, max(before.maxApplyLag, after.maxApplyLag))
	requests := after.localCount - before.localCount
	if requests <= 0 {
		t.Fatal("baseline did not observe local timestamp allocation metrics")
	}
	t.Logf("run=%d tso_local_ops_s=%.1f tso_local_mean_ms=%.3f", run+1, requests/elapsed.Seconds(), 1000*(after.localSeconds-before.localSeconds)/requests)
	for category, name := range []string{"read", "1pc", "2pc"} {
		var latencies []time.Duration
		outcomes := make(map[string]int)
		for _, sample := range samples {
			if sample.category == category {
				outcomes[sample.outcome]++
				if sample.outcome == "ok" {
					latencies = append(latencies, sample.latency)
				}
			}
		}
		if outcomes["missing_initialized_key"] != 0 {
			t.Errorf("missing initialized keys: %v", outcomes)
		}
		if len(latencies) == 0 {
			t.Logf("run=%d mode=%s successful_ops_s=0 p50=n/a p95=n/a p99=n/a outcomes=%v", run+1, name, outcomes)
			continue
		}
		slices.Sort(latencies)
		percentile := func(n int) time.Duration { return latencies[(len(latencies)*n+99)/100-1].Round(time.Microsecond) }
		t.Logf("run=%d mode=%s successful_ops_s=%.1f p50=%s p95=%s p99=%s outcomes=%v",
			run+1, name, float64(len(latencies))/elapsed.Seconds(), percentile(50), percentile(95), percentile(99), outcomes)
	}
}
