//go:build linux

package integration

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/sdk"
)

// TestBackendMeasurements uses a single warm client in its own Linux network
// namespace. Kernel counters include TCP/TLS, DNS and any unrelated traffic
// in that namespace. No other workload should share the client container.
func TestBackendMeasurements(t *testing.T) {
	mode := os.Getenv("HITCH_MEASURE_BACKEND")
	if mode == "" {
		t.Skip("set HITCH_MEASURE_BACKEND on the fixture network")
	}
	dir := os.Getenv("HITCH_BACKEND_PKI")
	role := "coordinator"
	if mode == "gateway" {
		role = "client"
	}
	cred := sdk.Credentials{Certificate: loadCertificate(t, filepath.Join(dir, role)), RootCAs: loadRoots(t, dir)}
	var client *sdk.Client
	var err error
	switch mode {
	case "gateway":
		client, err = sdk.NewGatewayClient(sdk.GatewayConfig{Endpoint: "https://gateway-1:8443", Credentials: cred})
	case "direct":
		client, err = sdk.NewDirectClient(sdk.DirectConfig{SeedStores: []sdk.SeedStore{{StoreID: 1, Origin: "https://store-1:8443"}, {StoreID: 2, Origin: "https://store-2:8443"}, {StoreID: 3, Origin: "https://store-3:8443"}}, Credentials: cred})
	default:
		t.Fatalf("invalid mode %s", mode)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	space, err := client.Keyspace("default")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	n := 100
	tag := fmt.Sprintf("measure-%d", time.Now().UnixNano())
	value := bytes.Repeat([]byte{1}, 1024)
	keys := make([][]byte, 8)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key-%s-%d", tag, i))
	}
	measure := func(name string, run func(int) error) {
		t.Helper()
		for i := range 5 {
			if err := run(i); err != nil {
				t.Fatalf("%s warmup: %v", name, err)
			}
		}
		elapsed := make([]time.Duration, n)
		runtime.GC()
		var before, after runtime.MemStats
		netStart, cpuStart := networkBytes(t), cpuTime(t)
		runtime.ReadMemStats(&before)
		begin := time.Now()
		for i := range n {
			start := time.Now()
			if err := run(i + 5); err != nil {
				t.Fatalf("%s operation %d: %v", name, i, err)
			}
			elapsed[i] = time.Since(start)
		}
		wall := time.Since(begin)
		runtime.ReadMemStats(&after)
		cpu, net := cpuTime(t)-cpuStart, networkBytes(t)-netStart
		slices.Sort(elapsed)
		t.Logf("measurement mode=%s op=%s count=%d ops_sec=%.1f p50_us=%d p95_us=%d p99_us=%d allocs_op=%.1f bytes_op=%d cpu_pct=%.2f net_bytes_op=%d heap_live=%d goroutines=%d", mode, name, n, float64(n)/wall.Seconds(), elapsed[49].Microseconds(), elapsed[94].Microseconds(), elapsed[98].Microseconds(), float64(after.Mallocs-before.Mallocs)/float64(n), (after.TotalAlloc-before.TotalAlloc)/uint64(n), 100*cpu.Seconds()/wall.Seconds(), net/uint64(n), after.HeapAlloc, runtime.NumGoroutine())
	}
	measure("write", func(i int) error {
		_, err := space.Apply(ctx, &sdk.ApplyRequest{Mutations: []*sdk.Mutation{sdk.PutMutation(keys[i%8], value)}})
		return err
	})
	measure("get", func(i int) error {
		r, err := space.Get(ctx, &sdk.GetRequest{Key: keys[i%8]})
		if err == nil && !bytes.Equal(r.GetRecord().GetValue(), value) {
			return fmt.Errorf("missing result")
		}
		return err
	})
	measure("batch8", func(i int) error {
		r, err := space.BatchGet(ctx, &sdk.BatchGetRequest{Keys: keys})
		if err == nil && len(r.Results) != 8 {
			return fmt.Errorf("short response")
		}
		return err
	})
	measure("2pc", func(i int) error {
		k := []byte(fmt.Sprintf("%s/%d", tag, i))
		_, err := space.Apply(ctx, &sdk.ApplyRequest{Mutations: []*sdk.Mutation{sdk.PutMutation(append([]byte{0x10}, k...), value), sdk.PutMutation(append([]byte{0xe0}, k...), value)}})
		return err
	})
	measure("publish", func(i int) error {
		p := &sdk.Publication{TopicId: "events", Key: []byte(fmt.Sprintf("%s/%d", tag, i)), Payload: value}
		q, err := space.PreparePublish(ctx, p)
		if err != nil {
			return err
		}
		_, err = space.Publish(ctx, q.OperationId, p)
		return err
	})
	start, cpu := networkBytes(t), cpuTime(t)
	time.Sleep(2 * time.Second)
	t.Logf("idle mode=%s seconds=2 net_bytes=%d cpu_us=%d goroutines=%d", mode, networkBytes(t)-start, (cpuTime(t) - cpu).Microseconds(), runtime.NumGoroutine())
}
func cpuTime(t *testing.T) time.Duration {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		t.Fatal(err)
	}
	return time.Duration(r.Utime.Nano() + r.Stime.Nano())
}
func networkBytes(t *testing.T) uint64 {
	var total uint64
	for _, name := range []string{"rx_bytes", "tx_bytes"} {
		b, err := os.ReadFile("/sys/class/net/eth0/statistics/" + name)
		if err != nil {
			t.Fatal(err)
		}
		num, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		total += num
	}
	return total
}
