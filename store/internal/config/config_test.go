package config

import (
	"bytes"
	"maps"
	"strings"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/identity"
)

func TestStoreHealthAddress(t *testing.T) {
	env := commonEnv()
	if cfg, err := Parse(nil, lookup(env)); err != nil || cfg.HealthAddr != "" {
		t.Fatalf("default probe address: %+v, %v", cfg, err)
	}
	for _, addr := range []string{"", ":8081", "127.0.0.1:0", "[::1]:8081"} {
		env["HITCH_STORE_HEALTH_ADDR"] = addr
		if cfg, err := Parse(nil, lookup(env)); err != nil || cfg.HealthAddr != addr {
			t.Fatalf("probe address %q: %+v, %v", addr, cfg, err)
		}
	}
	for _, addr := range []string{"http://localhost:8081", " ", ":65536", "localhost"} {
		env["HITCH_STORE_HEALTH_ADDR"] = addr
		if _, err := Parse(nil, lookup(env)); err == nil || !strings.Contains(err.Error(), "HITCH_STORE_HEALTH_ADDR") {
			t.Fatalf("expected invalid probe address %q to be rejected, got %v", addr, err)
		}
	}
}

func TestParseBootstrapAndJoin(t *testing.T) {
	env := commonEnv()
	cfg, err := Parse(nil, lookup(env))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Bootstrap || len(cfg.Incarnation) != 0 || len(cfg.InitialSplits) != 0 {
		t.Fatalf("join unexpectedly has bootstrap state: %+v", cfg)
	}

	env["HITCH_STORE_ID"] = "1"
	env["HITCH_STORE_BOOTSTRAP"] = "true"
	env["HITCH_CLUSTER_INCARNATION"] = "00112233445566778899aabbccddeeff"
	cfg, err = Parse(nil, lookup(env))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Bootstrap || cfg.StoreID != 1 || cfg.ListenAddr != ":8443" || len(cfg.Incarnation) != 16 {
		t.Fatalf("invalid bootstrap config: %+v", cfg)
	}
	wantOrigins := map[uint64]string{1: "https://store-1:8443", 2: "https://store-2", 3: "https://[::1]:8443"}
	if !maps.Equal(cfg.SeedStores, wantOrigins) {
		t.Fatalf("seeds = %v, want %v", cfg.SeedStores, wantOrigins)
	}
	if len(cfg.InitialSplits) != 1 || !bytes.Equal(cfg.InitialSplits[0], []byte{'d', 'e', 'f', 'a', 'u', 'l', 't', 0, 0x80}) {
		t.Fatalf("unexpected default split: %x", cfg.InitialSplits)
	}
	env["HITCH_STORE_SPLITS"] = "a:,default:80,secondary:"
	if splitCfg, splitErr := Parse(nil, lookup(env)); splitErr != nil ||
		len(splitCfg.InitialSplits) != 3 ||
		!bytes.Equal(splitCfg.InitialSplits[0], []byte{'a', 0}) ||
		!bytes.Equal(splitCfg.InitialSplits[1], []byte{'d', 'e', 'f', 'a', 'u', 'l', 't', 0, 0x80}) ||
		!bytes.Equal(splitCfg.InitialSplits[2], []byte{'s', 'e', 'c', 'o', 'n', 'd', 'a', 'r', 'y', 0}) {
		t.Fatalf("unexpected custom HITCH_STORE_SPLITS: %+v, %v", splitCfg, splitErr)
	}
	delete(env, "HITCH_STORE_SPLITS")
	if !cfg.SharedStoreJournal || cfg.StoreJournalStripes != 0 {
		t.Fatalf("expected shared Store journal by default: %+v", cfg)
	}
	if cfg.CatalogTimestampWindow != 8192 || cfg.TarpMemoryBudgetBytes != DefaultTarpMemoryBudgetBytes || !cfg.ResolveTerminalIntentsOnRead || !cfg.BatchTerminalResolution || cfg.CheckBeforePropose || !cfg.ReclaimTransactions {
		t.Fatalf("unexpected Store runtime defaults: %+v", cfg)
	}
	env["HITCH_STORE_TARP_MEMORY_BUDGET_BYTES"] = "67108864"
	cfg, err = Parse(nil, lookup(env))
	if err != nil || cfg.TarpMemoryBudgetBytes != 67108864 {
		t.Fatalf("explicit HITCH_STORE_TARP_MEMORY_BUDGET_BYTES did not take effect: %+v, %v", cfg, err)
	}
	delete(env, "HITCH_STORE_TARP_MEMORY_BUDGET_BYTES")
	env["HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"] = "0"
	env["HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ"] = "false"
	env["HITCH_STORE_BATCH_TERMINAL_RESOLUTION"] = "false"
	env["HITCH_STORE_CHECK_BEFORE_PROPOSE"] = "true"
	env["HITCH_STORE_RECLAIM_TRANSACTIONS"] = "false"
	cfg, err = Parse(nil, lookup(env))
	if err != nil || cfg.CatalogTimestampWindow != 0 || cfg.ResolveTerminalIntentsOnRead || cfg.BatchTerminalResolution || !cfg.CheckBeforePropose || cfg.ReclaimTransactions {
		t.Fatalf("explicit Store runtime flags did not take effect: %+v, %v", cfg, err)
	}
	env["HITCH_STORE_CHECK_BEFORE_PROPOSE"] = "invalid"
	if _, err := Parse(nil, lookup(env)); err == nil {
		t.Fatal("accepted invalid HITCH_STORE_CHECK_BEFORE_PROPOSE")
	}
	env["HITCH_STORE_CHECK_BEFORE_PROPOSE"] = "false"
	env["HITCH_STORE_RECLAIM_TRANSACTIONS"] = "invalid"
	if _, err := Parse(nil, lookup(env)); err == nil {
		t.Fatal("accepted invalid HITCH_STORE_RECLAIM_TRANSACTIONS")
	}
	delete(env, "HITCH_STORE_CATALOG_TIMESTAMP_WINDOW")
	delete(env, "HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ")
	delete(env, "HITCH_STORE_BATCH_TERMINAL_RESOLUTION")
	delete(env, "HITCH_STORE_CHECK_BEFORE_PROPOSE")
	delete(env, "HITCH_STORE_RECLAIM_TRANSACTIONS")
	env["HITCH_STORE_SHARED_STORE_JOURNAL"] = "false"
	cfg, err = Parse(nil, lookup(env))
	if err != nil || cfg.SharedStoreJournal {
		t.Fatalf("explicit false HITCH_STORE_SHARED_STORE_JOURNAL did not select dedicated journals: %+v, %v", cfg, err)
	}
	env["HITCH_STORE_JOURNAL_STRIPES"] = "2"
	if _, err := Parse(nil, lookup(env)); err == nil {
		t.Fatal("accepted multiple stripes for a dedicated journal")
	}
	delete(env, "HITCH_STORE_JOURNAL_STRIPES")
	env["HITCH_STORE_SHARED_STORE_JOURNAL"] = "invalid"
	if _, err := Parse(nil, lookup(env)); err == nil {
		t.Fatal("accepted invalid HITCH_STORE_SHARED_STORE_JOURNAL")
	}
	delete(env, "HITCH_STORE_SHARED_STORE_JOURNAL")
	env["HITCH_STORE_JOURNAL_STRIPES"] = "4"
	cfg, err = Parse(nil, lookup(env))
	if err != nil || cfg.StoreJournalStripes != 4 {
		t.Fatalf("explicit HITCH_STORE_JOURNAL_STRIPES did not take effect: %+v, %v", cfg, err)
	}
	for _, invalid := range []string{"0", "9", "02", "abc"} {
		env["HITCH_STORE_JOURNAL_STRIPES"] = invalid
		if _, err := Parse(nil, lookup(env)); err == nil {
			t.Fatalf("accepted invalid HITCH_STORE_JOURNAL_STRIPES=%q", invalid)
		}
	}
}

func TestParseRejectsAmbiguousConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name  string
		args  []string
		env   map[string]string
		match string
	}{
		{name: "command line", args: []string{"--help"}, match: "command-line arguments"},
		{name: "explicitly empty listen address", env: map[string]string{"HITCH_STORE_LISTEN_ADDR": ""}, match: "HITCH_STORE_LISTEN_ADDR"},
		{name: "noncanonical ID", env: map[string]string{"HITCH_STORE_ID": "01"}, match: "HITCH_STORE_ID"},
		{name: "not an origin", env: map[string]string{"HITCH_STORE_SEEDS": "1=https://a/admin,2=https://b,3=https://c"}, match: "HTTPS origin"},
		{name: "duplicate origin", env: map[string]string{"HITCH_STORE_SEEDS": "1=https://A:443/,2=https://a,3=https://c"}, match: "duplicate seed origin"},
		{name: "unknown split mode", env: map[string]string{"HITCH_STORE_TRAFFIC_SPLIT_MODE": "automatic"}, match: "must be off, recommend, execute, size, or size-and-traffic"},
		{name: "controller without execute", env: map[string]string{"HITCH_STORE_SPLIT_CONTROLLER_CERT_FILE": "/test/controller.pem", "HITCH_STORE_SPLIT_CONTROLLER_KEY_FILE": "/test/controller-key.pem"}, match: "in execute mode"},
		{name: "bootstrap without local seed", env: map[string]string{"HITCH_STORE_BOOTSTRAP": "true"}, match: "include the local Store"},
		{name: "bootstrap without incarnation", env: map[string]string{"HITCH_STORE_ID": "1", "HITCH_STORE_BOOTSTRAP": "true"}, match: "HITCH_CLUSTER_INCARNATION"},
		{
			name: "split at domain start",
			env: map[string]string{
				"HITCH_STORE_ID":            "1",
				"HITCH_STORE_BOOTSTRAP":     "true",
				"HITCH_CLUSTER_INCARNATION": "00112233445566778899aabbccddeeff",
				"HITCH_STORE_SPLITS":        "0:",
			},
			match: "increase strictly",
		},
		{
			name: "legacy hex split without colon",
			env: map[string]string{
				"HITCH_STORE_ID":            "1",
				"HITCH_STORE_BOOTSTRAP":     "true",
				"HITCH_CLUSTER_INCARNATION": "00112233445566778899aabbccddeeff",
				"HITCH_STORE_SPLITS":        "0000000180",
			},
			match: "<keyspace>:<even-hex-logical-key>",
		},
		{
			name: "invalid keyspace in split",
			env: map[string]string{
				"HITCH_STORE_ID":            "1",
				"HITCH_STORE_BOOTSTRAP":     "true",
				"HITCH_CLUSTER_INCARNATION": "00112233445566778899aabbccddeeff",
				"HITCH_STORE_SPLITS":        "-bad:80",
			},
			match: "valid Keyspace",
		},
		{
			name: "non-ascending splits",
			env: map[string]string{
				"HITCH_STORE_ID":            "1",
				"HITCH_STORE_BOOTSTRAP":     "true",
				"HITCH_CLUSTER_INCARNATION": "00112233445566778899aabbccddeeff",
				"HITCH_STORE_SPLITS":        "zeta:80,alpha:80",
			},
			match: "increase strictly",
		},
		{name: "explicit bootstrap settings on join", env: map[string]string{"HITCH_STORE_SPLITS": "default:80"}, match: "HITCH_STORE_BOOTSTRAP=true"},
		{name: "negative catalog timestamp window", env: map[string]string{"HITCH_STORE_CATALOG_TIMESTAMP_WINDOW": "-1"}, match: "HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"},
		{name: "noncanonical catalog timestamp window", env: map[string]string{"HITCH_STORE_CATALOG_TIMESTAMP_WINDOW": "08192"}, match: "HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"},
		{name: "oversized catalog timestamp window", env: map[string]string{"HITCH_STORE_CATALOG_TIMESTAMP_WINDOW": "65537"}, match: "HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"},
		{name: "invalid resolve terminal intents on read", env: map[string]string{"HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ": "1"}, match: "HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ"},
		{name: "invalid batch terminal resolution", env: map[string]string{"HITCH_STORE_BATCH_TERMINAL_RESOLUTION": "yes"}, match: "HITCH_STORE_BATCH_TERMINAL_RESOLUTION"},
		{name: "negative benchmark network rtt", env: map[string]string{"HITCH_BENCHMARK_NETWORK_RTT": "-1ms"}, match: "HITCH_BENCHMARK_NETWORK_RTT"},
		{name: "oversized benchmark network rtt", env: map[string]string{"HITCH_BENCHMARK_NETWORK_RTT": "2s"}, match: "HITCH_BENCHMARK_NETWORK_RTT"},
		{name: "invalid benchmark wal sync delay", env: map[string]string{"HITCH_BENCHMARK_WAL_SYNC_DELAY": "fast"}, match: "HITCH_BENCHMARK_WAL_SYNC_DELAY"},
		{name: "zero tarp memory budget", env: map[string]string{"HITCH_STORE_TARP_MEMORY_BUDGET_BYTES": "0"}, match: "HITCH_STORE_TARP_MEMORY_BUDGET_BYTES"},
		{name: "negative tarp memory budget", env: map[string]string{"HITCH_STORE_TARP_MEMORY_BUDGET_BYTES": "-1"}, match: "HITCH_STORE_TARP_MEMORY_BUDGET_BYTES"},
		{name: "noncanonical tarp memory budget", env: map[string]string{"HITCH_STORE_TARP_MEMORY_BUDGET_BYTES": "01024"}, match: "HITCH_STORE_TARP_MEMORY_BUDGET_BYTES"},
		{name: "malformed tarp memory budget", env: map[string]string{"HITCH_STORE_TARP_MEMORY_BUDGET_BYTES": "256MiB"}, match: "HITCH_STORE_TARP_MEMORY_BUDGET_BYTES"},
		{name: "overflowing tarp memory budget", env: map[string]string{"HITCH_STORE_TARP_MEMORY_BUDGET_BYTES": "9223372036854775808"}, match: "HITCH_STORE_TARP_MEMORY_BUDGET_BYTES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := commonEnv()
			maps.Copy(env, tc.env)
			_, err := Parse(tc.args, lookup(env))
			if err == nil || !strings.Contains(err.Error(), tc.match) {
				t.Fatalf("got error %v, want %q", err, tc.match)
			}
		})
	}
}

func TestTrafficSplitRecommendationRequiresOptIn(t *testing.T) {
	env := commonEnv()
	if cfg, err := Parse(nil, lookup(env)); err != nil || cfg.RecommendSplits || cfg.TrafficSplitMode != "off" {
		t.Fatalf("default collector was not off: %+v, %v", cfg, err)
	}
	env["HITCH_STORE_TRAFFIC_SPLIT_MODE"] = "recommend"
	if cfg, err := Parse(nil, lookup(env)); err != nil || !cfg.RecommendSplits || cfg.ExecuteSplits || cfg.TrafficSplitMode != "recommend" {
		t.Fatalf("expected read-only recommendation mode: %+v, %v", cfg, err)
	}
	for _, mode := range []string{"execute", "size", "size-and-traffic"} {
		env["HITCH_STORE_TRAFFIC_SPLIT_MODE"] = mode
		if cfg, err := Parse(nil, lookup(env)); err != nil || !cfg.RecommendSplits || !cfg.ExecuteSplits || cfg.TrafficSplitMode != mode {
			t.Fatalf("expected %s execute capability without controller credentials: %+v, %v", mode, cfg, err)
		}
	}
}

func commonEnv() map[string]string {
	return map[string]string{
		"HITCH_STORE_ID":              "4",
		"HITCH_STORE_KEYSPACE_GRANTS": "coordinator/test-coordinator=default,operator/test-operator=default",
		"HITCH_STORE_DATA_DIR":        "/test/data",
		"HITCH_STORE_SEEDS":           "1=https://STORE-1:8443,2=https://store-2:443/,3=https://[::1]:8443",
		"HITCH_TLS_CERT_FILE":         "/test/cert.pem",
		"HITCH_TLS_KEY_FILE":          "/test/key.pem",
		"HITCH_TLS_CA_FILE":           "/test/ca.pem",
	}
}

func lookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}
}

func TestClockProfileIsExplicit(t *testing.T) {
	env := commonEnv()
	const key = "HITCH_STORE_CLOCK_UNCERTAINTY_US"
	for _, v := range []string{"", "0", "01", "-1", "5001", "1s"} {
		env[key] = v
		if _, err := Parse(nil, lookup(env)); err == nil {
			t.Fatalf("accepted %q", v)
		}
	}
	env[key] = "10"
	cfg, err := Parse(nil, lookup(env))
	if err != nil || cfg.ClockUncertaintyMicros != 10 {
		t.Fatal(cfg, err)
	}
	env["HITCH_STORE_ID"] = "2049"
	if _, err := Parse(nil, lookup(env)); err == nil {
		t.Fatal("overlapping lane accepted")
	}
}

func TestGrantsRequireExplicitPrincipalAndScope(t *testing.T) {
	for _, raw := range []string{"", "client/worker=default", "coordinator/-invalid=default", "operator/ops=", "coordinator/worker=default,coordinator/worker=default", "coordinator/worker=*,coordinator/worker=default", "operator/ops=default,operator/ops=*", "coordinator/worker=bad:name", "coordinator/*=default"} {
		if _, err := parseGrants(raw); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
	g, err := parseGrants("coordinator/worker=default,coordinator/worker=private,operator/admin=*")
	if err != nil {
		t.Fatal(err)
	}
	worker := identity.Identity{Role: identity.CoordinatorRole, ID: "worker"}
	admin := identity.Identity{Role: identity.OperatorRole, ID: "admin"}
	if len(g) != 2 || !g.Allows(worker, "default") || !g.Allows(worker, "private") || g.Allows(worker, "other") ||
		!g.Allows(admin, "other") || g.Allows(identity.Identity{Role: identity.OperatorRole, ID: "worker"}, "default") ||
		g.Allows(identity.Identity{Role: identity.CoordinatorRole, ID: "admin"}, "other") {
		t.Fatal(g)
	}
}
