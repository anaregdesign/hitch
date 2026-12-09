package config

import (
	"bytes"
	"maps"
	"strings"
	"testing"
)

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
	if len(cfg.InitialSplits) != 1 || !bytes.Equal(cfg.InitialSplits[0], []byte{0, 0, 0, 1, 128}) {
		t.Fatalf("unexpected default split: %x", cfg.InitialSplits)
	}
	if !cfg.SharedStoreJournal || !cfg.AutoDetectStoreJournal {
		t.Fatalf("expected shared Store journal with auto-detection by default: %+v", cfg)
	}
	if cfg.CatalogTimestampWindow != 8192 || !cfg.ResolveTerminalIntentsOnRead || !cfg.BatchTerminalResolution || !cfg.CheckBeforePropose || !cfg.ReclaimTransactions {
		t.Fatalf("unexpected Store runtime defaults: %+v", cfg)
	}
	env["HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"] = "0"
	env["HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ"] = "false"
	env["HITCH_STORE_BATCH_TERMINAL_RESOLUTION"] = "false"
	env["HITCH_STORE_CHECK_BEFORE_PROPOSE"] = "false"
	env["HITCH_STORE_RECLAIM_TRANSACTIONS"] = "false"
	cfg, err = Parse(nil, lookup(env))
	if err != nil || cfg.CatalogTimestampWindow != 0 || cfg.ResolveTerminalIntentsOnRead || cfg.BatchTerminalResolution || cfg.CheckBeforePropose || cfg.ReclaimTransactions {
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
	if err != nil || cfg.SharedStoreJournal || cfg.AutoDetectStoreJournal {
		t.Fatalf("explicit false HITCH_STORE_SHARED_STORE_JOURNAL did not disable auto-detect: %+v, %v", cfg, err)
	}
	env["HITCH_STORE_SHARED_STORE_JOURNAL"] = "invalid"
	if _, err := Parse(nil, lookup(env)); err == nil {
		t.Fatal("accepted invalid HITCH_STORE_SHARED_STORE_JOURNAL")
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
		{name: "unknown split mode", env: map[string]string{"HITCH_STORE_TRAFFIC_SPLIT_MODE": "automatic"}, match: "must be off, recommend, or execute"},
		{name: "controller without execute", env: map[string]string{"HITCH_STORE_SPLIT_CONTROLLER_CERT_FILE": "/test/controller.pem", "HITCH_STORE_SPLIT_CONTROLLER_KEY_FILE": "/test/controller-key.pem"}, match: "in execute mode"},
		{name: "bootstrap without local seed", env: map[string]string{"HITCH_STORE_BOOTSTRAP": "true"}, match: "include the local Store"},
		{name: "bootstrap without incarnation", env: map[string]string{"HITCH_STORE_ID": "1", "HITCH_STORE_BOOTSTRAP": "true"}, match: "HITCH_CLUSTER_INCARNATION"},
		{
			name: "split at domain start",
			env: map[string]string{
				"HITCH_STORE_ID":            "1",
				"HITCH_STORE_BOOTSTRAP":     "true",
				"HITCH_CLUSTER_INCARNATION": "00112233445566778899aabbccddeeff",
				"HITCH_STORE_SPLITS":        "00000001",
			},
			match: "increase strictly",
		},
		{name: "explicit bootstrap settings on join", env: map[string]string{"HITCH_STORE_SPLITS": "00000002"}, match: "HITCH_STORE_BOOTSTRAP=true"},
		{name: "negative catalog timestamp window", env: map[string]string{"HITCH_STORE_CATALOG_TIMESTAMP_WINDOW": "-1"}, match: "HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"},
		{name: "noncanonical catalog timestamp window", env: map[string]string{"HITCH_STORE_CATALOG_TIMESTAMP_WINDOW": "08192"}, match: "HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"},
		{name: "oversized catalog timestamp window", env: map[string]string{"HITCH_STORE_CATALOG_TIMESTAMP_WINDOW": "65537"}, match: "HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"},
		{name: "invalid resolve terminal intents on read", env: map[string]string{"HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ": "1"}, match: "HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ"},
		{name: "invalid batch terminal resolution", env: map[string]string{"HITCH_STORE_BATCH_TERMINAL_RESOLUTION": "yes"}, match: "HITCH_STORE_BATCH_TERMINAL_RESOLUTION"},
		{name: "negative benchmark network rtt", env: map[string]string{"HITCH_BENCHMARK_NETWORK_RTT": "-1ms"}, match: "HITCH_BENCHMARK_NETWORK_RTT"},
		{name: "oversized benchmark network rtt", env: map[string]string{"HITCH_BENCHMARK_NETWORK_RTT": "2s"}, match: "HITCH_BENCHMARK_NETWORK_RTT"},
		{name: "invalid benchmark wal sync delay", env: map[string]string{"HITCH_BENCHMARK_WAL_SYNC_DELAY": "fast"}, match: "HITCH_BENCHMARK_WAL_SYNC_DELAY"},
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
	if cfg, err := Parse(nil, lookup(env)); err != nil || cfg.RecommendSplits {
		t.Fatalf("default collector was not off: %+v, %v", cfg, err)
	}
	env["HITCH_STORE_TRAFFIC_SPLIT_MODE"] = "recommend"
	if cfg, err := Parse(nil, lookup(env)); err != nil || !cfg.RecommendSplits {
		t.Fatalf("expected read-only recommendation mode: %+v, %v", cfg, err)
	}
	env["HITCH_STORE_TRAFFIC_SPLIT_MODE"] = "execute"
	if cfg, err := Parse(nil, lookup(env)); err != nil || !cfg.RecommendSplits || !cfg.ExecuteSplits {
		t.Fatalf("expected explicit execute capability without controller credentials: %+v, %v", cfg, err)
	}
}

func commonEnv() map[string]string {
	return map[string]string{
		"HITCH_STORE_ID":       "4",
		"HITCH_STORE_DATA_DIR": "/test/data",
		"HITCH_STORE_SEEDS":    "1=https://STORE-1:8443,2=https://store-2:443/,3=https://[::1]:8443",
		"HITCH_TLS_CERT_FILE":  "/test/cert.pem",
		"HITCH_TLS_KEY_FILE":   "/test/key.pem",
		"HITCH_TLS_CA_FILE":    "/test/ca.pem",
	}
}

func lookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}
}
