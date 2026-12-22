package config

import (
	"strings"
	"testing"
	"time"
)

func TestGatewayStartupSettings(t *testing.T) {
	const grants = `[{"role":"client","id":"app-1","keyspaces":["default"],"cert_file":"coordinator-cert.pem","key_file":"coordinator-key.pem"}]`
	vars := map[string]string{
		"HITCH_GATEWAY_ID":               "gateway-1",
		"HITCH_STORE_SEEDS":              "1=https://A:443/,2=https://b:18442,3=https://[::1]:18443",
		"HITCH_TLS_CA_FILE":              "ca.pem",
		"HITCH_TLS_CERT_FILE":            "cert.pem",
		"HITCH_TLS_KEY_FILE":             "key.pem",
		"HITCH_GATEWAY_PRINCIPALS":       grants,
		"HITCH_GATEWAY_SIGNING_KEY_FILE": "signing.bin",
	}
	lookup := func(name string) (string, bool) {
		value, ok := vars[name]
		return value, ok
	}
	cfg, err := Parse(nil, lookup)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GatewayID != "gateway-1" || cfg.RequestTimeout != 10*time.Second || cfg.ListenAddr != ":8443" || cfg.HealthAddr != "" ||
		cfg.ParallelSecondaryPrewriteLimit != 8 || !cfg.CachedPrimaryFinishRoute {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	vars["HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT"] = "0"
	vars["HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE"] = "false"
	cfg, err = Parse(nil, lookup)
	if err != nil || cfg.ParallelSecondaryPrewriteLimit != 0 || cfg.CachedPrimaryFinishRoute {
		t.Fatalf("explicit Gateway 2PC tuning did not apply: %+v, %v", cfg, err)
	}
	for _, invalid := range []string{"", "-1", "01", "9", "eight"} {
		vars["HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT"] = invalid
		if _, err := Parse(nil, lookup); err == nil || !strings.Contains(err.Error(), "HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT") {
			t.Fatalf("expected prewrite limit %q to be rejected, got %v", invalid, err)
		}
	}
	delete(vars, "HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT")
	vars["HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE"] = "1"
	if _, err := Parse(nil, lookup); err == nil || !strings.Contains(err.Error(), "HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE") {
		t.Fatalf("expected invalid HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE to be rejected, got %v", err)
	}
	delete(vars, "HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE")
	if cfg.SeedStores[0].Origin != "https://a" || cfg.SeedStores[2].Origin != "https://[::1]:18443" {
		t.Fatalf("noncanonical seed Store origins: %v", cfg.SeedStores)
	}
	if cfg.TLS.Principals[0].CertFile != "coordinator-cert.pem" || cfg.TLS.Principals[0].KeyFile != "coordinator-key.pem" {
		t.Fatalf("unexpected coordinator credential paths: %+v", cfg.TLS)
	}
	delete(vars, "HITCH_GATEWAY_PRINCIPALS")
	if _, err := Parse(nil, lookup); err == nil || !strings.Contains(err.Error(), "HITCH_GATEWAY_PRINCIPALS") {
		t.Fatalf("expected missing coordinator certificate to be rejected, got %v", err)
	}
	vars["HITCH_GATEWAY_PRINCIPALS"] = grants
	delete(vars, "HITCH_GATEWAY_SIGNING_KEY_FILE")
	if _, err := Parse(nil, lookup); err == nil {
		t.Fatal("missing signing key path")
	}
	vars["HITCH_GATEWAY_SIGNING_KEY_FILE"] = "signing.bin"
	if _, err := Parse([]string{"--help"}, lookup); err == nil || !strings.Contains(err.Error(), "command-line arguments") {
		t.Fatalf("expected argument rejection, got %v", err)
	}
	for _, address := range []string{"", ":8080", "127.0.0.1:8080", "[::1]:8080"} {
		vars["HITCH_GATEWAY_HEALTH_ADDR"] = address
		cfg, err := Parse(nil, lookup)
		if err != nil || cfg.HealthAddr != address {
			t.Fatalf("health address %q configured as %q, %v", address, cfg.HealthAddr, err)
		}
	}
	for _, address := range []string{" ", "localhost", "http://localhost:8080", ":65536"} {
		vars["HITCH_GATEWAY_HEALTH_ADDR"] = address
		if _, err := Parse(nil, lookup); err == nil || !strings.Contains(err.Error(), "HITCH_GATEWAY_HEALTH_ADDR") {
			t.Fatalf("expected health address %q to be rejected, got %v", address, err)
		}
	}
	vars["HITCH_GATEWAY_READINESS_ADDR"] = ":8080"
	vars["HITCH_GATEWAY_HEALTH_ADDR"] = ":8081"
	if _, err := Parse(nil, lookup); err == nil {
		t.Fatal("conflicting Gateway probe addresses accepted")
	}
	delete(vars, "HITCH_GATEWAY_HEALTH_ADDR")
	if cfg, err := Parse(nil, lookup); err != nil || cfg.HealthAddr != ":8080" {
		t.Fatalf("legacy Gateway probe address: %+v, %v", cfg, err)
	}
	delete(vars, "HITCH_GATEWAY_READINESS_ADDR")
	vars["HITCH_GATEWAY_REQUEST_TIMEOUT"] = "0s"
	if _, err := Parse(nil, lookup); err == nil || !strings.Contains(err.Error(), "HITCH_GATEWAY_REQUEST_TIMEOUT") {
		t.Fatalf("expected timeout rejection, got %v", err)
	}
	vars["HITCH_GATEWAY_REQUEST_TIMEOUT"] = "3s"
	vars["HITCH_STORE_SEEDS"] = "1=https://A:443/,2=https://a,3=https://b"
	if _, err := Parse(nil, lookup); err == nil || !strings.Contains(err.Error(), "distinct") {
		t.Fatalf("expected duplicate seed rejection, got %v", err)
	}
}
