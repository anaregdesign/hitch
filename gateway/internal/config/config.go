// Package config loads Gateway startup settings from the environment.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/anaregdesign/hitch/gateway/internal/identity"
)

const (
	defaultListenAddr                 = ":8443"
	defaultRequestTimeout             = 10 * time.Second
	maxParallelSecondaryPrewriteLimit = 8
)

type SeedStore struct {
	StoreID uint64
	Origin  string
}

type Config struct {
	GatewayID                      string
	ListenAddr                     string
	HealthAddr                     string
	RequestTimeout                 time.Duration
	SeedStores                     []SeedStore
	TLS                            identity.Files
	ParallelSecondaryPrewriteLimit int
	CachedPrimaryFinishRoute       bool
}

func Load() (Config, error) {
	return Parse(os.Args[1:], os.LookupEnv)
}

func Parse(args []string, lookup func(string) (string, bool)) (Config, error) {
	if len(args) > 0 {
		return Config{}, errors.New("Gateway configuration uses environment variables and rejects command-line arguments")
	}
	cfg := Config{
		ListenAddr:                     defaultListenAddr,
		RequestTimeout:                 defaultRequestTimeout,
		ParallelSecondaryPrewriteLimit: maxParallelSecondaryPrewriteLimit,
		CachedPrimaryFinishRoute:       true,
	}
	id, _ := lookup("HITCH_GATEWAY_ID")
	if !identity.ValidName(id) {
		return Config{}, errors.New("HITCH_GATEWAY_ID must name a valid Hitch Gateway identity")
	}
	cfg.GatewayID = id
	required := []struct {
		name  string
		value *string
	}{
		{"HITCH_TLS_CERT_FILE", &cfg.TLS.CertFile},
		{"HITCH_TLS_KEY_FILE", &cfg.TLS.KeyFile},
		{"HITCH_TLS_CA_FILE", &cfg.TLS.CAFile},
		{"HITCH_GATEWAY_SIGNING_KEY_FILE", &cfg.TLS.SigningKeyFile},
	}
	for _, item := range required {
		value, ok := lookup(item.name)
		if !ok || strings.TrimSpace(value) == "" || strings.ContainsRune(value, 0) {
			return Config{}, fmt.Errorf("%s must contain a path", item.name)
		}
		*item.value = value
	}

	seedStoreList, _ := lookup("HITCH_STORE_SEEDS")
	raw, _ := lookup("HITCH_GATEWAY_PRINCIPALS")
	var err error
	if cfg.TLS.Principals, err = identity.ParseGrants(raw); err != nil {
		return Config{}, fmt.Errorf("HITCH_GATEWAY_PRINCIPALS: %w", err)
	}
	if cfg.SeedStores, err = parseSeedStores(seedStoreList); err != nil {
		return Config{}, fmt.Errorf("HITCH_STORE_SEEDS: %w", err)
	}
	if address, ok := lookup("HITCH_GATEWAY_LISTEN_ADDR"); ok {
		if !validListenAddr(address) {
			return Config{}, errors.New("HITCH_GATEWAY_LISTEN_ADDR must contain a host:port address")
		}
		cfg.ListenAddr = address
	}
	cfg.HealthAddr, _ = lookup("HITCH_GATEWAY_HEALTH_ADDR")
	// Existing installations may still bind the pre-v0.24 readiness address.
	if old, _ := lookup("HITCH_GATEWAY_READINESS_ADDR"); old != "" {
		if !validListenAddr(old) {
			return Config{}, errors.New("HITCH_GATEWAY_READINESS_ADDR must contain a host:port address")
		}
		if cfg.HealthAddr != "" && old != cfg.HealthAddr {
			return Config{}, errors.New("HITCH_GATEWAY_HEALTH_ADDR conflicts with HITCH_GATEWAY_READINESS_ADDR")
		}
		cfg.HealthAddr = old
	}
	if cfg.HealthAddr != "" && !validListenAddr(cfg.HealthAddr) {
		return Config{}, errors.New("HITCH_GATEWAY_HEALTH_ADDR must be empty or contain a host:port address")
	}
	if duration, ok := lookup("HITCH_GATEWAY_REQUEST_TIMEOUT"); ok {
		timeout, err := time.ParseDuration(duration)
		if err != nil || timeout <= 0 {
			return Config{}, errors.New("HITCH_GATEWAY_REQUEST_TIMEOUT must be a positive Go duration")
		}
		cfg.RequestTimeout = timeout
	}
	if limitText, ok := lookup("HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT"); ok {
		limit, err := strconv.ParseUint(limitText, 10, 64)
		if err != nil || strconv.FormatUint(limit, 10) != limitText || limit > maxParallelSecondaryPrewriteLimit {
			return Config{}, fmt.Errorf("HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT must be a canonical integer in 0..%d", maxParallelSecondaryPrewriteLimit)
		}
		cfg.ParallelSecondaryPrewriteLimit = int(limit)
	}
	if cached, ok := lookup("HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE"); ok {
		switch cached {
		case "true":
			cfg.CachedPrimaryFinishRoute = true
		case "false":
			cfg.CachedPrimaryFinishRoute = false
		default:
			return Config{}, errors.New("HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE must be true or false")
		}
	}
	return cfg, nil
}

func validListenAddr(address string) bool {
	host, port, err := net.SplitHostPort(address)
	_, portErr := strconv.ParseUint(port, 10, 16)
	return err == nil && portErr == nil && !strings.ContainsAny(host, " \t\r\n/")
}

func parseSeedStores(value string) ([]SeedStore, error) {
	items := strings.Split(value, ",")
	if len(items) != 3 {
		return nil, errors.New("expected three comma-separated Store ID=HTTPS origin entries")
	}
	seedStores := make([]SeedStore, 0, len(items))
	ids := make(map[uint64]bool, len(items))
	origins := make(map[string]bool, len(items))
	for _, item := range items {
		decimalID, address, ok := strings.Cut(item, "=")
		id, err := strconv.ParseUint(decimalID, 10, 64)
		if !ok || err != nil || id == 0 || decimalID != strconv.FormatUint(id, 10) {
			return nil, errors.New("each seed Store requires a canonical nonzero decimal Store ID")
		}
		origin, err := parseOrigin(address)
		if err != nil {
			return nil, err
		}
		if ids[id] || origins[origin] {
			return nil, errors.New("each seed Store requires a distinct Store ID and origin")
		}
		ids[id] = true
		origins[origin] = true
		seedStores = append(seedStores, SeedStore{StoreID: id, Origin: origin})
	}
	return seedStores, nil
}

func parseOrigin(address string) (string, error) {
	origin, err := url.Parse(address)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
		origin.RawPath != "" || (origin.Path != "" && origin.Path != "/") || origin.ForceQuery ||
		origin.RawQuery != "" || strings.Contains(address, "#") || strings.HasSuffix(origin.Host, ":") {
		return "", errors.New("expected an HTTPS origin with an optional numeric port")
	}
	hostname := strings.ToLower(origin.Hostname())
	isIPv6 := strings.ContainsRune(hostname, ':')
	if isIPv6 {
		ip, err := netip.ParseAddr(hostname)
		if err != nil || !ip.Is6() || ip.Zone() != "" || origin.Host[0] != '[' {
			return "", errors.New("expected a bracketed IPv6 address without a zone")
		}
		hostname = ip.String()
	}
	if port := origin.Port(); port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 {
			return "", errors.New("expected a numeric seed Store port in 1..65535")
		}
		if number != 443 {
			return "https://" + net.JoinHostPort(hostname, strconv.FormatUint(number, 10)), nil
		}
	}
	if isIPv6 {
		return "https://[" + hostname + "]", nil
	}
	return "https://" + hostname, nil
}
