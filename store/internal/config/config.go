// Package config loads Store startup settings from the environment.
package config

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const (
	DefaultTarpMemoryBudgetBytes  int64 = 256 << 20
	defaultListenAddr                   = ":8443"
	defaultSplit                        = "default:80"
	defaultCatalogTimestampWindow       = 8192
	seedCount                           = 3
	incarnationSize                     = 16
	maxSplits                           = 32
	maxPhysicalKey                      = 64 + 1 + 16*1024
)

// KeyspaceGrants is a local admission policy. Store-to-Store recovery
// uses its separate role and must finish even after a coordinator is revoked.
type KeyspaceGrants map[identity.Identity]map[string]bool

func (g KeyspaceGrants) Allows(who identity.Identity, name string) bool {
	names := g[who]
	return names[name] || names["*"]
}

func parseGrants(raw string) (KeyspaceGrants, error) {
	grants := make(KeyspaceGrants)
	for item := range strings.SplitSeq(raw, ",") {
		principal, name, ok := strings.Cut(item, "=")
		role, id, found := strings.Cut(principal, "/")
		who := identity.Identity{Role: identity.Role(role), ID: id}
		if !ok || !found || !who.Valid() || (who.Role != identity.CoordinatorRole && who.Role != identity.OperatorRole) ||
			(name != "*" && !mvcc.ValidKeyspace(name)) {
			return nil, errors.New("expected comma-separated coordinator/<id>=<keyspace> or operator/<id>=<keyspace> grants")
		}
		if grants[who] == nil {
			grants[who] = make(map[string]bool)
		}
		if grants.Allows(who, name) || (name == "*" && len(grants[who]) != 0) {
			return nil, fmt.Errorf("duplicate or redundant Keyspace grant for %s", who)
		}
		grants[who][name] = true
	}
	return grants, nil
}

type Config struct {
	Subscriptions         SubscriptionLimits
	KeyspaceGrants        KeyspaceGrants
	Messaging             *messaging.Policy
	StoreID               uint64
	ListenAddr            string
	HealthAddr            string
	DataDir               string
	Bootstrap             bool
	Incarnation           []byte
	SeedStores            map[uint64]string
	InitialSplits         [][]byte
	InitialSplitsExplicit bool
	TLS                   identity.Files
	RestoreBackupDir      string
	TrafficSplitMode      string
	RecommendSplits       bool
	ExecuteSplits         bool
	SplitControllerTLS    identity.Files
	ReclaimTransactions   bool
	TarpMemoryBudgetBytes int64

	// A Store must reopen with the same journal mode.
	SharedStoreJournal           bool
	StoreJournalStripes          int // Zero preserves an existing layout and selects one writer on fresh Stores.
	ResolveTerminalIntentsOnRead bool
	BatchTerminalResolution      bool
	CheckBeforePropose           bool
	ClockUncertaintyMicros       uint64
	CatalogTimestampWindow       int
	BenchmarkNetworkRTT          time.Duration
	BenchmarkWALSyncDelay        time.Duration

	// Optional protocol capability overrides for rolling-upgrade qualification.
	MinProtocolVersion uint32
	MaxProtocolVersion uint32
	BuildVersion       string
}

// PeerPolicy binds replicated messaging and time settings on Store requests.
func (c Config) PeerPolicy() string {
	policy := hex.EncodeToString(c.Messaging.Fingerprint())
	if d := c.ClockUncertaintyMicros; d != 0 {
		return policy + ".clock." + strconv.FormatUint(d, 10)
	}
	return policy
}

func Load() (Config, error) {
	return Parse(os.Args[1:], os.LookupEnv)
}

func Parse(args []string, lookup func(string) (string, bool)) (Config, error) {
	if len(args) != 0 {
		return Config{}, errors.New("Store configuration uses environment variables and rejects command-line arguments")
	}

	cfg := Config{
		SharedStoreJournal:     true,
		CatalogTimestampWindow: defaultCatalogTimestampWindow,
		TarpMemoryBudgetBytes:  DefaultTarpMemoryBudgetBytes,
	}
	var err error
	cfg.Subscriptions, err = subscriptionLimits(lookup)
	if err != nil {
		return Config{}, err
	}
	grantList, _ := lookup("HITCH_STORE_KEYSPACE_GRANTS")
	if cfg.KeyspaceGrants, err = parseGrants(grantList); err != nil {
		return Config{}, fmt.Errorf("HITCH_STORE_KEYSPACE_GRANTS: %w", err)
	}
	if raw, ok := lookup("HITCH_STORE_MESSAGING"); ok {
		cfg.Messaging, err = messaging.Parse(raw)
		if err != nil {
			return Config{}, fmt.Errorf("HITCH_STORE_MESSAGING: %w", err)
		}
	}
	if budgetText, explicit := lookup("HITCH_STORE_TARP_MEMORY_BUDGET_BYTES"); explicit {
		budget, err := strconv.ParseInt(budgetText, 10, 64)
		if err != nil || budget <= 0 || strconv.FormatInt(budget, 10) != budgetText {
			return Config{}, errors.New("HITCH_STORE_TARP_MEMORY_BUDGET_BYTES must be a canonical positive integer")
		}
		cfg.TarpMemoryBudgetBytes = budget
	}
	if shared, explicit := lookup("HITCH_STORE_SHARED_STORE_JOURNAL"); explicit {
		switch shared {
		case "true":
			cfg.SharedStoreJournal = true
		case "false":
			cfg.SharedStoreJournal = false
		default:
			return Config{}, errors.New("HITCH_STORE_SHARED_STORE_JOURNAL must be true or false")
		}
	}
	if stripesText, explicit := lookup("HITCH_STORE_JOURNAL_STRIPES"); explicit {
		stripes, err := strconv.Atoi(stripesText)
		if err != nil || stripes < 1 || stripes > 8 || strconv.Itoa(stripes) != stripesText {
			return Config{}, errors.New("HITCH_STORE_JOURNAL_STRIPES must be a canonical integer in 1..8")
		}
		if !cfg.SharedStoreJournal && stripes > 1 {
			return Config{}, errors.New("HITCH_STORE_JOURNAL_STRIPES > 1 requires the shared Store journal")
		}
		cfg.StoreJournalStripes = stripes
	}
	if windowText, explicit := lookup("HITCH_STORE_CATALOG_TIMESTAMP_WINDOW"); explicit {
		window, err := strconv.ParseUint(windowText, 10, 64)
		if err != nil || strconv.FormatUint(window, 10) != windowText || window > catalog.MaxTimestampWindow {
			return Config{}, fmt.Errorf("HITCH_STORE_CATALOG_TIMESTAMP_WINDOW must be a canonical integer in 0..%d", catalog.MaxTimestampWindow)
		}
		cfg.CatalogTimestampWindow = int(window)
	}
	if cfg.BenchmarkNetworkRTT, err = parseBenchmarkDelay(lookup, "HITCH_BENCHMARK_NETWORK_RTT"); err != nil {
		return Config{}, err
	}
	if cfg.BenchmarkWALSyncDelay, err = parseBenchmarkDelay(lookup, "HITCH_BENCHMARK_WAL_SYNC_DELAY"); err != nil {
		return Config{}, err
	}
	switch resolveOnRead, _ := valueOrDefault(lookup, "HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ", "true"); resolveOnRead {
	case "true":
		cfg.ResolveTerminalIntentsOnRead = true
	case "false":
	default:
		return Config{}, errors.New("HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ must be true or false")
	}
	switch batchResolve, _ := valueOrDefault(lookup, "HITCH_STORE_BATCH_TERMINAL_RESOLUTION", "true"); batchResolve {
	case "true":
		cfg.BatchTerminalResolution = true
	case "false":
	default:
		return Config{}, errors.New("HITCH_STORE_BATCH_TERMINAL_RESOLUTION must be true or false")
	}
	switch checkBeforePropose, _ := valueOrDefault(lookup, "HITCH_STORE_CHECK_BEFORE_PROPOSE", "false"); checkBeforePropose {
	case "true":
		cfg.CheckBeforePropose = true
	case "false":
	default:
		return Config{}, errors.New("HITCH_STORE_CHECK_BEFORE_PROPOSE must be true or false")
	}
	switch reclaim, _ := valueOrDefault(lookup, "HITCH_STORE_RECLAIM_TRANSACTIONS", "true"); reclaim {
	case "true":
		cfg.ReclaimTransactions = true
	case "false":
	default:
		return Config{}, errors.New("HITCH_STORE_RECLAIM_TRANSACTIONS must be true or false")
	}
	switch mode, _ := valueOrDefault(lookup, "HITCH_STORE_TRAFFIC_SPLIT_MODE", "off"); mode {
	case "off":
		cfg.TrafficSplitMode = "off"
	case "recommend":
		cfg.TrafficSplitMode = mode
		cfg.RecommendSplits = true
	case "execute", "size", "size-and-traffic":
		cfg.TrafficSplitMode = mode
		cfg.RecommendSplits = true
		cfg.ExecuteSplits = true
	default:
		return Config{}, errors.New("HITCH_STORE_TRAFFIC_SPLIT_MODE must be off, recommend, execute, size, or size-and-traffic")
	}
	if cfg.RestoreBackupDir, _ = lookup("HITCH_STORE_RESTORE_BACKUP_DIR"); cfg.RestoreBackupDir != "" {
		if strings.TrimSpace(cfg.RestoreBackupDir) == "" || strings.ContainsRune(cfg.RestoreBackupDir, 0) {
			return Config{}, errors.New("HITCH_STORE_RESTORE_BACKUP_DIR must contain a path")
		}
	}
	required := []struct {
		name  string
		value *string
	}{
		{"HITCH_STORE_DATA_DIR", &cfg.DataDir},
		{"HITCH_TLS_CERT_FILE", &cfg.TLS.CertFile},
		{"HITCH_TLS_KEY_FILE", &cfg.TLS.KeyFile},
		{"HITCH_TLS_CA_FILE", &cfg.TLS.CAFile},
	}
	for _, item := range required {
		value, ok := lookup(item.name)
		if !ok || strings.TrimSpace(value) == "" || strings.ContainsRune(value, 0) {
			return Config{}, fmt.Errorf("%s must contain a path", item.name)
		}
		*item.value = value
	}
	cert, hasCert := lookup("HITCH_STORE_SPLIT_CONTROLLER_CERT_FILE")
	key, hasKey := lookup("HITCH_STORE_SPLIT_CONTROLLER_KEY_FILE")
	if hasCert || hasKey {
		if !cfg.ExecuteSplits || strings.TrimSpace(cert) == "" || strings.TrimSpace(key) == "" ||
			strings.ContainsRune(cert, 0) || strings.ContainsRune(key, 0) {
			return Config{}, errors.New("split controller credentials require both CERT_FILE and KEY_FILE paths in execute mode")
		}
		cfg.SplitControllerTLS = identity.Files{CertFile: cert, KeyFile: key, CAFile: cfg.TLS.CAFile}
	}

	id, _ := lookup("HITCH_STORE_ID")
	if cfg.StoreID, err = parseID(id); err != nil {
		return Config{}, fmt.Errorf("HITCH_STORE_ID: %w", err)
	}
	cfg.ListenAddr, _ = valueOrDefault(lookup, "HITCH_STORE_LISTEN_ADDR", defaultListenAddr)
	if err := validateListenAddress(cfg.ListenAddr); err != nil {
		return Config{}, fmt.Errorf("HITCH_STORE_LISTEN_ADDR: %w", err)
	}
	if cfg.HealthAddr, _ = lookup("HITCH_STORE_HEALTH_ADDR"); cfg.HealthAddr != "" {
		if err := validateListenAddress(cfg.HealthAddr); err != nil {
			return Config{}, fmt.Errorf("HITCH_STORE_HEALTH_ADDR: %w", err)
		}
	}
	seedList, _ := lookup("HITCH_STORE_SEEDS")
	if cfg.SeedStores, err = ParseSeedStores(seedList); err != nil {
		return Config{}, fmt.Errorf("HITCH_STORE_SEEDS: %w", err)
	}

	bootstrap, _ := valueOrDefault(lookup, "HITCH_STORE_BOOTSTRAP", "false")
	switch bootstrap {
	case "false":
	case "true":
		cfg.Bootstrap = true
	default:
		return Config{}, errors.New("HITCH_STORE_BOOTSTRAP must be true or false")
	}
	if raw, ok := lookup("HITCH_STORE_CLOCK_UNCERTAINTY_US"); ok {
		d, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || d == 0 || d > 5000 || strconv.FormatUint(d, 10) != raw || cfg.StoreID > 2048 {
			return Config{}, errors.New("HITCH_STORE_CLOCK_UNCERTAINTY_US requires 1..5000 and Store ID 1..2048")
		}
		cfg.ClockUncertaintyMicros = d
	}
	incarnationText, hasIncarnation := lookup("HITCH_CLUSTER_INCARNATION")
	splitsText, hasSplits := valueOrDefault(lookup, "HITCH_STORE_SPLITS", defaultSplit)
	if !cfg.Bootstrap {
		if cfg.RestoreBackupDir != "" {
			return Config{}, errors.New("HITCH_STORE_RESTORE_BACKUP_DIR requires HITCH_STORE_BOOTSTRAP=true")
		}
		if hasIncarnation || hasSplits {
			return Config{}, errors.New("HITCH_CLUSTER_INCARNATION and HITCH_STORE_SPLITS require HITCH_STORE_BOOTSTRAP=true")
		}
		if _, seed := cfg.SeedStores[cfg.StoreID]; seed {
			return Config{}, errors.New("a catalog voter must use HITCH_STORE_BOOTSTRAP=true")
		}
		return cfg, nil
	}
	if cfg.RestoreBackupDir != "" && hasSplits {
		return Config{}, errors.New("a restore derives shard boundaries from the backup manifest")
	}
	if _, ok := cfg.SeedStores[cfg.StoreID]; !ok {
		return Config{}, errors.New("HITCH_STORE_SEEDS must include the local Store when bootstrapping")
	}
	cfg.Incarnation, err = ParseIncarnation(incarnationText)
	if err != nil {
		return Config{}, err
	}
	if cfg.InitialSplits, err = ParseSplits(splitsText); err != nil {
		return Config{}, fmt.Errorf("HITCH_STORE_SPLITS: %w", err)
	}
	cfg.InitialSplitsExplicit = hasSplits
	return cfg, nil
}

func valueOrDefault(lookup func(string) (string, bool), key, fallback string) (string, bool) {
	if value, ok := lookup(key); ok {
		return value, true
	}
	return fallback, false
}

func parseID(value string) (uint64, error) {
	id, err := strconv.ParseUint(value, 10, 64)
	if err != nil || id == 0 || strconv.FormatUint(id, 10) != value {
		return 0, errors.New("expected a canonical nonzero unsigned decimal Store ID")
	}
	return id, nil
}

func parseBenchmarkDelay(lookup func(string) (string, bool), key string) (time.Duration, error) {
	raw, ok := lookup(key)
	if !ok || raw == "" || raw == "0" {
		return 0, nil
	}
	delay, err := time.ParseDuration(raw)
	if err != nil || delay < 0 || delay > time.Second {
		return 0, fmt.Errorf("%s must be a duration between 0s and 1s", key)
	}
	return delay, nil
}

func validateListenAddress(value string) error {
	host, port, err := net.SplitHostPort(value)
	if err != nil || strings.ContainsAny(host, " \t\r\n/") {
		return errors.New("expected a host:port address")
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return errors.New("expected a numeric port in 0..65535")
	}
	return nil
}

func ParseIncarnation(value string) ([]byte, error) {
	id, err := hex.DecodeString(value)
	if err != nil || len(id) != incarnationSize || bytes.Equal(id, make([]byte, incarnationSize)) {
		return nil, errors.New("HITCH_CLUSTER_INCARNATION must be a nonzero 16-byte value in hexadecimal")
	}
	return id, nil
}

func ParseSeedStores(value string) (map[uint64]string, error) {
	items := strings.Split(value, ",")
	if len(items) != seedCount {
		return nil, errors.New("expected three comma-separated Store ID=HTTPS origin entries")
	}
	seeds := make(map[uint64]string, len(items))
	origins := make(map[string]struct{}, len(items))
	for _, item := range items {
		decimalID, address, ok := strings.Cut(item, "=")
		if !ok {
			return nil, errors.New("each seed must contain a Store ID and an HTTPS origin")
		}
		id, err := parseID(decimalID)
		if err != nil {
			return nil, err
		}
		origin, err := CanonicalOrigin(address)
		if err != nil {
			return nil, err
		}
		if _, exists := seeds[id]; exists {
			return nil, fmt.Errorf("duplicate seed Store ID %d", id)
		}
		if _, exists := origins[origin]; exists {
			return nil, fmt.Errorf("duplicate seed origin %s", origin)
		}
		seeds[id] = origin
		origins[origin] = struct{}{}
	}
	return seeds, nil
}

func CanonicalOrigin(address string) (string, error) {
	origin, err := url.Parse(address)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
		origin.RawPath != "" || (origin.Path != "" && origin.Path != "/") || origin.ForceQuery ||
		origin.RawQuery != "" || strings.Contains(address, "#") || strings.HasSuffix(origin.Host, ":") {
		return "", errors.New("expected an HTTPS origin with an optional numeric port")
	}
	hostname := strings.ToLower(origin.Hostname())
	isIPv6 := strings.Contains(hostname, ":")
	if isIPv6 {
		ip, err := netip.ParseAddr(hostname)
		if err != nil || !ip.Is6() || ip.Zone() != "" || origin.Host[0] != '[' {
			return "", errors.New("expected a bracketed IPv6 address without a zone")
		}
		hostname = ip.String()
	}
	port := origin.Port()
	if port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 {
			return "", errors.New("expected a numeric seed port in 1..65535")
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

func ParseSplits(value string) ([][]byte, error) {
	items := strings.Split(value, ",")
	if len(items) > maxSplits {
		return nil, fmt.Errorf("expected at most %d initial split boundaries", maxSplits)
	}
	splits := make([][]byte, 0, len(items))
	previous := mvcc.MinPhysicalPosition
	for _, item := range items {
		keyspace, hexSuffix, ok := strings.Cut(item, ":")
		if !ok || !mvcc.ValidKeyspace(keyspace) {
			return nil, errors.New("expected <keyspace>:<even-hex-logical-key> with a valid Keyspace name")
		}
		if len(hexSuffix)%2 != 0 || len(hexSuffix) > 2*mvcc.MaxKeyBytes {
			return nil, errors.New("invalid hexadecimal logical split key length")
		}
		logicalKey, err := hex.DecodeString(hexSuffix)
		if err != nil {
			return nil, errors.New("expected an even-length hexadecimal logical split key")
		}
		physical := mvcc.PhysicalPosition(keyspace, logicalKey)
		if len(physical) > maxPhysicalKey || !mvcc.ValidPhysicalPosition(physical) {
			return nil, errors.New("invalid physical split boundary")
		}
		if bytes.Compare(physical, previous) <= 0 {
			return nil, errors.New("split boundaries must increase strictly above the minimum Keyspace start")
		}
		splits = append(splits, physical)
		previous = physical
	}
	return splits, nil
}
