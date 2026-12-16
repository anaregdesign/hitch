// Package sdk provides a Go client that connects directly to Hitch Stores.
//
// Protobuf messages and enums in the public API are aliases of the generated
// types. KV names are unchanged. Cluster names and their enum constants use
// the Cluster prefix to distinguish them from KV and SDK names such as EventKind.
package sdk

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"time"

	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
)

const (
	defaultOperationTimeout               = 10 * time.Second
	defaultParallelSecondaryPrewriteLimit = 8
)

// SeedStore names a Catalog voter and its HTTPS origin.
type SeedStore struct {
	StoreID uint64
	Origin  string
}

// Credentials authenticates the caller and verifies Store certificates.
type Credentials struct {
	Certificate tls.Certificate
	RootCAs     *x509.CertPool
}

// Config selects the Catalog voters and mTLS identity. NewClient requires a
// coordinator certificate and NewMessagingAdmin requires an operator certificate.
type Config struct {
	SeedStores  []SeedStore
	Credentials Credentials

	// OperationTimeout bounds a unary operation including retries, and each
	// subscription setup attempt. The subscription lives until cancellation.
	// Zero uses ten seconds. An earlier context deadline takes precedence.
	OperationTimeout time.Duration

	// Observe receives metrics events synchronously. It must be safe for
	// concurrent calls and should not block.
	Observe func(Event)

	// ParallelSecondaryPrewriteLimit bounds concurrent shard prewrites per
	// two-phase Apply. Zero uses the default limit (8). Values of 1 (or
	// negative) retain serial prewrites. Values above eight are capped at eight.
	ParallelSecondaryPrewriteLimit int

	// DisableCachedPrimaryFinishRoute forces a fresh Catalog lookup before
	// FinishPrimary on two-phase commit and coordinator rollback instead of
	// consulting the cached primary owner first.
	DisableCachedPrimaryFinishRoute bool
}

// Client owns route and connection state for one Hitch cluster. It is safe for
// concurrent use.
type Client struct {
	streams          context.Context
	stopStreams      context.CancelFunc
	router           *routing.Router
	coordinator      *kv.Coordinator
	coordinatorID    string
	operationTimeout time.Duration
}

func newStoreRouter(cfg Config, role string) (*routing.Router, string, time.Duration, error) {
	if len(cfg.SeedStores) != 3 {
		return nil, "", 0, errors.New("three Catalog seed Stores are required")
	}
	if cfg.OperationTimeout < 0 {
		return nil, "", 0, errors.New("operation timeout must be nonnegative")
	}
	if cfg.OperationTimeout == 0 {
		cfg.OperationTimeout = defaultOperationTimeout
	}
	credentials, err := prepareCredentials(cfg.Credentials, role)
	if err != nil {
		return nil, "", 0, err
	}
	seeds := make([]*ClusterStoreEndpoint, 0, len(cfg.SeedStores))
	for _, seed := range cfg.SeedStores {
		seeds = append(seeds, &ClusterStoreEndpoint{StoreId: seed.StoreID, Origin: seed.Origin})
	}
	router, err := routing.New(seeds, credentials.storeClient)
	return router, credentials.id, cfg.OperationTimeout, err
}

// NewClient validates configuration and prepares connections on demand.
func NewClient(cfg Config) (*Client, error) {
	router, id, timeout, err := newStoreRouter(cfg, "coordinator")
	if err != nil {
		return nil, err
	}
	coordinator := kv.New(router, id)
	prewriteLimit := cfg.ParallelSecondaryPrewriteLimit
	if prewriteLimit == 0 {
		prewriteLimit = defaultParallelSecondaryPrewriteLimit
	}
	coordinator.SetParallelSecondaryPrewriteLimit(prewriteLimit)
	coordinator.SetCachedPrimaryFinishRoute(!cfg.DisableCachedPrimaryFinishRoute)
	if cfg.Observe != nil {
		configureObservers(router, coordinator, cfg.Observe)
	}
	streams, stopStreams := context.WithCancel(context.Background())
	return &Client{streams: streams, stopStreams: stopStreams,
		router: router, coordinator: coordinator, coordinatorID: id,
		operationTimeout: timeout,
	}, nil
}

// ActiveProtocolVersion returns the highest cluster active_protocol_version
// observed by this client on catalog route lookups, or 0 before any lookup.
func (c *Client) ActiveProtocolVersion() uint32 {
	if c == nil || c.router == nil {
		return 0
	}
	return c.router.ActiveProtocolVersion()
}

// DefaultKeyspace is the conventional default Keyspace name.
const DefaultKeyspace = "default"

// ValidKeyspace reports whether name satisfies Hitch's canonical Keyspace
// identifier grammar ^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$.
func ValidKeyspace(name string) bool {
	return kv.ValidKeyspace(name)
}

// Keyspace binds a validated Keyspace name for future requests.
func (c *Client) Keyspace(name string) (*Keyspace, error) {
	if c == nil || c.router == nil {
		return nil, invalidRequest("a configured Hitch client is required")
	}
	if !kv.ValidKeyspace(name) {
		return nil, invalidRequest("Keyspace name must match ^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$")
	}
	return &Keyspace{client: c, name: name}, nil
}

// Ping verifies connectivity to the Catalog with a fresh route lookup.
func (c *Client) Ping(ctx context.Context) error {
	if c == nil || c.router == nil {
		return invalidRequest("a configured Hitch client is required")
	}
	ctx, cancel := context.WithTimeout(ctx, c.operationTimeout)
	defer cancel()
	_, err := c.router.Refresh(ctx, kv.MinPhysicalPosition)
	return err
}

// UpdateCredentials installs a new certificate and trust roots for subsequent
// Store RPCs. The authenticated coordinator ID must stay the same.
func (c *Client) UpdateCredentials(cfg Credentials) error {
	if c == nil || c.router == nil {
		return invalidRequest("a configured Hitch client is required")
	}
	credentials, err := prepareCredentials(cfg, "coordinator")
	if err != nil {
		return err
	}
	if credentials.id != c.coordinatorID {
		return errors.New("replacement credentials must retain the coordinator ID")
	}
	return c.router.ReplaceClientFactory(credentials.storeClient)
}

// CloseIdleConnections closes idle Store connections. The client remains usable.
func (c *Client) CloseIdleConnections() {
	if c != nil && c.router != nil {
		c.router.DrainIdleConnections()
	}
}

// Close retires the client, drains background secondary lock pushes, and
// releases its idle connections.
func (c *Client) Close() {
	if c == nil {
		return
	}
	if c.stopStreams != nil {
		c.stopStreams()
	}
	if c.coordinator != nil {
		c.coordinator.Close()
	}
	if c.router != nil {
		c.router.Close()
	}
}
