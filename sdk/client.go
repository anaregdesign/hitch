// Package sdk provides a common Keyspace API over Direct and Gateway connections.
package sdk

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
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

// Credentials authenticates the caller and verifies peer certificates.
type Credentials struct {
	Certificate tls.Certificate
	RootCAs     *x509.CertPool
}

// DirectConfig selects the Catalog voters and mTLS identity. NewDirectClient requires a
// coordinator certificate and NewDirectMessagingAdmin requires an operator certificate.
type DirectConfig struct {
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
	backend          backend
	operationTimeout time.Duration
}

type backend interface {
	Get(context.Context, *GetRequest) (*GetResponse, error)
	BatchGet(context.Context, *BatchGetRequest) (*BatchGetResponse, error)
	Scan(context.Context, *ScanRequest) (*ScanResponse, error)
	GetRaw(context.Context, *GetRequest) (*kv.RawBuffer, error)
	BatchGetRaw(context.Context, *BatchGetRequest) (*kv.RawBuffer, error)
	ScanRaw(context.Context, *ScanRequest) (*kv.RawBuffer, error)
	BatchGetKeys(context.Context, string, [][]byte) ([]*BatchGetResult, error)
	Apply(context.Context, *ApplyRequest) (*ApplyResponse, error)
	ApplySingleShard(context.Context, *ApplyRequest) (*ApplyResponse, error)
	ApplyMutations(context.Context, string, []*Mutation) ([]kv.MutationBatch, error)
	PrepareApply(context.Context, *ApplyRequest) (*ApplyRequest, error)
	LookupApply(context.Context, *ApplyRequest) (*ApplyResponse, error)
	openSnapshot(context.Context, string, time.Duration) (snapshotReader, time.Duration, error)
	messagingBackend
	Ping(context.Context) error
	UpdateCredentials(Credentials) error
	CloseIdleConnections()
	Close()
}

type directBackend struct {
	connections connectionSet
	*kv.Coordinator
	router        *routing.Router
	coordinatorID string
}

func newClient(b backend, timeout time.Duration) *Client {
	streams, cancel := context.WithCancel(context.Background())
	return &Client{streams: streams, stopStreams: cancel, backend: b, operationTimeout: timeout}
}

func newDirectBackend(cfg DirectConfig, role string) (*directBackend, time.Duration, error) {
	if len(cfg.SeedStores) != 3 {
		return nil, 0, errors.New("three Catalog seed Stores are required")
	}
	if cfg.OperationTimeout < 0 {
		return nil, 0, errors.New("operation timeout must be nonnegative")
	}
	if cfg.OperationTimeout == 0 {
		cfg.OperationTimeout = defaultOperationTimeout
	}
	b := &directBackend{}
	credentials, err := prepareCredentials(cfg.Credentials, role, &b.connections)
	if err != nil {
		return nil, 0, err
	}
	seeds := make([]*cluster.StoreEndpoint, 0, len(cfg.SeedStores))
	for _, seed := range cfg.SeedStores {
		seeds = append(seeds, &cluster.StoreEndpoint{StoreId: seed.StoreID, Origin: seed.Origin})
	}
	b.router, err = routing.New(seeds, credentials.storeClient)
	if err != nil {
		return nil, 0, err
	}
	b.coordinatorID = credentials.id
	return b, cfg.OperationTimeout, nil
}

// NewDirectClient validates configuration and prepares connections on demand.
func NewDirectClient(cfg DirectConfig) (*Client, error) {
	b, timeout, err := newDirectBackend(cfg, "coordinator")
	if err != nil {
		return nil, err
	}
	coordinator := kv.New(b.router, b.coordinatorID)
	prewriteLimit := cfg.ParallelSecondaryPrewriteLimit
	if prewriteLimit == 0 {
		prewriteLimit = defaultParallelSecondaryPrewriteLimit
	}
	coordinator.SetParallelSecondaryPrewriteLimit(prewriteLimit)
	coordinator.SetCachedPrimaryFinishRoute(!cfg.DisableCachedPrimaryFinishRoute)
	if cfg.Observe != nil {
		configureObservers(b.router, coordinator, cfg.Observe)
	}
	b.Coordinator = coordinator
	return newClient(b, timeout), nil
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
	if c == nil || c.backend == nil {
		return nil, invalidRequest("a configured Hitch client is required")
	}
	if !kv.ValidKeyspace(name) {
		return nil, invalidRequest("Keyspace name must match ^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$")
	}
	return &Keyspace{client: c, name: name}, nil
}

// Ping checks reachability through the configured connection to the Catalog.
func (c *Client) Ping(ctx context.Context) error {
	if c == nil || c.backend == nil {
		return invalidRequest("a configured Hitch client is required")
	}
	ctx, cancel := context.WithTimeout(ctx, c.operationTimeout)
	defer cancel()
	return normalizeError(c.backend.Ping(ctx))
}

func (b *directBackend) Ping(ctx context.Context) error {
	_, err := b.router.Refresh(ctx, kv.MinPhysicalPosition)
	return err
}

// UpdateCredentials changes the certificate and roots for new connections.
// Rotation must keep the authenticated identity.
func (c *Client) UpdateCredentials(cfg Credentials) error {
	if c == nil || c.backend == nil || c.streams.Err() != nil {
		return invalidRequest("an open Hitch client is required")
	}
	return c.backend.UpdateCredentials(cfg)
}

func (c *directBackend) UpdateCredentials(cfg Credentials) error {
	credentials, err := prepareCredentials(cfg, "coordinator", &c.connections)
	if err != nil {
		return err
	}
	if credentials.id != c.coordinatorID {
		return errors.New("replacement credentials must retain the coordinator ID")
	}
	return c.router.ReplaceClientFactory(credentials.storeClient)
}

// CloseIdleConnections releases pooled idle connections without closing the client.
func (c *Client) CloseIdleConnections() {
	if c != nil && c.backend != nil {
		c.backend.CloseIdleConnections()
	}
}

func (b *directBackend) CloseIdleConnections() { b.router.DrainIdleConnections() }

// Close interrupts subscriptions, drains coordinator work and closes transports.
func (c *Client) Close() {
	if c == nil || c.backend == nil {
		return
	}
	c.stopStreams()
	c.backend.Close()
}

func (b *directBackend) Close() {
	b.Coordinator.Close()
	b.router.Close()
	b.connections.close()
}
