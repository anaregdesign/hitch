// Package sdk provides a Go client for Hitch's public key-value service.
package sdk

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
)

const (
	messageLimit          = 4 << 20
	defaultAttemptTimeout = 5 * time.Second
)

// Config selects Gateway HTTPS origins and client mTLS credentials.
type Config struct {
	Origins     []string
	Certificate tls.Certificate
	RootCAs     *x509.CertPool

	// AttemptTimeout bounds one attempt at a Gateway. Zero uses five seconds.
	// A caller's earlier context deadline takes precedence.
	AttemptTimeout time.Duration
}

// Client owns the connections to a set of Gateways. It is safe for concurrent use.
type Client struct {
	endpoints      []kvv1connect.KVServiceClient
	transport      *http.Transport
	attemptTimeout time.Duration
	preferred      atomic.Uint64
}

// NewClient validates configuration and prepares connections on demand.
func NewClient(cfg Config) (*Client, error) {
	if len(cfg.Origins) == 0 {
		return nil, errors.New("at least one Gateway origin is required")
	}
	if cfg.AttemptTimeout < 0 {
		return nil, errors.New("Gateway attempt timeout must be nonnegative")
	}
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = defaultAttemptTimeout
	}
	tlsConfig, err := clientTLS(cfg.Certificate, cfg.RootCAs)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{
		TLSClientConfig:     tlsConfig,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: cfg.AttemptTimeout,
	}
	httpClient := &http.Client{
		Transport: gatewayTransport{transport},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	opts := []connect.ClientOption{connect.WithReadMaxBytes(messageLimit), connect.WithSendMaxBytes(messageLimit)}
	client := &Client{transport: transport, attemptTimeout: cfg.AttemptTimeout}
	seen := make(map[string]struct{}, len(cfg.Origins))
	for _, address := range cfg.Origins {
		origin, err := gatewayOrigin(address)
		if err != nil {
			return nil, err
		}
		if _, exists := seen[origin]; exists {
			return nil, fmt.Errorf("duplicate Gateway origin %s", origin)
		}
		seen[origin] = struct{}{}
		client.endpoints = append(client.endpoints, kvv1connect.NewKVServiceClient(httpClient, origin, opts...))
	}
	return client, nil
}

func gatewayOrigin(address string) (string, error) {
	parsed, err := url.Parse(address)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.RawPath != "" ||
		(parsed.Path != "" && parsed.Path != "/") {
		return "", errors.New("Gateway origin must be an HTTPS origin without a path, credentials, query, or fragment")
	}
	return "https://" + strings.ToLower(parsed.Host), nil
}

// Keyspace binds a nonzero Keyspace ID for future requests.
func (c *Client) Keyspace(id uint32) (*Keyspace, error) {
	if c == nil || len(c.endpoints) == 0 {
		return nil, invalidRequest("a configured Gateway client is required")
	}
	if id == 0 {
		return nil, invalidRequest("Keyspace ID must be nonzero")
	}
	return &Keyspace{client: c, id: id}, nil
}

// CloseIdleConnections closes connections that are not serving requests. The
// client remains usable.
func (c *Client) CloseIdleConnections() {
	if c != nil && c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}
