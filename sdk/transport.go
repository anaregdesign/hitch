package sdk

import (
	"bytes"
	"context"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
)

type storeCredentials struct {
	connections *connectionSet
	id          string
	certificate tls.Certificate
	roots       *x509.CertPool
}

func prepareCredentials(cfg Credentials, role string, connections *connectionSet) (*storeCredentials, error) {
	cert := cfg.Certificate
	if len(cert.Certificate) == 0 || cert.PrivateKey == nil || cfg.RootCAs == nil {
		return nil, errors.New(role + " certificate, private key, and trust roots are required")
	}
	chain := make([][]byte, len(cert.Certificate))
	for i, der := range cert.Certificate {
		chain[i] = bytes.Clone(der)
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return nil, err
	}
	id, ok := hitchIdentity(leaf, role)
	if !ok {
		return nil, errors.New(role + " certificate requires one valid Hitch " + role + " URI SAN")
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return nil, errors.New(role + " certificate is outside its validity period")
	}
	if (len(leaf.ExtKeyUsage) != 0 || len(leaf.UnknownExtKeyUsage) != 0) &&
		!slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageClientAuth) &&
		!slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return nil, errors.New(role + " certificate must support client authentication")
	}
	signer, ok := cert.PrivateKey.(crypto.Signer)
	if !ok {
		return nil, errors.New(role + " private key must implement crypto.Signer")
	}
	key, err := x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil || !bytes.Equal(key, leaf.RawSubjectPublicKeyInfo) {
		return nil, errors.New(role + " private key does not match the certificate")
	}
	return &storeCredentials{
		connections: connections, id: id, roots: cfg.RootCAs.Clone(),
		certificate: tls.Certificate{Certificate: chain, PrivateKey: signer, Leaf: leaf},
	}, nil
}

func (c *storeCredentials) storeClient(storeID uint64, _ string) (*http.Client, error) {
	expected := strconv.FormatUint(storeID, 10)
	tlsConfig := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		RootCAs:      c.roots,
		Certificates: []tls.Certificate{c.certificate},
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
				return errors.New("Store certificate chain was not verified")
			}
			if id, ok := hitchIdentity(state.VerifiedChains[0][0], "store"); !ok || id != expected {
				return errors.New("Store certificate identity does not match Store " + expected)
			}
			return nil
		},
	}
	return &http.Client{Transport: storeTransport{c.newTransport(tlsConfig)}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}
func (c *storeCredentials) newTransport(tlsConfig *tls.Config) *http.Transport {
	return &http.Transport{
		DialContext:         c.connections.dial,
		TLSClientConfig:     tlsConfig,
		ForceAttemptHTTP2:   true,
		ReadBufferSize:      64 << 10,
		WriteBufferSize:     64 << 10,
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: defaultOperationTimeout,
		HTTP2: &http.HTTP2Config{
			SendPingTimeout:               20 * time.Second,
			PingTimeout:                   10 * time.Second,
			MaxReadFrameSize:              64 << 10,
			MaxReceiveBufferPerConnection: 3 << 20,
			MaxReceiveBufferPerStream:     1 << 20,
		},
	}
}

type storeTransport struct{ *http.Transport }

func (t storeTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	switch request.URL.Path {
	case clusterv1connect.StoreKVServiceApplyProcedure,
		clusterv1connect.MessagingServiceControlProcedure,
		clusterv1connect.MessagingServiceAckProcedure,
		clusterv1connect.MessagingServiceNackProcedure,
		clusterv1connect.TransactionServicePrewriteProcedure,
		clusterv1connect.TransactionServiceFinishPrimaryProcedure,
		clusterv1connect.TransactionServiceResolveLocksProcedure,
		clusterv1connect.PlacementServiceAllocateTimestampProcedure:
		// The SDK controls retries of mutations that may already have taken effect.
		request = request.Clone(request.Context())
		request.GetBody = nil
		request.Header.Del("Idempotency-Key")
		request.Header.Del("X-Idempotency-Key")
	}
	return t.Transport.RoundTrip(request)
}

func hitchIdentity(cert *x509.Certificate, role string) (string, bool) {
	if cert == nil || cert.IsCA {
		return "", false
	}
	var id string
	for _, uri := range cert.URIs {
		if uri.Scheme != "hitch" {
			continue
		}
		if id != "" || uri.Host != role || len(uri.Path) < 2 || uri.Path[0] != '/' {
			return "", false
		}
		id = uri.Path[1:]
		if !instanceID(id) || uri.String() != "hitch://"+role+"/"+id {
			return "", false
		}
	}
	return id, id != ""
}

func instanceID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := range len(id) {
		switch c := id[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case i > 0 && (c == '-' || c == '_' || c == '.'):
		default:
			return false
		}
	}
	return true
}

// CloseIdleConnections cannot close an HTTP/2 socket while a stream is
// canceling. Own sockets across all routes and credential generations until
// their transport retires them or the entire client shuts down.
type connectionSet struct {
	mu     sync.Mutex
	closed bool
	live   map[*clientConn]struct{}
}

type clientConn struct {
	net.Conn
	owner *connectionSet
}

func (s *connectionSet) dial(ctx context.Context, network, address string) (net.Conn, error) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return nil, net.ErrClosed
	}
	d := net.Dialer{Timeout: defaultOperationTimeout}
	conn, err := d.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	c := &clientConn{Conn: conn, owner: s}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return nil, net.ErrClosed
	}
	if s.live == nil {
		s.live = make(map[*clientConn]struct{})
	}
	s.live[c] = struct{}{}
	s.mu.Unlock()
	return c, nil
}

func (c *clientConn) Close() error {
	c.owner.mu.Lock()
	delete(c.owner.live, c)
	c.owner.mu.Unlock()
	return c.Conn.Close()
}

func (s *connectionSet) close() {
	s.mu.Lock()
	s.closed = true
	live := s.live
	s.live = nil
	s.mu.Unlock()
	for c := range live {
		_ = c.Conn.Close()
	}
}
