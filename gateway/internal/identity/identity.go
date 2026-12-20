// Package identity authenticates Gateway clients and Store peers over mTLS.
package identity

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"hash"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/anaregdesign/hitch/sdk"
)

var (
	ErrCredentialsUnavailable = errors.New("credential files are unavailable")
	ErrInvalidCredentials     = errors.New("invalid credentials")
	ErrGenerationMismatch     = errors.New("staged credentials have a different generation")
)

type Files struct {
	CertFile       string
	KeyFile        string
	CAFile         string
	SigningKeyFile string
	Principals     []Grant
}

type Credentials struct {
	files      Files
	gatewayID  string
	config     sdk.DirectConfig
	signingKey []byte
	rotation   sync.Mutex
	active     atomic.Pointer[credentialSet]
}

type credentialSet struct {
	certificate tls.Certificate
	roots       *x509.CertPool
	probe       *sdk.Client
	principals  map[peer]*principal
	refs        atomic.Int64
	streams     context.Context
	drain       context.CancelFunc
	anchors     [][]byte
	generation  [sha256.Size]byte
}

func Load(files Files, gatewayID string, config sdk.DirectConfig) (*Credentials, error) {
	grants, err := validateGrants(files.Principals)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
	}
	files.Principals = grants
	key, err := readFile(files.SigningKeyFile)
	if err != nil {
		return nil, err
	}
	if len(key) != 32 || bytes.Equal(key, make([]byte, 32)) {
		return nil, fmt.Errorf("%w: Gateway signing key must contain 32 random bytes", ErrInvalidCredentials)
	}
	credentials := &Credentials{files: files, gatewayID: gatewayID, config: config, signingKey: key}
	active, err := credentials.loadSet()
	if err != nil {
		return nil, err
	}
	credentials.active.Store(active)
	return credentials, nil
}

func (c *Credentials) loadSet() (*credentialSet, error) {
	trustPEM, err := readFile(c.files.CAFile)
	if err != nil {
		return nil, err
	}
	roots, anchors, err := loadTrustBundle(trustPEM)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
	}
	server, err := loadCertificate(c.files.CertFile, c.files.KeyFile, roots, "gateway", c.gatewayID, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return nil, err
	}
	streams, drain := context.WithCancel(context.Background())
	set := &credentialSet{
		streams: streams, drain: drain,
		certificate: server, roots: roots, anchors: anchors,
		principals: make(map[peer]*principal, len(c.files.Principals)),
	}
	// One reference belongs to the active generation. Each in-flight
	// request retains a reference until its handler returns.
	set.refs.Store(1)
	chains := make([][][]byte, 0, len(c.files.Principals))
	for _, g := range c.files.Principals {
		outboundRole := "coordinator"
		if g.Role == "operator" {
			outboundRole = "operator"
		}
		cert, err := loadCertificate(g.CertFile, g.KeyFile, roots, outboundRole, g.ID, x509.ExtKeyUsageClientAuth)
		if err != nil {
			set.retire()
			return nil, err
		}
		cfg := c.config
		cfg.Credentials = sdk.Credentials{Certificate: cert, RootCAs: roots}
		p := &principal{keyspaces: make(map[string]bool, len(g.Keyspaces))}
		for _, name := range g.Keyspaces {
			p.keyspaces[name] = true
		}
		if g.Role == "client" {
			p.client, err = sdk.NewDirectClient(cfg)
			p.signingKey = c.signingKey
			if set.probe == nil {
				set.probe = p.client
			}
		} else {
			p.admin, err = sdk.NewDirectMessagingAdmin(cfg)
		}
		if err != nil {
			set.retire()
			return nil, fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
		}
		set.principals[peer{g.Role, g.ID}] = p
		chains = append(chains, cert.Certificate)
	}
	set.generation = credentialGeneration(server.Certificate, chains, anchors)
	return set, nil
}

func (c *Credentials) acquire() *credentialSet {
	for {
		set := c.active.Load()
		if set == nil {
			return nil
		}
		if n := set.refs.Load(); n > 0 && set.refs.CompareAndSwap(n, n+1) {
			return set
		}
	}
}

// Stop admitting work on an old credential set. Allow bounded unary
// requests to finish, but have subscriptions reconnect under current trust.
func (s *credentialSet) retire() {
	s.drain()
	s.release()
}

func (s *credentialSet) release() {
	if s.refs.Add(-1) == 0 {
		for _, p := range s.principals {
			if p.client != nil {
				p.client.Close()
			}
			if p.admin != nil {
				p.admin.Close()
			}
		}
	}
}

func readFile(name string) ([]byte, error) {
	data, err := os.ReadFile(name)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCredentialsUnavailable, err)
	}
	return data, nil
}

func loadCertificate(certFile, keyFile string, roots *x509.CertPool, expectedRole, expectedID string, usage x509.ExtKeyUsage) (tls.Certificate, error) {
	certPEM, err := readFile(certFile)
	if err != nil {
		return tls.Certificate{}, err
	}
	keyPEM, err := readFile(keyFile)
	if err != nil {
		return tls.Certificate{}, err
	}
	certificate, err := parseCertificate(certPEM, keyPEM, roots, expectedRole, expectedID, usage)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
	}
	return certificate, nil
}

func parseCertificate(certPEM, keyPEM []byte, roots *x509.CertPool, expectedRole, expectedID string, usage x509.ExtKeyUsage) (tls.Certificate, error) {
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, err
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		return tls.Certificate{}, err
	}
	role, id, err := certificateIdentity(leaf)
	if err != nil {
		return tls.Certificate{}, err
	}
	if role != expectedRole || id != expectedID {
		return tls.Certificate{}, fmt.Errorf("certificate identity %s/%s does not match %s/%s", role, id, expectedRole, expectedID)
	}

	intermediates := x509.NewCertPool()
	for _, der := range certificate.Certificate[1:] {
		intermediate, err := x509.ParseCertificate(der)
		if err != nil {
			return tls.Certificate{}, err
		}
		intermediates.AddCert(intermediate)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{usage},
	}); err != nil {
		return tls.Certificate{}, fmt.Errorf("validate %s certificate: %w", expectedRole, err)
	}
	certificate.Leaf = leaf
	return certificate, nil
}

func loadTrustBundle(trust []byte) (*x509.CertPool, [][]byte, error) {
	roots := x509.NewCertPool()
	var anchors [][]byte
	trust = bytes.TrimSpace(trust)
	if len(trust) == 0 {
		return nil, nil, errors.New("cluster CA file has no PEM certificates")
	}
	for len(trust) > 0 {
		block, rest := pem.Decode(trust)
		if block == nil || !bytes.HasPrefix(trust, []byte("-----BEGIN CERTIFICATE-----")) ||
			block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, nil, errors.New("cluster CA file must contain PEM certificate blocks")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, nil, fmt.Errorf("parse cluster CA certificate: %w", err)
		}
		if !cert.BasicConstraintsValid || !cert.IsCA || (cert.KeyUsage != 0 && cert.KeyUsage&x509.KeyUsageCertSign == 0) {
			return nil, nil, errors.New("cluster CA file contains a certificate that cannot sign certificates")
		}
		roots.AddCert(cert)
		anchors = append(anchors, cert.Raw)
		trust = bytes.TrimSpace(rest)
	}
	slices.SortFunc(anchors, bytes.Compare)
	return roots, slices.CompactFunc(anchors, bytes.Equal), nil
}

func credentialGeneration(serverChain [][]byte, chains [][][]byte, anchors [][]byte) [sha256.Size]byte {
	digest := sha256.New()
	digest.Write([]byte("hitch-gateway-credentials-v1\x00"))
	hashCertificateList(digest, serverChain)
	for _, chain := range chains {
		hashCertificateList(digest, chain)
	}
	hashCertificateList(digest, anchors)
	var generation [sha256.Size]byte
	digest.Sum(generation[:0])
	return generation
}

func hashCertificateList(digest hash.Hash, certificates [][]byte) {
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(certificates)))
	digest.Write(header[:])
	for _, cert := range certificates {
		binary.BigEndian.PutUint32(header[:], uint32(len(cert)))
		digest.Write(header[:])
		digest.Write(cert)
	}
}

func (c *Credentials) Rotate(desired [sha256.Size]byte) ([sha256.Size]byte, error) {
	c.rotation.Lock()
	defer c.rotation.Unlock()
	active := c.active.Load()
	if active == nil {
		return [sha256.Size]byte{}, ErrCredentialsUnavailable
	}
	if active.generation == desired {
		return active.generation, nil
	}
	candidate, err := c.loadSet()
	if err != nil {
		return active.generation, err
	}
	if candidate.generation != desired {
		candidate.retire()
		return active.generation, ErrGenerationMismatch
	}
	c.active.Store(candidate)
	// Requests that already acquired the previous client keep their transaction identity and connections.
	active.retire()
	return desired, nil
}

func (s *credentialSet) serverTLS() *tls.Config {
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{s.certificate},
		ClientAuth:             tls.RequireAndVerifyClientCert,
		ClientCAs:              s.roots,
		NextProtos:             []string{"h2", "http/1.1"},
		SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			_, _, err := peerIdentity(&state)
			return err
		},
	}
}

func (c *Credentials) ServerTLS() *tls.Config {
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		NextProtos:             []string{"h2", "http/1.1"},
		SessionTicketsDisabled: true,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			set := c.active.Load()
			if set == nil {
				return nil, ErrCredentialsUnavailable
			}
			return set.serverTLS(), nil
		},
	}
}

func (c *Credentials) Ping(ctx context.Context) error {
	set := c.acquire()
	if set == nil {
		return ErrCredentialsUnavailable
	}
	defer set.release()
	return set.probe.Ping(ctx)
}

func (c *Credentials) Close() {
	c.rotation.Lock()
	defer c.rotation.Unlock()
	if active := c.active.Swap(nil); active != nil {
		active.retire()
	}
}

func (c *Credentials) IsOperator(state *tls.ConnectionState) bool {
	role, _, err := peerIdentity(state)
	active := c.active.Load()
	return err == nil && role == "operator" && active != nil && !active.validUntil(state).IsZero()
}

func peerIdentity(state *tls.ConnectionState) (role, id string, err error) {
	if state == nil || len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return "", "", errors.New("Hitch peer requires a verified TLS certificate")
	}
	return certificateIdentity(state.VerifiedChains[0][0])
}

func certificateIdentity(cert *x509.Certificate) (role, id string, err error) {
	if cert == nil || cert.IsCA {
		return "", "", errors.New("Hitch identity requires a leaf certificate")
	}
	for _, uri := range cert.URIs {
		if uri.Scheme != "hitch" {
			continue
		}
		if role != "" {
			return "", "", errors.New("certificate has multiple Hitch identity SANs")
		}
		if len(uri.Path) < 2 || uri.Path[0] != '/' {
			return "", "", errors.New("certificate has an invalid Hitch identity SAN")
		}
		role, id = uri.Host, uri.Path[1:]
		if !validIdentity(role, id) || uri.String() != "hitch://"+role+"/"+id {
			return "", "", errors.New("certificate has an invalid Hitch identity SAN")
		}
	}
	if role == "" {
		return "", "", errors.New("certificate has no Hitch identity URI SAN")
	}
	return role, id, nil
}

func validIdentity(role, id string) bool {
	switch role {
	case "store":
		number, err := strconv.ParseUint(id, 10, 64)
		return err == nil && number != 0 && id == strconv.FormatUint(number, 10)
	case "gateway", "coordinator", "operator", "client":
		return ValidName(id)
	default:
		return false
	}
}

func ValidName(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := range len(id) {
		char := id[i]
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
		case i > 0 && (char == '.' || char == '-' || char == '_'):
		default:
			return false
		}
	}
	return true
}
