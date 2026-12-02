// Package identity authenticates Gateway clients and Store peers over mTLS.
package identity

import (
	"bytes"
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
	CertFile            string
	KeyFile             string
	CAFile              string
	CoordinatorCertFile string
	CoordinatorKeyFile  string
}

type Credentials struct {
	files     Files
	gatewayID string
	config    sdk.Config
	rotation  sync.Mutex
	active    atomic.Pointer[credentialSet]
}

type credentialSet struct {
	certificate tls.Certificate
	roots       *x509.CertPool
	client      *sdk.Client
	generation  [sha256.Size]byte
}

func Load(files Files, gatewayID string, config sdk.Config) (*Credentials, error) {
	credentials := &Credentials{files: files, gatewayID: gatewayID, config: config}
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
	coordinator, err := loadCertificate(c.files.CoordinatorCertFile, c.files.CoordinatorKeyFile, roots, "coordinator", c.gatewayID, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	config := c.config
	config.Credentials = sdk.Credentials{Certificate: coordinator, RootCAs: roots}
	client, err := sdk.NewClient(config)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
	}
	return &credentialSet{
		certificate: server, roots: roots, client: client,
		generation: credentialGeneration(server.Certificate, coordinator.Certificate, anchors),
	}, nil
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

func credentialGeneration(serverChain, coordinatorChain, anchors [][]byte) [sha256.Size]byte {
	digest := sha256.New()
	digest.Write([]byte("hitch-gateway-credentials-v1\x00"))
	hashCertificateList(digest, serverChain)
	hashCertificateList(digest, coordinatorChain)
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
	if active.generation == desired {
		return active.generation, nil
	}
	candidate, err := c.loadSet()
	if err != nil {
		return active.generation, err
	}
	if candidate.generation != desired {
		candidate.client.Close()
		return active.generation, ErrGenerationMismatch
	}
	c.active.Store(candidate)
	// Requests that already acquired the previous client keep their transaction identity and connections.
	active.client.CloseIdleConnections()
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
			return c.active.Load().serverTLS(), nil
		},
	}
}

func (c *Credentials) Client() *sdk.Client {
	return c.active.Load().client
}

func (c *Credentials) Close() {
	c.rotation.Lock()
	defer c.rotation.Unlock()
	c.Client().Close()
}

func IsClient(state *tls.ConnectionState) bool {
	role, _, err := peerIdentity(state)
	return err == nil && role == "client"
}

func IsOperator(state *tls.ConnectionState) bool {
	role, _, err := peerIdentity(state)
	return err == nil && role == "operator"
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
