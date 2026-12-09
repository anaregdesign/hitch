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
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrCredentialsUnavailable = errors.New("credential files are unavailable")
	ErrInvalidCredentials     = errors.New("invalid credentials")
	ErrGenerationMismatch     = errors.New("staged credentials have a different generation")
)

type Files struct {
	CertFile string
	KeyFile  string
	CAFile   string
}

// Credentials atomically publishes validated certificate and trust sets.
type Credentials struct {
	files    Files
	expected Identity
	rotation sync.Mutex
	active   atomic.Pointer[credentialSet]
}

type credentialSet struct {
	certificate tls.Certificate
	roots       *x509.CertPool
	generation  [sha256.Size]byte
}

func Load(files Files, expected Identity) (*Credentials, error) {
	active, err := loadSet(files, expected)
	if err != nil {
		return nil, err
	}
	credentials := &Credentials{files: files, expected: expected}
	credentials.active.Store(active)
	return credentials, nil
}

func loadSet(files Files, expected Identity) (*credentialSet, error) {
	certPEM, err := readFile(files.CertFile)
	if err != nil {
		return nil, err
	}
	keyPEM, err := readFile(files.KeyFile)
	if err != nil {
		return nil, err
	}
	trustPEM, err := readFile(files.CAFile)
	if err != nil {
		return nil, err
	}
	credentials, err := parseSet(certPEM, keyPEM, trustPEM, expected)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
	}
	return credentials, nil
}

func readFile(name string) ([]byte, error) {
	data, err := os.ReadFile(name)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCredentialsUnavailable, err)
	}
	return data, nil
}

func parseSet(certPEM, keyPEM, trustPEM []byte, expected Identity) (*credentialSet, error) {
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		return nil, err
	}
	actual, err := certificateIdentity(leaf)
	if err != nil {
		return nil, err
	}
	if actual != expected {
		return nil, fmt.Errorf("certificate identity %s does not match %s", actual, expected)
	}
	roots, anchors, err := parseTrustBundle(trustPEM)
	if err != nil {
		return nil, err
	}
	intermediates := x509.NewCertPool()
	for _, der := range certificate.Certificate[1:] {
		intermediate, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, err
		}
		intermediates.AddCert(intermediate)
	}
	usages := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if actual.Role == StoreRole || actual.Role == GatewayRole {
		usages = append(usages, x509.ExtKeyUsageServerAuth)
	}
	for _, usage := range usages {
		_, err := leaf.Verify(x509.VerifyOptions{
			Roots:         roots,
			Intermediates: intermediates,
			KeyUsages:     []x509.ExtKeyUsage{usage},
		})
		if err != nil {
			return nil, err
		}
	}
	certificate.Leaf = leaf
	return &credentialSet{
		certificate: certificate,
		roots:       roots,
		generation:  credentialGeneration(certificate.Certificate, anchors),
	}, nil
}

func parseTrustBundle(data []byte) (*x509.CertPool, [][]byte, error) {
	roots := x509.NewCertPool()
	var anchors [][]byte
	for data = bytes.TrimSpace(data); len(data) > 0; data = bytes.TrimSpace(data) {
		block, rest := pem.Decode(data)
		if !bytes.HasPrefix(data, []byte("-----BEGIN CERTIFICATE-----")) || block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, nil, errors.New("trust bundle must contain PEM certificate blocks")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, nil, fmt.Errorf("trust bundle: %w", err)
		}
		if !cert.BasicConstraintsValid || !cert.IsCA || (cert.KeyUsage != 0 && cert.KeyUsage&x509.KeyUsageCertSign == 0) {
			return nil, nil, errors.New("trust bundle contains a certificate that cannot sign certificates")
		}
		roots.AddCert(cert)
		anchors = append(anchors, cert.Raw)
		data = rest
	}
	if len(anchors) == 0 {
		return nil, nil, errors.New("trust bundle has no certificates")
	}
	slices.SortFunc(anchors, bytes.Compare)
	return roots, slices.CompactFunc(anchors, bytes.Equal), nil
}

func credentialGeneration(chain, anchors [][]byte) [sha256.Size]byte {
	digest := sha256.New()
	digest.Write([]byte("hitch-credentials-v1\x00"))
	hashCertificateList(digest, chain)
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

func (c *Credentials) Generation() [sha256.Size]byte {
	return c.active.Load().generation
}

func (c *Credentials) Rotate(desired [sha256.Size]byte) (active [sha256.Size]byte, changed bool, err error) {
	c.rotation.Lock()
	defer c.rotation.Unlock()
	active = c.Generation()
	if active == desired {
		return active, false, nil
	}
	candidate, err := loadSet(c.files, c.expected)
	if err != nil {
		return active, false, err
	}
	if candidate.generation != desired {
		return active, false, ErrGenerationMismatch
	}
	c.active.Store(candidate)
	return desired, true, nil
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
			_, err := Peer(&state)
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

// ClientTLS verifies the endpoint hostname as well as the exact Hitch identity.
func (c *Credentials) ClientTLS(expected Identity) *tls.Config {
	active := c.active.Load()
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{active.certificate},
		RootCAs:                active.roots,
		SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			actual, err := Peer(&state)
			if err != nil {
				return err
			}
			if actual != expected {
				return fmt.Errorf("TLS peer identity %s does not match %s", actual, expected)
			}
			return nil
		},
	}
}

// ClientTransport captures the active credentials for each new connection.
func (c *Credentials) ClientTransport(expected Identity) *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.ReadBufferSize = 64 << 10
	transport.WriteBufferSize = 64 << 10
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 16
	transport.HTTP2 = &http.HTTP2Config{
		MaxReadFrameSize:              64 << 10,
		MaxReceiveBufferPerConnection: 3 << 20,
		MaxReceiveBufferPerStream:     1 << 20,
	}
	transport.DialTLSContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		config := c.ClientTLS(expected)
		config.NextProtos = []string{"h2", "http/1.1"}
		dialer := &tls.Dialer{Config: config}
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return dialer.DialContext(ctx, network, address)
	}
	return transport
}
