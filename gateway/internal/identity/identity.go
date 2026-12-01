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
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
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

type Credentials struct {
	files     Files
	gatewayID string
	rotation  sync.Mutex
	active    atomic.Pointer[credentialSet]
}

type credentialSet struct {
	certificate tls.Certificate
	roots       *x509.CertPool
	generation  [sha256.Size]byte
}

func Load(files Files, gatewayID string) (*Credentials, error) {
	active, err := loadSet(files, gatewayID)
	if err != nil {
		return nil, err
	}
	credentials := &Credentials{files: files, gatewayID: gatewayID}
	credentials.active.Store(active)
	return credentials, nil
}

func loadSet(files Files, gatewayID string) (*credentialSet, error) {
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
	candidate, err := parseSet(certPEM, keyPEM, trustPEM, gatewayID)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
	}
	return candidate, nil
}

func readFile(name string) ([]byte, error) {
	data, err := os.ReadFile(name)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCredentialsUnavailable, err)
	}
	return data, nil
}

func parseSet(certPEM, keyPEM, trustPEM []byte, gatewayID string) (*credentialSet, error) {
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		return nil, err
	}
	role, id, err := certificateIdentity(leaf)
	if err != nil {
		return nil, err
	}
	if role != "gateway" || id != gatewayID {
		return nil, fmt.Errorf("certificate identity %s/%s does not match Gateway %s", role, id, gatewayID)
	}

	roots, anchors, err := loadTrustBundle(trustPEM)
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
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth} {
		_, err := leaf.Verify(x509.VerifyOptions{
			Roots: roots, Intermediates: intermediates,
			KeyUsages: []x509.ExtKeyUsage{usage},
		})
		if err != nil {
			return nil, fmt.Errorf("validate Gateway certificate: %w", err)
		}
	}
	certificate.Leaf = leaf
	return &credentialSet{
		certificate: certificate, roots: roots,
		generation: credentialGeneration(certificate.Certificate, anchors),
	}, nil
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

func (c *Credentials) Rotate(desired [sha256.Size]byte) (active [sha256.Size]byte, changed bool, err error) {
	c.rotation.Lock()
	defer c.rotation.Unlock()
	active = c.active.Load().generation
	if active == desired {
		return active, false, nil
	}
	candidate, err := loadSet(c.files, c.gatewayID)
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

func (c *Credentials) StoreClient(storeID uint64, origin string) (*http.Client, error) {
	parsed, err := url.Parse(origin)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil {
		return nil, errors.New("Store endpoint requires an HTTPS origin")
	}
	if storeID == 0 {
		return nil, errors.New("Store endpoint requires a nonzero Store ID")
	}
	expected := strconv.FormatUint(storeID, 10)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialTLSContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		active := c.active.Load()
		config := &tls.Config{
			MinVersion:             tls.VersionTLS13,
			Certificates:           []tls.Certificate{active.certificate},
			RootCAs:                active.roots,
			NextProtos:             []string{"h2", "http/1.1"},
			SessionTicketsDisabled: true,
			VerifyConnection: func(state tls.ConnectionState) error {
				role, id, err := peerIdentity(&state)
				if err != nil {
					return err
				}
				if role != "store" || id != expected {
					return fmt.Errorf("TLS peer identity %s/%s does not match Store %s", role, id, expected)
				}
				return nil
			},
		}
		dialer := &tls.Dialer{Config: config}
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return dialer.DialContext(ctx, network, address)
	}
	return &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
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
	case "gateway", "operator", "client":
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
