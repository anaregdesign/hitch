// Package identity authenticates Gateway clients and Store peers over mTLS.
package identity

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
)

type Files struct {
	CertFile string
	KeyFile  string
	CAFile   string
}

type Credentials struct {
	certificate tls.Certificate
	roots       *x509.CertPool
}

func Load(files Files, gatewayID string) (*Credentials, error) {
	certificate, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load Gateway key pair: %w", err)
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

	trust, err := os.ReadFile(files.CAFile)
	if err != nil {
		return nil, fmt.Errorf("load cluster CA file: %w", err)
	}
	roots, err := loadTrustBundle(trust)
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
	return &Credentials{certificate: certificate, roots: roots}, nil
}

func loadTrustBundle(trust []byte) (*x509.CertPool, error) {
	roots := x509.NewCertPool()
	trust = bytes.TrimSpace(trust)
	if len(trust) == 0 {
		return nil, errors.New("cluster CA file has no PEM certificates")
	}
	for len(trust) > 0 {
		block, rest := pem.Decode(trust)
		if block == nil || !bytes.HasPrefix(trust, []byte("-----BEGIN CERTIFICATE-----")) ||
			block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, errors.New("cluster CA file must contain PEM certificate blocks")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse cluster CA certificate: %w", err)
		}
		if !cert.BasicConstraintsValid || !cert.IsCA || (cert.KeyUsage != 0 && cert.KeyUsage&x509.KeyUsageCertSign == 0) {
			return nil, errors.New("cluster CA file contains a certificate that cannot sign certificates")
		}
		roots.AddCert(cert)
		trust = bytes.TrimSpace(rest)
	}
	return roots, nil
}

func (c *Credentials) ServerTLS() *tls.Config {
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{c.certificate},
		ClientAuth:             tls.RequireAndVerifyClientCert,
		ClientCAs:              c.roots,
		SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			_, _, err := peerIdentity(&state)
			return err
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
	transport.TLSClientConfig = &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{c.certificate},
		RootCAs:                c.roots,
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
	return &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

func IsClient(state *tls.ConnectionState) bool {
	role, _, err := peerIdentity(state)
	return err == nil && role == "client"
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
