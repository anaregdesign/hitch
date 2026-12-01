package sdk

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"

	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
)

func clientTLS(certificate tls.Certificate, roots *x509.CertPool) (*tls.Config, error) {
	if len(certificate.Certificate) == 0 || certificate.PrivateKey == nil || roots == nil {
		return nil, errors.New("client certificate, private key, and Gateway trust roots are required")
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil || !hitchRole(leaf, "client") {
		return nil, errors.New("client certificate requires one valid Hitch client URI SAN")
	}
	certificates := make([][]byte, len(certificate.Certificate))
	for i, cert := range certificate.Certificate {
		certificates[i] = bytes.Clone(cert)
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    roots.Clone(),
		Certificates: []tls.Certificate{{
			Certificate: certificates,
			PrivateKey:  certificate.PrivateKey,
			Leaf:        leaf,
		}},
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 ||
				!hitchRole(state.VerifiedChains[0][0], "gateway") {
				return errors.New("peer certificate requires one valid Hitch Gateway URI SAN")
			}
			return nil
		},
	}, nil
}

func hitchRole(cert *x509.Certificate, role string) bool {
	if cert == nil || cert.IsCA {
		return false
	}
	found := false
	for _, uri := range cert.URIs {
		if uri.Scheme != "hitch" {
			continue
		}
		if found || uri.Host != role || len(uri.Path) < 2 || uri.Path[0] != '/' {
			return false
		}
		id := uri.Path[1:]
		if !instanceID(id) || uri.String() != "hitch://"+role+"/"+id {
			return false
		}
		found = true
	}
	return found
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

type gatewayTransport struct{ *http.Transport }

func (t gatewayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path == kvv1connect.KVServiceApplyProcedure {
		req = req.Clone(req.Context())
		// Connect supplies GetBody for unary calls. Remove it so net/http
		// cannot replay the Apply body on a reused connection or stream.
		req.GetBody = nil
		req.Header.Del("Idempotency-Key")
		req.Header.Del("X-Idempotency-Key")
	}
	return t.Transport.RoundTrip(req)
}
