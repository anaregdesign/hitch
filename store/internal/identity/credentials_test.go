package identity

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestMutualTLSBindsBothStoreIdentities(t *testing.T) {
	pki := newIssuer(t)
	source := pki.credential(t, Store(1), 2)
	destination := pki.credential(t, Store(2), 3)

	listener := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := Peer(r.TLS)
		if err != nil || peer != Store(1) {
			t.Errorf("authenticated source = %v, %v", peer, err)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	listener.TLS = destination.ServerTLS()
	listener.StartTLS()
	t.Cleanup(listener.Close)

	connect := func(expected Identity) (*http.Response, error) {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		t.Cleanup(transport.CloseIdleConnections)
		transport.TLSClientConfig = source.ClientTLS(expected)
		client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
		return client.Get(listener.URL)
	}
	response, err := connect(Store(2))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected status %v", response.Status)
	}

	response, err = connect(Store(3))
	if err == nil {
		response.Body.Close()
		t.Fatal("accepted a valid TLS certificate for another Store")
	}
}

func TestCredentialGenerationUsesCanonicalTrustSet(t *testing.T) {
	pki := newIssuer(t)
	other := newIssuer(t)
	leaf, key := pki.leaf(t, Store(1), 2)
	single, err := parseCredentials(leaf, key, pki.pem, Store(1))
	if err != nil {
		t.Fatal(err)
	}

	trust := append(bytes.Clone(pki.pem), other.pem...)
	both, err := parseCredentials(leaf, key, trust, Store(1))
	if err != nil {
		t.Fatal(err)
	}
	if single.Generation() == both.Generation() {
		t.Fatal("trust-only change did not advance the credential generation")
	}

	changedOrder := append(bytes.Clone(other.pem), pki.pem...)
	changedOrder = append(changedOrder, other.pem...)
	reordered, err := parseCredentials(leaf, key, changedOrder, Store(1))
	if err != nil {
		t.Fatal(err)
	}
	if both.Generation() != reordered.Generation() {
		t.Fatal("trust set order or duplicates changed the credential generation")
	}
	if _, err := parseCredentials(leaf, key, trust, Store(2)); err == nil {
		t.Fatal("loaded another Store's credential")
	}
	if _, err := Load(Files{}, Store(1)); !errors.Is(err, ErrCredentialsUnavailable) {
		t.Fatalf("missing credential error = %v", err)
	}
}

type issuer struct {
	ca  *x509.Certificate
	key *ecdsa.PrivateKey
	pem []byte
}

func newIssuer(t *testing.T) issuer {
	t.Helper()
	key := testKey(t)
	ca := certificateTemplate(1)
	ca.IsCA = true
	ca.BasicConstraintsValid = true
	ca.KeyUsage = x509.KeyUsageCertSign
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return issuer{ca: parsed, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

func (i issuer) credential(t *testing.T, identity Identity, serial int64) *Credentials {
	t.Helper()
	certificate, key := i.leaf(t, identity, serial)
	result, err := parseCredentials(certificate, key, i.pem, identity)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func (i issuer) leaf(t *testing.T, identity Identity, serial int64) ([]byte, []byte) {
	t.Helper()
	key := testKey(t)
	leaf := certificateTemplate(serial)
	uri, err := url.Parse(identity.String())
	if err != nil {
		t.Fatal(err)
	}
	leaf.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}
	leaf.URIs = []*url.URL{uri}
	leaf.KeyUsage = x509.KeyUsageDigitalSignature
	leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	der, err := x509.CreateCertificate(rand.Reader, leaf, i.ca, key.Public(), i.key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private})
}

func testKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func certificateTemplate(serial int64) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
}
