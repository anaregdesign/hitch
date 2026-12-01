package identity

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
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
	listener.EnableHTTP2 = true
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

func TestRotationCapturesOneGenerationForFreshTLSHandshakes(t *testing.T) {
	pki := newIssuer(t)
	other := newIssuer(t)
	files := saveTLSFiles(t, t.TempDir(), pki, Store(1), 2)
	main, err := Load(files, Store(1))
	if err != nil {
		t.Fatal(err)
	}
	initial := main.Generation()
	remote := pki.credential(t, Store(2), 3)
	start := func(c *Credentials) *httptest.Server {
		t.Helper()
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Client-Serial", r.TLS.PeerCertificates[0].SerialNumber.String())
			w.WriteHeader(http.StatusNoContent)
		}))
		server.TLS, server.EnableHTTP2 = c.ServerTLS(), true
		server.StartTLS()
		t.Cleanup(server.Close)
		return server
	}
	localServer := start(main)
	remoteServer := start(remote)
	inbound := http.DefaultTransport.(*http.Transport).Clone()
	inbound.TLSClientConfig = remote.ClientTLS(Store(1))
	inbound.TLSClientConfig.SessionTicketsDisabled = false
	inbound.TLSClientConfig.ClientSessionCache = tls.NewLRUClientSessionCache(8)
	outbound := main.ClientTransport(Store(2))
	t.Cleanup(inbound.CloseIdleConnections)
	t.Cleanup(outbound.CloseIdleConnections)
	read := func(transport *http.Transport, origin string, wantServer, wantClient int64) {
		t.Helper()
		client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
		response, err := client.Get(origin)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusNoContent || response.TLS.DidResume ||
			response.TLS.PeerCertificates[0].SerialNumber.Int64() != wantServer ||
			response.Header.Get("X-Client-Serial") != strconv.FormatInt(wantClient, 10) {
			t.Fatalf("unexpected TLS handshake: %v, client serial %s, server serial %s, resumed %t",
				response.Status, response.Header.Get("X-Client-Serial"),
				response.TLS.PeerCertificates[0].SerialNumber, response.TLS.DidResume)
		}
	}
	read(inbound, localServer.URL, 2, 3)
	read(outbound, remoteServer.URL, 3, 2)

	trust := append(bytes.Clone(pki.pem), other.pem...)
	otherCert, otherKey := other.leaf(t, Store(2), 5)
	otherRemote, err := parseCredentials(otherCert, otherKey, trust, Store(2))
	if err != nil {
		t.Fatal(err)
	}
	otherServer := start(otherRemote)
	if response, err := (&http.Client{Transport: outbound, Timeout: 3 * time.Second}).Get(otherServer.URL); err == nil {
		response.Body.Close()
		t.Fatal("outbound connection trusted the next CA before activation")
	}
	oldCert, err := os.ReadFile(files.CertFile)
	if err != nil {
		t.Fatal(err)
	}
	oldKey, err := os.ReadFile(files.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	saveTLSContents(t, files, oldCert, oldKey, trust)
	trustOnly, err := parseSet(oldCert, oldKey, trust, Store(1))
	if err != nil {
		t.Fatal(err)
	}
	var wrong [sha256.Size]byte
	if active, changed, err := main.Rotate(wrong); !errors.Is(err, ErrGenerationMismatch) || changed || active != initial {
		t.Fatalf("staging mismatch changed active credentials: %x, %t, %v", active, changed, err)
	}
	if active, changed, err := main.Rotate(trustOnly.generation); err != nil || !changed || active != trustOnly.generation {
		t.Fatalf("trust-only rotation did not activate: %x, %t, %v", active, changed, err)
	}
	read(outbound, otherServer.URL, 5, 2)

	cert, key := pki.leaf(t, Store(1), 4)
	saveTLSContents(t, files, cert, key, trust)
	staged, err := parseSet(cert, key, trust, Store(1))
	if err != nil {
		t.Fatal(err)
	}
	if active, changed, err := main.Rotate(staged.generation); err != nil || !changed || active != staged.generation {
		t.Fatalf("certificate rotation did not activate: %x, %t, %v", active, changed, err)
	}
	inbound.CloseIdleConnections()
	outbound.CloseIdleConnections()
	read(inbound, localServer.URL, 4, 3)
	read(outbound, remoteServer.URL, 3, 4)

	saveTLSContents(t, files, cert, oldKey, trust)
	if active, changed, err := main.Rotate(wrong); !errors.Is(err, ErrInvalidCredentials) || changed || active != staged.generation {
		t.Fatalf("invalid replacement disturbed active credentials: %x, %t, %v", active, changed, err)
	}
	if active, changed, err := main.Rotate(staged.generation); err != nil || changed || active != staged.generation {
		t.Fatalf("retry of active generation inspected staged files: %x, %t, %v", active, changed, err)
	}
}

func saveTLSFiles(t *testing.T, directory string, pki issuer, id Identity, serial int64) Files {
	t.Helper()
	files := Files{
		CertFile: filepath.Join(directory, "cert.pem"),
		KeyFile:  filepath.Join(directory, "key.pem"),
		CAFile:   filepath.Join(directory, "ca.pem"),
	}
	cert, key := pki.leaf(t, id, serial)
	saveTLSContents(t, files, cert, key, pki.pem)
	return files
}

func saveTLSContents(t *testing.T, files Files, cert, key, trust []byte) {
	t.Helper()
	for path, raw := range map[string][]byte{files.CertFile: cert, files.KeyFile: key, files.CAFile: trust} {
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func parseCredentials(cert, key, trust []byte, id Identity) (*Credentials, error) {
	set, err := parseSet(cert, key, trust, id)
	if err != nil {
		return nil, err
	}
	holder := &Credentials{expected: id}
	holder.active.Store(set)
	return holder, nil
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
