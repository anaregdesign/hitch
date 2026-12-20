//go:build ignore

// The fixture generator creates an isolated Compose project and test trust root.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func main() {
	log.SetFlags(0)
	if err := generate(); err != nil {
		log.Fatal(err)
	}
}

func generate() error {
	directory, err := os.MkdirTemp("", "hitch-store-")
	if err != nil {
		return err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(directory)
		}
	}()
	pkiDir, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return err
	}

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Hitch local Compose test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(7 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caKey.Public(), caKey)
	if err != nil {
		return err
	}
	issuer, err := x509.ParseCertificate(caDER)
	if err != nil {
		return err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	if err := os.WriteFile(filepath.Join(pkiDir, "ca.pem"), caPEM, 0o644); err != nil {
		return err
	}
	rolloverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	rollover := *ca
	rollover.SerialNumber = big.NewInt(101)
	rollover.Subject = pkix.Name{CommonName: "Hitch local Compose rollover test CA"}
	rolloverDER, err := x509.CreateCertificate(rand.Reader, &rollover, &rollover, rolloverKey.Public(), rolloverKey)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(pkiDir, "rollover-ca.pem"), pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: rolloverDER,
	}), 0o644); err != nil {
		return err
	}

	for index, instance := range []struct {
		dir  string
		role string
		id   string
	}{
		{dir: "store-1", role: "store", id: "1"},
		{dir: "store-2", role: "store", id: "2"},
		{dir: "store-3", role: "store", id: "3"},
		{dir: "store-4", role: "store", id: "4"},
		{dir: "store-5", role: "store", id: "5"},
		{dir: "store-6", role: "store", id: "6"},
		{dir: "gateway-1", role: "gateway", id: "gateway-1"},
		{dir: "gateway-2", role: "gateway", id: "gateway-2"},
		{dir: "coordinator", role: "coordinator", id: "test-coordinator"},
		{dir: "coordinator-1", role: "coordinator", id: "test-client"},
		{dir: "coordinator-2", role: "coordinator", id: "test-client"},
		{dir: "client", role: "client", id: "test-client"},
		{dir: "other-client", role: "client", id: "test-other"},
		{dir: "other-coordinator", role: "coordinator", id: "test-other"},
		{dir: "gateway-operator", role: "operator", id: "test-operator"},
		{dir: "operator", role: "operator", id: "test-operator"},
		{dir: "split-controller-1", role: "split-controller", id: "1"},
		{dir: "split-controller-2", role: "split-controller", id: "2"},
		{dir: "split-controller-3", role: "split-controller", id: "3"},
		{dir: "split-controller-4", role: "split-controller", id: "4"},
		{dir: "split-controller-5", role: "split-controller", id: "5"},
		{dir: "split-controller-6", role: "split-controller", id: "6"},
	} {
		dest := filepath.Join(pkiDir, instance.dir)
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(int64(index + 2)),
			Subject:      pkix.Name{CommonName: instance.dir},
			NotBefore:    ca.NotBefore,
			NotAfter:     ca.NotAfter,
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			URIs:         []*url.URL{{Scheme: "hitch", Host: instance.role, Path: "/" + instance.id}},
		}
		if instance.role == "store" || instance.role == "gateway" {
			leaf.ExtKeyUsage = append(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
			leaf.DNSNames = []string{instance.dir, "localhost"}
			leaf.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}
		}
		if err := writeCredentials(dest, issuer, caKey, caPEM, leaf); err != nil {
			return err
		}
		if instance.dir == "gateway-1" || instance.dir == "coordinator-1" || instance.dir == "store-1" {
			next := *leaf
			next.SerialNumber = big.NewInt(int64(index + 201))
			if err := writeCredentials(dest+"-next", issuer, caKey, caPEM, &next); err != nil {
				return err
			}
		}
	}

	// Both Gateways must verify tokens issued by the other. Keep the
	// shared secret outside every application and Store credential mount.
	var signingKey [32]byte
	if _, err := rand.Read(signingKey[:]); err != nil {
		return err
	}
	keyPath := filepath.Join(pkiDir, "gateway-signing.key")
	if err := os.WriteFile(keyPath, signingKey[:], 0644); err != nil {
		return err
	}
	if err := os.Chmod(keyPath, 0644); err != nil {
		return err
	}

	var incarnation [16]byte
	if _, err := rand.Read(incarnation[:]); err != nil {
		return err
	}
	env := fmt.Sprintf("COMPOSE_PROJECT_NAME=hitch-store-%x\nHITCH_COMPOSE_PKI_DIR='%s'\nHITCH_CLUSTER_INCARNATION=%x\n",
		incarnation[:8], strings.ReplaceAll(pkiDir, "'", `\'`), incarnation)
	envFile := filepath.Join(pkiDir, ".env")
	if err := os.WriteFile(envFile, []byte(env), 0o600); err != nil {
		return err
	}
	keep = true
	fmt.Println(envFile)
	return nil
}

func writeCredentials(directory string, ca *x509.Certificate, caKey *ecdsa.PrivateKey, caPEM []byte, leaf *x509.Certificate) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca, key.Public(), caKey)
	if err != nil {
		return err
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	// The fixture root is private to the developer. Containers mount only their
	// own subdirectory and read it as an unprivileged, different UID.
	if err := os.Mkdir(directory, 0o755); err != nil {
		return err
	}
	if err := os.Chmod(directory, 0o755); err != nil {
		return err
	}
	for _, file := range []struct {
		name string
		data []byte
	}{
		{"ca.pem", caPEM},
		{"cert.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})},
		{"key.pem", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private})},
	} {
		path := filepath.Join(directory, file.name)
		if err := os.WriteFile(path, file.data, 0o644); err != nil {
			return err
		}
		if err := os.Chmod(path, 0o644); err != nil {
			return err
		}
	}
	return nil
}
