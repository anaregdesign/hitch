//go:build ignore

// This program creates short-lived test credentials for the kind smoke test.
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
	"time"
)

func main() {
	if err := generate(); err != nil {
		log.Fatal(err)
	}
}

func generate() error {
	dir := os.Getenv("HITCH_KUBE_PKI_DIR")
	namespace := os.Getenv("HITCH_KUBE_NAMESPACE")
	clusterDomain := os.Getenv("HITCH_KUBE_CLUSTER_DOMAIN")
	profile := os.Getenv("HITCH_KUBE_PROFILE")
	if dir == "" || namespace == "" || clusterDomain == "" {
		return fmt.Errorf("set the test PKI directory, Kubernetes namespace and cluster domain in the environment")
	}
	if profile != "store-only" && profile != "gateway" {
		return fmt.Errorf("set HITCH_KUBE_PROFILE to store-only or gateway")
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Hitch kind fixture"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, key.Public(), key)
	if err != nil {
		return err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	gatewayDNS := "hitch-gateway." + namespace + ".svc." + clusterDomain
	peerDomain := "hitch-store-peer." + namespace + ".svc." + clusterDomain
	type leaf struct {
		directory string
		role      string
		id        string
		dns       []string
	}
	instances := []leaf{
		{"store-1", "store", "1", []string{"hitch-store-1-0." + peerDomain}},
		{"store-2", "store", "2", []string{"hitch-store-2-0." + peerDomain}},
		{"store-3", "store", "3", []string{"hitch-store-3-0." + peerDomain}},
	}
	if profile == "store-only" {
		instances = append(instances, leaf{"coordinator", "coordinator", "kind-smoke-sdk", nil})
	} else {
		var signingKey [32]byte
		if _, err := rand.Read(signingKey[:]); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "gateway-signing.key"), signingKey[:], 0600); err != nil {
			return err
		}
		instances = append(instances, leaf{"client", "client", "kind-smoke-public", nil})
		for _, id := range []string{"gateway-1", "gateway-2"} {
			instances = append(instances, leaf{id, "gateway", id, []string{"hitch-gateway", gatewayDNS, "localhost"}},
				leaf{id + "-coordinator", "coordinator", "kind-smoke-public", nil})
		}
	}
	for i, instance := range instances {
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i + 2)), Subject: pkix.Name{CommonName: instance.directory},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			DNSNames:    instance.dns,
			URIs:        []*url.URL{{Scheme: "hitch", Host: instance.role, Path: "/" + instance.id}},
		}
		if instance.role == "gateway" || instance.role == "store" {
			cert.ExtKeyUsage = append(cert.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
		}
		if instance.role == "gateway" {
			cert.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
		}
		if err := writeLeaf(filepath.Join(dir, instance.directory), ca, caPEM, key, cert); err != nil {
			return err
		}
	}
	return nil
}

func writeLeaf(dir string, ca *x509.Certificate, caPEM []byte, caKey *ecdsa.PrivateKey, cert *x509.Certificate) error {
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, ca, leafKey.Public(), caKey)
	if err != nil {
		return err
	}
	private, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	for name, content := range map[string][]byte{
		"ca.pem":   caPEM,
		"cert.pem": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		"key.pem":  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			return err
		}
	}
	return nil
}
