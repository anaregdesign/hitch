package integration

import (
	"crypto/tls"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Exercise each private listener from the Compose network. An authenticated
// request to the same RPC origin distinguishes mTLS rejection from an outage.
func TestPrivateHealthConformance(t *testing.T) {
	dir := os.Getenv("HITCH_BACKEND_PKI")
	if dir == "" {
		t.Skip("run on the two-Gateway Compose network with HITCH_BACKEND_PKI")
	}
	roots := loadRoots(t, dir)
	anonymous := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
	}}
	defer anonymous.CloseIdleConnections()
	operator := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13,
			Certificates: []tls.Certificate{loadCertificate(t, filepath.Join(dir, "operator"))}},
	}}
	defer operator.CloseIdleConnections()
	for _, host := range []string{"store-1", "store-2", "store-3", "gateway-1", "gateway-2"} {
		t.Run(host, func(t *testing.T) {
			for _, tc := range []struct {
				method, path string
				want         int
			}{
				{"GET", "/livez", 204}, {"HEAD", "/readyz", 204},
				{"GET", "/readyz", 204}, {"POST", "/livez", 405}, {"GET", "/metrics", 404},
			} {
				req, err := http.NewRequestWithContext(t.Context(), tc.method, "http://"+host+":8081"+tc.path, nil)
				if err != nil {
					t.Fatal(err)
				}
				res, err := anonymous.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(res.Body)
				res.Body.Close()
				if err != nil || len(body) != 0 || res.Header.Get("Cache-Control") != "no-store" || res.StatusCode != tc.want {
					t.Fatalf("%s %s = %d %v body=%q err=%v", tc.method, tc.path, res.StatusCode, res.Header, body, err)
				}
			}
			metrics := "https://" + host + ":8443/metrics"
			if res, err := anonymous.Get(metrics); err == nil {
				res.Body.Close()
				t.Fatalf("RPC listener accepted anonymous TLS, HTTP %d", res.StatusCode)
			}
			res, err := operator.Get(metrics)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			if res.StatusCode != 200 {
				t.Fatalf("operator metrics returned %d", res.StatusCode)
			}
		})
	}
}
