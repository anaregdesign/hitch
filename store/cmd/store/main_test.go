package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/store/internal/node"
)

func TestStoreProbesTrackLocalAdmissionWithoutQuorum(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var serving atomic.Pointer[node.Node]
	p := storeHealth(ctx, &serving)
	done := make(chan error, 1)
	go func() { done <- p.Serve(ln) }()
	defer func() {
		if err := p.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}()
	check := func(verb, path string, want int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, verb, "http://"+ln.Addr().String()+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != want || len(body) != 0 || res.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s = %d %v body=%q err=%v", verb, path, res.StatusCode, res.Header, body, err)
		}
	}
	check("GET", "/livez", 204)
	check("GET", "/readyz", 503)
	// No replicas or peers. The process publishes this pointer only once
	// OpenContext returns successfully and the RPC listener has bound.
	serving.Store(&node.Node{})
	check("GET", "/readyz", 204)
	check("HEAD", "/livez", 204)
	check("HEAD", "/readyz", 204)
	check("POST", "/readyz", 405)
	check("GET", "/metrics", 404)
	check("GET", "/operator/topology/balance-leaders", 404)
	p.Drain()
	check("GET", "/readyz", 503)
	check("GET", "/livez", 204)
}
