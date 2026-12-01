package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/routing"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
)

func TestGatewayReadinessFollowsFreshCatalogWhileRPCStaysUp(t *testing.T) {
	var available atomic.Bool
	_, catalogHandler := clusterv1connect.NewPlacementServiceHandler(&readinessCatalog{available: &available})
	catalog := httptest.NewTLSServer(catalogHandler)
	t.Cleanup(catalog.Close)
	router, err := routing.New([]*cluster.StoreEndpoint{{StoreId: 1, Origin: catalog.URL}},
		func(uint64, string) (*http.Client, error) { return catalog.Client(), nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)

	probe := readinessListener(t)
	probeURL := "http://" + probe.Addr().String()
	public := &http.Server{
		TLSConfig: catalog.TLS.Clone(),
		Handler:   http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	binding, allowBind := make(chan struct{}), make(chan struct{})
	publicAddr := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		bind := func() (net.Listener, error) {
			close(binding)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-allowBind:
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err == nil {
				publicAddr <- listener.Addr().String()
			}
			return listener, err
		}
		done <- serveGateway(ctx, public, bind, probe, func(ctx context.Context) error {
			return refreshCatalog(ctx, router)
		})
	}()
	waitForReadiness(t, ctx, probeURL, http.StatusServiceUnavailable)
	select {
	case <-binding:
		t.Fatal("public listener bound before a successful catalog lookup")
	default:
	}
	available.Store(true)
	select {
	case <-binding:
	case <-ctx.Done():
		t.Fatal("Gateway did not complete initial catalog discovery")
	}
	waitForReadiness(t, ctx, probeURL, http.StatusServiceUnavailable)
	close(allowBind)
	var rpcURL string
	select {
	case address := <-publicAddr:
		rpcURL = "https://" + address
	case <-ctx.Done():
		t.Fatal("Gateway did not bind its public listener")
	}
	waitForReadiness(t, ctx, probeURL, http.StatusOK)
	checkProbeRequest(t, ctx, probeURL+"/metrics", http.MethodGet, http.StatusNotFound)
	checkProbeRequest(t, ctx, probeURL+"/readyz", http.MethodPost, http.StatusMethodNotAllowed)

	available.Store(false)
	if _, err := router.Lookup(ctx, []byte{0, 0, 0, 1}); err != nil {
		t.Fatalf("fixture should still have a cached route during the failure: %v", err)
	}
	waitForReadiness(t, ctx, probeURL, http.StatusServiceUnavailable)
	checkPublicListener(t, catalog.Client(), ctx, rpcURL)
	available.Store(true)
	waitForReadiness(t, ctx, probeURL, http.StatusOK)
	checkPublicListener(t, catalog.Client(), ctx, rpcURL)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestGatewayShutdownCancelsInFlightReadinessCheck(t *testing.T) {
	catalog := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(catalog.Close)
	probe := readinessListener(t)
	public := &http.Server{TLSConfig: catalog.TLS.Clone()}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	inFlight := make(chan context.Context, 1)
	var calls atomic.Int32
	refresh := func(ctx context.Context) error {
		if calls.Add(1) == 1 {
			return nil
		}
		inFlight <- ctx
		<-ctx.Done()
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() {
		done <- serveGateway(ctx, public, func() (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }, probe, refresh)
	}()
	select {
	case check := <-inFlight:
		if deadline, ok := check.Deadline(); !ok || time.Until(deadline) > catalogCheckTimeout {
			t.Fatal("readiness check did not receive a bounded deadline")
		}
		cancel()
	case <-ctx.Done():
		t.Fatal("no periodic readiness check")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Gateway did not promptly cancel the in-flight readiness check")
	}
	if connection, err := net.DialTimeout("tcp", probe.Addr().String(), time.Second); err == nil {
		connection.Close()
		t.Fatal("readiness listener remained open after shutdown")
	}
}

type readinessCatalog struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	available *atomic.Bool
}

func (c *readinessCatalog) LookupShard(context.Context, *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
	if !c.available.Load() {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("fixture catalog is unavailable"))
	}
	return connect.NewResponse(&cluster.LookupShardResponse{Route: &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("test-incarnation")},
		Range:  new(cluster.PhysicalKeyRange),
		Replicas: []*cluster.ShardReplica{{
			ReplicaId: 1, Store: &cluster.StoreEndpoint{StoreId: 1, Origin: "https://store-1:8443"},
		}},
	}}), nil
}

func readinessListener(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	return listener
}

func waitForReadiness(t *testing.T, ctx context.Context, origin string, expected int) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(res.Body)
			res.Body.Close()
			if readErr != nil || len(body) != 0 {
				t.Fatalf("readiness disclosed response content: %q, %v", body, readErr)
			}
			if res.StatusCode == expected {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("readiness did not reach %d: %v", expected, ctx.Err())
		case <-ticker.C:
		}
	}
}

func checkProbeRequest(t *testing.T, ctx context.Context, url, method string, expected int) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != expected {
		t.Fatalf("probe request %s %s = %d, want %d", method, url, res.StatusCode, expected)
	}
}

func checkPublicListener(t *testing.T, client *http.Client, ctx context.Context, origin string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatalf("public listener interrupted by readiness transition: %v", err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected public listener response: %d", res.StatusCode)
	}
}
