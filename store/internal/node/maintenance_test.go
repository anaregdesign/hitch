package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/config"
)

type conditionFailureStore struct {
	clusterv1connect.UnimplementedStoreKVServiceHandler
}

func (conditionFailureStore) Apply(_ context.Context, _ *connect.Request[cluster.ApplyRequest]) (*connect.Response[cluster.ApplyResponse], error) {
	return connect.NewResponse(&cluster.ApplyResponse{Result: &cluster.ApplyResponse_Response{
		Response: &kv.ApplyResponse{Result: &kv.ApplyResponse_ConditionFailed{ConditionFailed: &kv.ConditionFailed{}}},
	}}), nil
}

func TestMetricsRecordsConditionFailuresAndLatency(t *testing.T) {
	instance := &Node{ctx: t.Context(), cfg: config.Config{DataDir: t.TempDir()}}
	ops := instance.StartMaintenance(MaintenanceOptions{Interval: -1})
	mux := http.NewServeMux()
	mux.Handle(clusterv1connect.NewStoreKVServiceHandler(conditionFailureStore{}, connect.WithInterceptors(ops.Interceptor())))
	mux.Handle("/metrics", ops.MetricsHandler())
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := clusterv1connect.NewStoreKVServiceClient(server.Client(), server.URL)
	if _, err := client.Apply(t.Context(), connect.NewRequest(&cluster.ApplyRequest{})); err != nil {
		t.Fatal(err)
	}
	scrape := httptest.NewRecorder()
	ops.MetricsHandler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if scrape.Code != http.StatusOK || !strings.Contains(scrape.Header().Get("Content-Type"), "version=0.0.4") {
		t.Fatalf("invalid Prometheus response: %d %v", scrape.Code, scrape.Header())
	}
	body := scrape.Body.String()
	for _, expected := range []string{
		`hitch_store_rpc_requests_total{operation="apply",outcome="condition_failed"} 1`,
		`hitch_store_rpc_duration_seconds_bucket{operation="apply",outcome="condition_failed",le="+Inf"} 1`,
		`hitch_store_rpc_duration_seconds_count{operation="apply",outcome="condition_failed"} 1`,
		`hitch_store_foreground_in_flight 0`,
		`hitch_store_disk_available_bytes`,
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("missing metric %q", expected)
		}
	}
}

func TestForegroundCancelsPhysicalOrderingAndForcesADeferral(t *testing.T) {
	instance := &Node{ctx: t.Context(), cfg: config.Config{DataDir: t.TempDir()}}
	ops := instance.StartMaintenance(MaintenanceOptions{Interval: -1})
	ops.started = time.Now().Add(-2 * maintenanceIdlePeriod)
	if reason := ops.operationalPressure(nil); reason != "" {
		t.Fatalf("an idle Store reported %q", reason)
	}
	active, cancel := context.WithCancel(t.Context())
	defer cancel()
	ops.cancel = cancel
	finish := ops.beginForeground()
	defer finish()
	if active.Err() != context.Canceled {
		t.Fatal("foreground work did not immediately cancel the active sort")
	}
	if reason := ops.operationalPressure(nil); reason != "foreground" {
		t.Fatalf("busy Store reported %q", reason)
	}
	if ops.sortShard(nil) {
		t.Fatal("scheduler started sorting while the Store was busy")
	}
	if ops.deferrals["foreground"] != 1 {
		t.Fatal("foreground deferral was not observable")
	}
}
