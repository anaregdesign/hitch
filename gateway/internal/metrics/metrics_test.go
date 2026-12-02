package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/sdk"
)

func TestSDKEventsAreExposedWithGatewayMetricLabels(t *testing.T) {
	metrics := New()
	for _, event := range []sdk.Event{
		{Kind: sdk.EventApply, Operation: "2pc", Outcome: "ok", Duration: time.Millisecond},
		{Kind: sdk.EventStoreRPC, Operation: "prewrite_primary", Outcome: "ok", Duration: time.Millisecond},
		{Kind: sdk.EventCatalog, Operation: "lookup_shard", Outcome: "ok", Duration: time.Millisecond},
		{Kind: sdk.EventPhase, Operation: "commit_primary", Outcome: "committed", Duration: time.Millisecond},
		{Kind: sdk.EventRouteCache, Outcome: "hit"},
		{Kind: sdk.EventRouteCache, Outcome: "miss"},
		{Kind: sdk.EventRouteRefresh},
	} {
		metrics.Observe(event)
	}
	recording := httptest.NewRecorder()
	metrics.ServeHTTP(recording, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recording.Code != http.StatusOK {
		t.Fatalf("metrics HTTP status = %d, want %d", recording.Code, http.StatusOK)
	}
	for _, want := range []string{
		`hitch_gateway_apply_total{mode="2pc",outcome="ok"} 1`,
		`hitch_gateway_store_rpc_requests_total{operation="prewrite_primary",outcome="ok"} 1`,
		`hitch_gateway_catalog_duration_seconds_count{operation="lookup_shard",outcome="ok"} 1`,
		`hitch_gateway_2pc_phase_duration_seconds_count{phase="commit_primary",outcome="committed"} 1`,
		`hitch_gateway_route_cache_lookups_total{outcome="hit"} 1`,
		`hitch_gateway_route_cache_lookups_total{outcome="miss"} 1`,
		`hitch_gateway_route_refreshes_total 1`,
	} {
		if !strings.Contains(recording.Body.String(), want+"\n") {
			t.Errorf("metrics response lacks %s", want)
		}
	}
}
