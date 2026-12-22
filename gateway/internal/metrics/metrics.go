package metrics

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

var bounds = [...]float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 5}

type histogram struct {
	buckets [len(bounds)]uint64
	count   uint64
	seconds float64
}

func (h *histogram) observe(duration time.Duration) {
	seconds := duration.Seconds()
	h.count++
	h.seconds += seconds
	for i, limit := range bounds {
		if seconds <= limit {
			h.buckets[i]++
		}
	}
}

type labels struct {
	method  string
	outcome string
}

type Metrics struct {
	mu          sync.Mutex
	requests    map[labels]uint64
	duration    map[string]histogram
	applies     map[labels]uint64
	applyTime   map[string]histogram
	storeRPC    map[labels]histogram
	catalog     map[labels]histogram
	phases      map[labels]histogram
	routes      uint64
	cacheHits   uint64
	cacheMisses uint64
}

func New() *Metrics {
	return &Metrics{
		requests: make(map[labels]uint64), duration: make(map[string]histogram),
		applies: make(map[labels]uint64), applyTime: make(map[string]histogram),
		storeRPC: make(map[labels]histogram), catalog: make(map[labels]histogram),
		phases: make(map[labels]histogram),
	}
}

func (m *Metrics) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
		start := time.Now()
		response, err := next(ctx, request)
		m.observeRPC(request.Spec().Procedure, time.Since(start), outcome(err, response))
		return response, err
	}
}

func (m *Metrics) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, stream connect.StreamingHandlerConn) error {
		start := time.Now()
		err := next(ctx, stream)
		m.observeRPC(stream.Spec().Procedure, time.Since(start), outcome(err, nil))
		return err
	}
}

func (*Metrics) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

// The generated handler supplies the procedure name. Never label a metric
// with a URL path, Keyspace, Group, caller ID or other user-controlled value.
func (m *Metrics) observeRPC(procedure string, duration time.Duration, code string) {
	service, method, ok := strings.Cut(strings.TrimPrefix(procedure, "/"), "/")
	if !ok {
		return
	}
	switch service {
	case "hitch.kv.v1.KVService", "hitch.messaging.v1.MessagingService", "hitch.messaging.v1.AssignmentService",
		"hitch.messaging.v1.SubscriptionSetService", "hitch.messaging.v1.AssignmentWatchService",
		"hitch.messaging.v1.AssignmentBatchService", "hitch.messaging.v1.TopicMetadataService":
	case "hitch.admin.v1.MessagingAdminService", "hitch.admin.v1.TopicAdminService":
		method = "Admin" + method
	default:
		return
	}
	m.mu.Lock()
	m.requests[labels{method, code}]++
	h := m.duration[method]
	h.observe(duration)
	m.duration[method] = h
	m.mu.Unlock()
}

// Observe records SDK events across Gateway credential generations.
func (m *Metrics) Observe(event sdk.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := labels{event.Operation, event.Outcome}
	var series map[labels]histogram
	switch event.Kind {
	case sdk.EventStoreRPC:
		series = m.storeRPC
	case sdk.EventCatalog:
		series = m.catalog
	case sdk.EventPhase:
		series = m.phases
	case sdk.EventApply:
		m.applies[key]++
		h := m.applyTime[event.Operation]
		h.observe(event.Duration)
		m.applyTime[event.Operation] = h
	case sdk.EventRouteCache:
		switch event.Outcome {
		case "hit":
			m.cacheHits++
		case "miss":
			m.cacheMisses++
		}
	case sdk.EventRouteRefresh:
		m.routes++
	}
	if series != nil {
		h := series[key]
		h.observe(event.Duration)
		series[key] = h
	}
}

func outcome(err error, response connect.AnyResponse) string {
	if err == nil {
		if response != nil {
			var result *pb.ApplyResponse
			switch msg := response.Any().(type) {
			case *pb.ApplyResponse:
				result = msg
			case *pb.ApplySingleShardResponse:
				result = msg.GetOutcome()
			case *pb.LookupApplyResponse:
				result = msg.GetOutcome()
			}
			if result.GetConditionFailed() != nil {
				return "condition_failed"
			}
		}
		return "ok"
	}
	var wire *connect.Error
	if errors.As(err, &wire) {
		for _, detail := range wire.Details() {
			message, detailErr := detail.Value()
			if detailErr != nil {
				continue
			}
			if message, ok := message.(*pb.ErrorDetail); ok {
				switch message.Reason {
				case pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT:
					return "unknown_commit"
				case pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT:
					return "transaction_conflict"
				case pb.ErrorReason_ERROR_REASON_OPERATION_EXPIRED:
					return "operation_expired"
				case pb.ErrorReason_ERROR_REASON_SNAPSHOT_EXPIRED:
					return "snapshot_expired"
				case pb.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED:
					return "read_view_changed"
				}
			}
		}
		return wire.Code().String()
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	default:
		return "unknown"
	}
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	m.mu.Lock()
	requests, duration := maps.Clone(m.requests), maps.Clone(m.duration)
	applies, applyTime := maps.Clone(m.applies), maps.Clone(m.applyTime)
	storeRPC, catalog, phases := maps.Clone(m.storeRPC), maps.Clone(m.catalog), maps.Clone(m.phases)
	routes, hits, misses := m.routes, m.cacheHits, m.cacheMisses
	m.mu.Unlock()
	writeCounters(w, "hitch_gateway_rpc_requests_total", "method", requests)
	writeHistograms(w, "hitch_gateway_rpc_duration_seconds", "method", duration)
	writeCounters(w, "hitch_gateway_apply_total", "mode", applies)
	writeHistograms(w, "hitch_gateway_apply_duration_seconds", "mode", applyTime)
	fmt.Fprintln(w, "# TYPE hitch_gateway_store_rpc_requests_total counter")
	for _, key := range sortedLabels(storeRPC) {
		fmt.Fprintf(w, "hitch_gateway_store_rpc_requests_total{operation=%q,outcome=%q} %d\n", key.method, key.outcome, storeRPC[key].count)
	}
	writeOutcomeHistograms(w, "hitch_gateway_store_rpc_duration_seconds", "operation", storeRPC)
	writeOutcomeHistograms(w, "hitch_gateway_catalog_duration_seconds", "operation", catalog)
	writeOutcomeHistograms(w, "hitch_gateway_2pc_phase_duration_seconds", "phase", phases)
	fmt.Fprintln(w, "# TYPE hitch_gateway_route_refreshes_total counter")
	fmt.Fprintf(w, "hitch_gateway_route_refreshes_total %d\n", routes)
	fmt.Fprintln(w, "# TYPE hitch_gateway_route_cache_lookups_total counter")
	fmt.Fprintf(w, "hitch_gateway_route_cache_lookups_total{outcome=\"hit\"} %d\n", hits)
	fmt.Fprintf(w, "hitch_gateway_route_cache_lookups_total{outcome=\"miss\"} %d\n", misses)
}

func writeCounters(w http.ResponseWriter, name, label string, values map[labels]uint64) {
	fmt.Fprintf(w, "# TYPE %s counter\n", name)
	for _, key := range sortedLabels(values) {
		fmt.Fprintf(w, "%s{%s=%q,outcome=%q} %d\n", name, label, key.method, key.outcome, values[key])
	}
}

func sortedLabels[T any](values map[labels]T) []labels {
	keys := make([]labels, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(left, right labels) int {
		if cmp := strings.Compare(left.method, right.method); cmp != 0 {
			return cmp
		}
		return strings.Compare(left.outcome, right.outcome)
	})
	return keys
}

func writeHistograms(w http.ResponseWriter, name, label string, values map[string]histogram) {
	fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	for _, key := range slices.Sorted(maps.Keys(values)) {
		writeHistogram(w, name, fmt.Sprintf("%s=%q", label, key), values[key])
	}
}

func writeOutcomeHistograms(w http.ResponseWriter, name, label string, values map[labels]histogram) {
	fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	for _, key := range sortedLabels(values) {
		writeHistogram(w, name, fmt.Sprintf("%s=%q,outcome=%q", label, key.method, key.outcome), values[key])
	}
}

func writeHistogram(w http.ResponseWriter, name, labels string, value histogram) {
	for i, limit := range bounds {
		fmt.Fprintf(w, "%s_bucket{%s,le=\"%g\"} %d\n", name, labels, limit, value.buckets[i])
	}
	fmt.Fprintf(w, "%s_bucket{%s,le=\"+Inf\"} %d\n", name, labels, value.count)
	fmt.Fprintf(w, "%s_sum{%s} %g\n", name, labels, value.seconds)
	fmt.Fprintf(w, "%s_count{%s} %d\n", name, labels, value.count)
}
