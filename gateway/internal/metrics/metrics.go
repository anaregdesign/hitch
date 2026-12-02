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
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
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
	mu         sync.Mutex
	requests   map[labels]uint64
	duration   map[string]histogram
	applies    map[labels]uint64
	applyTime  map[string]histogram
	storeRPC   map[labels]histogram
	catalog    map[labels]histogram
	phases     map[labels]histogram
	routes     func() uint64
	cacheStats func() (hits, misses uint64)
}

func New(routeRefreshes func() uint64, cacheStats func() (uint64, uint64)) *Metrics {
	return &Metrics{
		requests: make(map[labels]uint64), duration: make(map[string]histogram),
		applies: make(map[labels]uint64), applyTime: make(map[string]histogram), routes: routeRefreshes,
		storeRPC: make(map[labels]histogram), catalog: make(map[labels]histogram),
		phases: make(map[labels]histogram), cacheStats: cacheStats,
	}
}

func (m *Metrics) Interceptor() connect.Interceptor {
	return connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
			start := time.Now()
			response, err := next(ctx, request)
			duration := time.Since(start)
			method, _ := strings.CutPrefix(request.Spec().Procedure, "/hitch.kv.v1.KVService/")
			switch method {
			case "Get", "BatchGet", "Scan", "Apply":
				code := outcome(err, response)
				m.mu.Lock()
				m.requests[labels{method, code}]++
				h := m.duration[method]
				h.observe(duration)
				m.duration[method] = h
				m.mu.Unlock()
			}
			return response, err
		}
	})
}

// StoreInterceptor measures each attempted unary call by procedure and outcome.
func (m *Metrics) StoreInterceptor() connect.Interceptor {
	return connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
			start := time.Now()
			response, err := next(ctx, request)
			duration := time.Since(start)
			if operation := storeOperation(request); operation != "" {
				m.record(m.storeRPC, labels{operation, outcome(err, response)}, duration)
			}
			return response, err
		}
	})
}

func storeOperation(request connect.AnyRequest) string {
	switch request.Spec().Procedure {
	case clusterv1connect.PlacementServiceLookupShardProcedure:
		return "lookup_shard"
	case clusterv1connect.PlacementServiceAllocateTimestampProcedure:
		return "allocate_timestamp"
	case clusterv1connect.PlacementServiceAllocateOnePhaseTimestampsProcedure:
		return "allocate_one_phase_timestamps"
	case clusterv1connect.StoreKVServiceGetProcedure:
		return "get"
	case clusterv1connect.StoreKVServiceBatchGetProcedure:
		return "batch_get"
	case clusterv1connect.StoreKVServiceScanProcedure:
		return "scan"
	case clusterv1connect.StoreKVServiceApplyProcedure:
		return "apply"
	case clusterv1connect.TransactionServicePrewriteProcedure:
		if prewrite, ok := request.Any().(*cluster.PrewriteRequest); ok {
			if prewrite.GetPrimary() != nil {
				return "prewrite_primary"
			}
			return "prewrite_secondary"
		}
	case clusterv1connect.TransactionServiceFinishPrimaryProcedure:
		if finish, ok := request.Any().(*cluster.FinishPrimaryRequest); ok {
			switch {
			case finish.GetCommit() != nil:
				return "commit_primary"
			case finish.GetRollback() != nil:
				return "rollback_primary"
			}
		}
	case clusterv1connect.TransactionServiceGetPrimaryStatusProcedure:
		return "get_primary_status"
	}
	return ""
}

// ObserveCatalog records one logical placement call, including seed retries.
func (m *Metrics) ObserveCatalog(operation string, duration time.Duration, result string) {
	switch operation {
	case "lookup_shard", "allocate_timestamp", "allocate_one_phase_timestamps":
		m.record(m.catalog, labels{operation, result}, duration)
	}
}

// ObservePhase records one logical distributed Apply step, including internal retries.
func (m *Metrics) ObservePhase(phase string, duration time.Duration, result string, err error) {
	switch phase {
	case "begin", "prewrite_primary", "prewrite_secondary", "allocate_commit_ts", "commit_primary", "rollback_primary", "primary_status":
		if result == "" {
			result = outcome(err, nil)
		}
		m.record(m.phases, labels{phase, result}, duration)
	}
}

func (m *Metrics) record(series map[labels]histogram, key labels, duration time.Duration) {
	m.mu.Lock()
	h := series[key]
	h.observe(duration)
	series[key] = h
	m.mu.Unlock()
}

func (m *Metrics) ObserveApply(mode string, duration time.Duration, result *pb.ApplyResponse, err error) {
	if mode != "1pc" && mode != "2pc" {
		return
	}
	code := outcome(err, nil)
	if err == nil && result.GetConditionFailed() != nil {
		code = "condition_failed"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.applies[labels{mode, code}]++
	h := m.applyTime[mode]
	h.observe(duration)
	m.applyTime[mode] = h
}

func outcome(err error, response connect.AnyResponse) string {
	if err == nil {
		if response != nil {
			switch result := response.Any().(type) {
			case *pb.ApplyResponse:
				if result.GetConditionFailed() != nil {
					return "condition_failed"
				}
			case *cluster.ApplyResponse:
				if result.GetResponse().GetConditionFailed() != nil {
					return "condition_failed"
				}
				if result.GetRetry() != nil {
					return "retry"
				}
			case *cluster.PrewriteResponse:
				if result.GetConditionFailed() != nil {
					return "condition_failed"
				}
			case *cluster.FinishPrimaryResponse:
				return primaryOutcome(result.GetStatus())
			case *cluster.GetPrimaryStatusResponse:
				return primaryOutcome(result.GetStatus())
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
			switch message := message.(type) {
			case *pb.ErrorDetail:
				switch message.Reason {
				case pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT:
					return "unknown_commit"
				case pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT:
					return "transaction_conflict"
				case pb.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED:
					return "read_view_changed"
				}
			case *cluster.RoutingFailure:
				switch message.Reason {
				case cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER:
					return "not_leader"
				case cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET:
					return "stale_shard_target"
				case cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD:
					return "wrong_shard"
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

func primaryOutcome(status *cluster.PrimaryStatus) string {
	switch {
	case status.GetCommitted() != nil:
		return "committed"
	case status.GetRolledBack() != nil:
		return "rolled_back"
	case status.GetPending() != nil:
		return "pending"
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
	fmt.Fprintf(w, "hitch_gateway_route_refreshes_total %d\n", m.routes())
	hits, misses := m.cacheStats()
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
