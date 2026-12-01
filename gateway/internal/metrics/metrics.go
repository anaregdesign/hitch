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
)

var bounds = [10]float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 5}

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
	mu        sync.Mutex
	requests  map[labels]uint64
	duration  map[string]histogram
	applies   map[labels]uint64
	applyTime map[string]histogram
	routes    func() uint64
}

func New(routeRefreshes func() uint64) *Metrics {
	return &Metrics{
		requests: make(map[labels]uint64), duration: make(map[string]histogram),
		applies: make(map[labels]uint64), applyTime: make(map[string]histogram), routes: routeRefreshes,
	}
}

func (m *Metrics) Interceptor() connect.Interceptor {
	return connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
			start := time.Now()
			response, err := next(ctx, request)
			method, _ := strings.CutPrefix(request.Spec().Procedure, "/hitch.kv.v1.KVService/")
			switch method {
			case "Get", "BatchGet", "Scan", "Apply":
				m.mu.Lock()
				m.requests[labels{method, outcome(err, response)}]++
				h := m.duration[method]
				h.observe(time.Since(start))
				m.duration[method] = h
				m.mu.Unlock()
			}
			return response, err
		}
	})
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
			if result, ok := response.Any().(*pb.ApplyResponse); ok && result.GetConditionFailed() != nil {
				return "condition_failed"
			}
		}
		return "ok"
	}
	var wire *connect.Error
	if errors.As(err, &wire) {
		for _, detail := range wire.Details() {
			message, detailErr := detail.Value()
			if public, ok := message.(*pb.ErrorDetail); detailErr == nil && ok {
				switch public.Reason {
				case pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT:
					return "unknown_commit"
				case pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT:
					return "transaction_conflict"
				}
			}
		}
	}
	return connect.CodeOf(err).String()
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
	m.mu.Unlock()
	writeCounters(w, "hitch_gateway_rpc_requests_total", "method", requests)
	writeHistograms(w, "hitch_gateway_rpc_duration_seconds", "method", duration)
	writeCounters(w, "hitch_gateway_apply_total", "mode", applies)
	writeHistograms(w, "hitch_gateway_apply_duration_seconds", "mode", applyTime)
	fmt.Fprintln(w, "# TYPE hitch_gateway_route_refreshes_total counter")
	fmt.Fprintf(w, "hitch_gateway_route_refreshes_total %d\n", m.routes())
}

func writeCounters(w http.ResponseWriter, name, label string, values map[labels]uint64) {
	fmt.Fprintf(w, "# TYPE %s counter\n", name)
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
	for _, key := range keys {
		fmt.Fprintf(w, "%s{%s=%q,outcome=%q} %d\n", name, label, key.method, key.outcome, values[key])
	}
}

func writeHistograms(w http.ResponseWriter, name, label string, values map[string]histogram) {
	fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	for _, key := range []string{"Get", "BatchGet", "Scan", "Apply", "1pc", "2pc"} {
		value, ok := values[key]
		if !ok {
			continue
		}
		for i, limit := range bounds {
			fmt.Fprintf(w, "%s_bucket{%s=%q,le=\"%g\"} %d\n", name, label, key, limit, value.buckets[i])
		}
		fmt.Fprintf(w, "%s_bucket{%s=%q,le=\"+Inf\"} %d\n", name, label, key, value.count)
		fmt.Fprintf(w, "%s_sum{%s=%q} %g\n", name, label, key, value.seconds)
		fmt.Fprintf(w, "%s_count{%s=%q} %d\n", name, label, key, value.count)
	}
}
