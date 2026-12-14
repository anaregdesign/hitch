package node

import (
	"bytes"
	"fmt"
)

func (r *recoveryState) writeMetrics(output *bytes.Buffer) {
	const (
		duration   = "hitch_store_recovery_duration_seconds"
		admissions = "hitch_store_recovery_admissions_total"
		status     = "hitch_store_recovery_primary_status_total"
		routes     = "hitch_store_recovery_routes_total"
	)
	r.mu.Lock()
	queued, latency := r.queued, r.latency
	r.mu.Unlock()

	writeType(output, admissions, "counter")
	writeType(output, duration, "histogram")
	sources := [recoverySources]string{"decision", "scan"}
	for source, name := range sources {
		for admission, outcome := range [recoveryAdmissions]string{"queued", "duplicate", "full"} {
			fmt.Fprintf(output, "%s{source=%q,outcome=%q} %d\n", admissions, name, outcome, queued[source][admission])
		}
		for stage, phase := range [recoveryStages]string{"secondaries", "completion"} {
			metric := &latency[source][stage]
			if metric.count != 0 {
				writeHistogram(output, duration, fmt.Sprintf("source=%q,phase=%q", name, phase), metric)
			}
		}
	}
	writeType(output, status, "counter")
	fmt.Fprintf(output, "%s{path=\"terminal\"} %d\n", status, r.statusTerminal.Load())
	fmt.Fprintf(output, "%s{path=\"fenced\"} %d\n", status, r.statusFenced.Load())

	writeType(output, routes, "counter")
	for operation, name := range [txnRouteOperations]string{"primary_status", "resolve_locks", "messaging"} {
		for outcome, label := range [txnRouteOutcomes]string{"hint_success", "hint_failed", "catalog_fallback"} {
			fmt.Fprintf(output, "%s{operation=%q,outcome=%q} %d\n", routes, name, label, r.routes[operation][outcome].Load())
		}
	}
}
