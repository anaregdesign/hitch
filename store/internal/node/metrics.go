package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/tarp"
)

var durationBounds = [...]float64{0.001, 0.003, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10}

type durationMetric struct {
	count   uint64
	seconds float64
	buckets [len(durationBounds)]uint64
}

func (m *durationMetric) add(duration time.Duration) {
	seconds := duration.Seconds()
	m.count++
	m.seconds += seconds
	for i, bound := range durationBounds {
		if seconds <= bound {
			m.buckets[i]++
			return
		}
	}
}

type rpcMetricKey struct {
	operation string
	outcome   string
}

type raftObservation struct {
	elections uint64
	losses    uint64
}

type storeInterceptor struct{ operations *Operations }

func (o *Operations) Interceptor() connect.Interceptor { return storeInterceptor{operations: o} }

func (i storeInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
		operation := metricOperation(request.Spec().Procedure)
		start, finish := i.operations.startRequest(operation)
		defer finish()
		input := request.Any()
		report, topology := input.(*cluster.ReconcileStoreRequest)
		if topology && report.GetCompleted() != nil {
			completed := i.operations.beginForeground()
			defer completed()
		}
		response, err := next(ctx, request)
		var message any
		if response != nil {
			message = response.Any()
		}
		i.operations.recordRPC(operation, input, message, err, start)
		if topology && err == nil && report.GetCompleted() != nil {
			i.operations.recordTopology(report.GetCompleted().GetKind())
		}
		return response, err
	}
}

func (i storeInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (i storeInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, stream connect.StreamingHandlerConn) error {
		operation := metricOperation(stream.Spec().Procedure)
		start, finish := i.operations.startRequest(operation)
		defer finish()
		err := next(ctx, stream)
		i.operations.recordRPC(operation, nil, nil, err, start)
		return err
	}
}

func (o *Operations) startRequest(operation string) (time.Time, func()) {
	start := time.Now()
	switch operation {
	case "send_messages", "lookup_shard", "reconcile_store", "get_topology_change", "subscribe", "subscribe_many", "watch_assignments":
		// Routine heartbeats and topology polling should leave an idle
		// Store eligible for occasional checkpointing.
		return start, func() {}
	case "allocate_timestamp", "allocate_one_phase_timestamps":
		// The allocation itself tracks foreground work, including calls
		// from a co-located shard that bypass this interceptor.
		return start, func() {}
	default:
		return start, o.beginForeground()
	}
}

func (o *Operations) startTimestampRequest(ctx context.Context, path string) func(error) {
	if o == nil {
		return func(error) {}
	}
	start := time.Now()
	o.timestampInflight.Add(1)
	var finish func()
	if ctx.Value(maintenanceTimestamp{}) == nil {
		finish = o.beginForeground()
	}
	return func(err error) {
		o.recordDuration(o.timestamp, path, rpcOutcome(nil, err), time.Since(start))
		if finish != nil {
			finish()
		}
		o.timestampInflight.Add(-1)
	}
}

func metricOperation(procedure string) string {
	switch procedure[strings.LastIndexByte(procedure, '/')+1:] {
	case "Get":
		return "get"
	case "BatchGet":
		return "batch_get"
	case "Scan":
		return "scan"
	case "Apply":
		return "apply"
	case "Subscribe":
		return "subscribe"
	case "SubscribeMany":
		return "subscribe_many"
	case "WatchAssignments":
		return "watch_assignments"
	case "Inspect":
		return "inspect"
	case "InspectMany":
		return "inspect_many"
	case "ReleaseAssignment":
		return "release_assignment"
	case "ReleaseAssignments":
		return "release_assignments"
	case "Control":
		return "control"
	case "Nack":
		return "nack"
	case "GetTopic":
		return "get_topic"
	case "ChangeTopic":
		return "change_topic"
	case "InstallTopic":
		return "install_topic"
	case "Ack":
		return "ack"
	case "Relay":
		return "relay"
	case "VerifySource":
		return "verify_source"
	case "LookupShard":
		return "lookup_shard"
	case "AllocateTimestamp":
		return "allocate_timestamp"
	case "Prewrite":
		return "prewrite"
	case "FinishPrimary":
		return "finish_primary"
	case "GetPrimaryStatus":
		return "get_primary_status"
	case "GetTerminalPrimaryStatus":
		return "get_terminal_primary_status"
	case "ResolveLocks":
		return "resolve_locks"
	case "ReconcileStore":
		return "reconcile_store"
	case "SubmitTopologyChange":
		return "submit_topology_change"
	case "GetTopologyChange":
		return "get_topology_change"
	case "GetClusterProtocol":
		return "get_cluster_protocol"
	case "UpgradeClusterProtocol":
		return "upgrade_cluster_protocol"
	case "OpenSnapshot":
		return "open_snapshot"
	case "CloseSnapshot":
		return "close_snapshot"
	case "ReadSnapshot":
		return "read_snapshot"
	case "BeginOnlineBackup":
		return "begin_online_backup"
	case "RenewOnlineBackup":
		return "renew_online_backup"
	case "ReleaseOnlineBackup":
		return "release_online_backup"
	case "GetOnlineBackup":
		return "get_online_backup"
	case "ExportBackupRange":
		return "export_backup_range"
	case "ExportMergeSource":
		return "export_merge_source"
	case "SendMessages":
		return "send_messages"
	case "QuerySnapshotProgress":
		return "query_snapshot_progress"
	case "InstallSnapshot":
		return "install_snapshot"
	case "RotateCredentials":
		return "rotate_credentials"
	default:
		return "unknown"
	}
}

func rpcOutcome(response any, err error) string {
	if err != nil {
		var envelope *connect.Error
		if !errors.As(err, &envelope) {
			return "unknown"
		}
		for _, detail := range envelope.Details() {
			message, err := detail.Value()
			if err != nil {
				continue
			}
			if reason, ok := message.(*kv.ErrorDetail); ok {
				switch reason.Reason {
				case kv.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT:
					return "transaction_conflict"
				case kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT:
					return "unknown_commit"
				case kv.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED:
					return "read_view_changed"
				}
			}
		}
		code := connect.CodeOf(err)
		if code < connect.CodeCanceled || code > connect.CodeUnauthenticated {
			return "unknown"
		}
		return code.String()
	}
	switch response := response.(type) {
	case *cluster.ApplyResponse:
		if response.GetResponse().GetConditionFailed() != nil {
			return "condition_failed"
		}
		if response.GetRetry() != nil {
			return "retry"
		}
	case *cluster.PrewriteResponse:
		if response.GetConditionFailed() != nil {
			return "condition_failed"
		}
	case *cluster.FinishPrimaryResponse:
		if response.GetStatus().GetCommitted() != nil {
			return "committed"
		}
		if response.GetStatus().GetRolledBack() != nil {
			return "rolled_back"
		}
	}
	return "ok"
}

// Classify local causes before Connect serializes the error. A capacity
// rejection at one key latch never reached the Raft proposal queue.
var prewriteRejectionReasons = [...]struct {
	label string
	cause error
}{
	{"latch", errPrewriteLatchFull},
	{"raft_proposal", consensus.ErrBusy},
	{"backlog", errPersistenceBacklog},
	{"disk", errDiskReserve},
	{"other", nil}, // Unclassified limits, including encoded request size.
}

type prewriteRejections struct {
	primary, secondary [len(prewriteRejectionReasons)]uint64
}

func (r *prewriteRejections) record(req *cluster.PrewriteRequest, err error) {
	counts := &r.secondary
	if req.GetPrimary() != nil {
		counts = &r.primary
	}
	for i, reason := range prewriteRejectionReasons {
		if reason.cause == nil || errors.Is(err, reason.cause) {
			counts[i]++
			return
		}
	}
}

func (r *prewriteRejections) write(output *bytes.Buffer) {
	const name = "hitch_store_prewrite_rejected_total"
	writeType(output, name, "counter")
	for i, reason := range prewriteRejectionReasons {
		fmt.Fprintf(output, "%s{role=\"primary\",reason=%q} %d\n", name, reason.label, r.primary[i])
		fmt.Fprintf(output, "%s{role=\"secondary\",reason=%q} %d\n", name, reason.label, r.secondary[i])
	}
}

func (o *Operations) recordRPC(operation string, request, response any, err error, start time.Time) {
	outcome := rpcOutcome(response, err)
	duration := time.Since(start)
	o.mu.Lock()
	defer o.mu.Unlock()
	// Both counters must agree even when a scrape races a rejection.
	addDuration(o.rpc, operation, outcome, duration)
	if outcome == "resource_exhausted" {
		if prewrite, ok := request.(*cluster.PrewriteRequest); ok {
			o.prewriteRejected.record(prewrite, err)
		}
	}
}

func (o *Operations) recordDuration(series map[rpcMetricKey]*durationMetric, operation, outcome string, duration time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	addDuration(series, operation, outcome, duration)
}

func addDuration(series map[rpcMetricKey]*durationMetric, operation, outcome string, duration time.Duration) {
	key := rpcMetricKey{operation, outcome}
	metric := series[key]
	if metric == nil {
		metric = new(durationMetric)
		series[key] = metric
	}
	metric.add(duration)
}

func (o *Operations) recordReadFallback(operation, reason string) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.localReadFallbacks[rpcMetricKey{operation, reason}]++
	o.mu.Unlock()
}

func (o *Operations) recordApplyPrecheck(outcome string) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.applyPrecheck[outcome]++
	o.mu.Unlock()
}

func (o *Operations) recordLeaderBalance(group, outcome string) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.leaderBalance[rpcMetricKey{group, outcome}]++
	o.mu.Unlock()
}

func (o *Operations) recordTopology(kind cluster.TopologyStepKind) {
	var label string
	switch kind {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT:
		label = "fence_parent"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_BOOTSTRAP_CHILD:
		label = "bootstrap_child"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER:
		label = "add_learner"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_PROMOTE_LEARNER:
		label = "promote_learner"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_TRANSFER_LEADERSHIP:
		label = "transfer_leadership"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REMOVE_VOTER:
		label = "remove_voter"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REJECT_SPLIT_SEED:
		label = "reject_split_seed"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW:
		label = "defer_split_window"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY:
		label = "defer_split_capacity"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_AWAIT_SPLIT_FENCE:
		label = "await_split_fence"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_BOOTSTRAP:
		label = "defer_split_bootstrap"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_EXPIRE_AUTOMATIC_SPLIT:
		label = "expire_automatic_split"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE:
		label = "fence_merge_source"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE:
		label = "absorb_merge_source"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_RETIRE_MERGE_SOURCE:
		label = "retire_merge_source"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_MERGE_QUIESCE:
		label = "defer_merge_quiesce"
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_EXPIRE_MERGE_QUIESCE:
		label = "expire_merge_quiesce"
	default:
		return
	}
	o.mu.Lock()
	o.topology[label]++
	o.mu.Unlock()
}

func (o *Operations) recordSplitPreflight(kind cluster.TopologyStepKind, err error) {
	outcome := "retry"
	switch {
	case err == nil:
		outcome = "admitted"
	case errors.Is(err, mvcc.ErrSplitSeedTooLarge):
		outcome = "oversized"
	case errors.Is(err, mvcc.ErrSplitExpired):
		outcome = "expired"
	case errors.Is(err, mvcc.ErrStaleTarget):
		outcome = "stale"
	case kind == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY:
		outcome = "capacity"
	case kind == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_AWAIT_SPLIT_FENCE:
		outcome = "fence_unknown"
	}
	o.mu.Lock()
	o.splitPreflight[outcome]++
	o.mu.Unlock()
}

func (o *Operations) recordAutomatic(reason string) {
	o.mu.Lock()
	o.automatic[reason]++
	o.mu.Unlock()
}

func (o *Operations) recordDeferral(reason string) {
	o.mu.Lock()
	o.deferrals[reason]++
	o.mu.Unlock()
}

func (o *Operations) recordSort(outcome string, duration time.Duration, result tarp.CompactResult) {
	o.mu.Lock()
	defer o.mu.Unlock()
	metric := o.sort[outcome]
	if metric == nil {
		metric = new(durationMetric)
		o.sort[outcome] = metric
	}
	metric.add(duration)
	o.unlinked += uint64(max(result.UnlinkedBytes, 0))
	o.retained = uint64(max(result.PinnedRetiredDataBytes, 0))
}

func (o *Operations) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		output := o.renderMetrics()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write(output)
	})
}

func (o *Operations) renderMetrics() []byte {
	o.collectMu.Lock()
	defer o.collectMu.Unlock()
	var output bytes.Buffer
	type observed struct {
		replica *raftReplica
		value   raftObservation
	}
	var observedReplicas []observed
	var active, unknown, leaders, lag, replicationLag, intents, live, selected, obsolete, segments uint64
	var indexKeys, cacheBytes uint64
	var outboxBytes, pendingCensus uint64
	var pendingBytes, pendingFrames, maxPersistenceLag uint64
	var oldestPending time.Duration
	var minFloor, maxFloor, floorSamples, familySamples, maxFamilyLag uint64
	var minPhase, maxPhase uint64
	var families [len(mvcc.RecordFamilies)]mvcc.FamilyUsage
	for _, replica := range o.node.localReplicas() {
		if replica.raft == nil {
			continue
		}
		stats := replica.raft.OperationalState()
		observedReplicas = append(observedReplicas, observed{replica, raftObservation{stats.Elections, stats.LeaderLosses}})
		active++
		if stats.Leader == 0 || replica.raft.Err() != nil {
			unknown++
		}
		if replica.raft.IsLeader() {
			leaders++
		}
		if stats.Committed > stats.Applied {
			lag = max(lag, stats.Committed-stats.Applied)
		}
		replicationLag = max(replicationLag, stats.MaxReplicaLag)
		if replica.shardState != nil {
			debt := replica.shardState.PersistenceDebt()
			pendingBytes += uint64(debt.Bytes)
			pendingFrames += uint64(debt.Frames)
			maxPersistenceLag = max(maxPersistenceLag, debt.Lag)
			oldestPending = max(oldestPending, debt.Oldest)
			disk := replica.shardState.MaintenanceStats()
			intents += disk.Intents
			if o.node.cfg.Messaging != nil && replica.raft.IsLeader() {
				outboxBytes += disk.OutboxBytes
				if !disk.OutboxReady {
					pendingCensus++
				}
			}
			live += disk.Storage.LiveRecordBytes
			selected += disk.Storage.SelectedDataBytes
			obsolete += disk.Storage.ObsoletePutBytes
			segments += disk.Storage.SelectedSegments
			indexKeys += disk.Storage.LiveKeys
			cacheBytes += disk.Storage.ValueCache.UsedBytes
			if floorSamples == 0 || disk.ReadFloor < minFloor {
				minFloor = disk.ReadFloor
			}
			maxFloor = max(maxFloor, disk.ReadFloor)
			if floorSamples == 0 || disk.PhaseFloor < minPhase {
				minPhase = disk.PhaseFloor
			}
			maxPhase = max(maxPhase, disk.PhaseFloor)
			floorSamples++
			if disk.Families.Applied != 0 {
				familySamples++
				if stats.Applied > disk.Families.Applied {
					maxFamilyLag = max(maxFamilyLag, stats.Applied-disk.Families.Applied)
				}
				for i, usage := range disk.Families.Usage {
					families[i].Records += usage.Records
					families[i].Bytes += usage.Bytes
				}
			}
		}
	}
	o.mu.Lock()
	seen := make(map[*raftReplica]raftObservation, len(observedReplicas))
	for _, now := range observedReplicas {
		before := o.raftObserved[now.replica]
		o.raftElections += now.value.elections - before.elections
		o.raftLosses += now.value.losses - before.losses
		seen[now.replica] = now.value
	}
	o.raftObserved = seen
	writeRequestMetrics(&output, o.rpc, "hitch_store_rpc_requests_total", "hitch_store_rpc_duration_seconds", "operation")
	o.prewriteRejected.write(&output)
	writeRequestMetrics(&output, o.timestamp, "hitch_store_timestamp_requests_total", "hitch_store_timestamp_duration_seconds", "path")
	writeRequestMetrics(&output, o.readBarrier, "", "hitch_store_read_barrier_duration_seconds", "operation")
	const readFallbacks = "hitch_store_read_fallbacks_total"
	writeType(&output, readFallbacks, "counter")
	for _, key := range requestMetricKeys(o.localReadFallbacks) {
		fmt.Fprintf(&output, "%s{operation=%q,reason=%q} %d\n", readFallbacks, key.operation, key.outcome, o.localReadFallbacks[key])
	}
	writeRequestMetrics(&output, o.readTimestamp, "", "hitch_store_read_timestamp_duration_seconds", "operation")
	writeRequestMetrics(&output, o.readFence, "", "hitch_store_read_fence_duration_seconds", "operation")
	writeRequestMetrics(&output, o.readSnapshot, "", "hitch_store_read_snapshot_duration_seconds", "operation")
	writeSortedCounters(&output, "hitch_store_apply_precheck_total", "outcome", o.applyPrecheck)
	const leaderBalanceMetric = "hitch_store_leader_balance_total"
	writeType(&output, leaderBalanceMetric, "counter")
	for _, key := range requestMetricKeys(o.leaderBalance) {
		fmt.Fprintf(&output, "%s{%s} %d\n", leaderBalanceMetric, requestLabels("group", key), o.leaderBalance[key])
	}
	writeSortedCounters(&output, "hitch_store_topology_reports_total", "step", o.topology)
	writeSortedCounters(&output, "hitch_store_split_preflight_total", "outcome", o.splitPreflight)
	writeSortedCounters(&output, "hitch_store_automatic_topology_total", "reason", o.automatic)
	writeSortedCounters(&output, "hitch_store_maintenance_deferred_total", "reason", o.deferrals)
	writeType(&output, "hitch_store_maintenance_duration_seconds", "histogram")
	for _, outcome := range slices.Sorted(maps.Keys(o.sort)) {
		writeHistogram(&output, "hitch_store_maintenance_duration_seconds", "outcome="+strconv.Quote(outcome), o.sort[outcome])
	}
	writeScalar(&output, "hitch_store_maintenance_unlinked_bytes_total", "counter", o.unlinked)
	writeScalar(&output, "hitch_store_maintenance_pinned_retired_bytes", "gauge", o.retained)
	writeScalar(&output, "hitch_store_mvcc_history_pruned_bytes_total", "counter", o.historyReclaimed)
	writeScalar(&output, "hitch_store_mvcc_transaction_metadata_reclaimed_bytes_total", "counter", o.terminalReclaimed)
	writeScalar(&output, "hitch_store_raft_elections_observed_total", "counter", o.raftElections)
	writeScalar(&output, "hitch_store_raft_leader_losses_total", "counter", o.raftLosses)
	o.mu.Unlock()
	writeScalar(&output, "hitch_store_raft_groups", "gauge", active)
	writeScalar(&output, "hitch_store_raft_groups_without_leader", "gauge", unknown)
	writeScalar(&output, "hitch_store_raft_local_leaders", "gauge", leaders)
	writeScalar(&output, "hitch_store_raft_max_apply_lag_entries", "gauge", lag)
	writeScalar(&output, "hitch_store_raft_max_replication_lag_entries", "gauge", replicationLag)
	writeScalar(&output, "hitch_store_unresolved_intents", "gauge", intents)
	writeScalar(&output, "hitch_store_persistence_pending_bytes", "gauge", pendingBytes)
	writeScalar(&output, "hitch_store_persistence_pending_frames", "gauge", pendingFrames)
	writeScalar(&output, "hitch_store_one_phase_local_timestamps_total", "counter", o.node.timestamps.clock.granted.Load())
	writeScalar(&output, "hitch_store_persistence_max_lag_entries", "gauge", maxPersistenceLag)
	const ageMetric = "hitch_store_persistence_oldest_seconds"
	writeType(&output, ageMetric, "gauge")
	fmt.Fprintf(&output, "%s %g\n", ageMetric, oldestPending.Seconds())
	writeScalar(&output, "hitch_store_write_disk_rejected_total", "counter", o.node.admission.diskRejected.Load())
	o.node.admission.writeBacklogMetrics(&output)
	if o.node.cfg.Messaging != nil {
		writeScalar(&output, "hitch_store_outbox_bytes", "gauge", outboxBytes)
		writeScalar(&output, "hitch_store_outbox_unsampled_leaders", "gauge", pendingCensus)
		writeScalar(&output, "hitch_store_outbox_oldest_observed_unix_millis", "gauge", o.node.relayOldest.Load())
		writeScalar(&output, "hitch_store_relay_failed_attempts_total", "counter", o.node.relayFailures.Load())
		writeScalar(&output, "hitch_store_relay_handoffs_total", "counter", o.node.relayHandoffs.Load())
		writeScalar(&output, "hitch_store_relay_scans_total", "counter", o.node.messages.scans.Load())
		writeScalar(&output, "hitch_store_subscription_checks_total", "counter", o.node.messages.checks.Load())
		o.node.messages.budget.metrics(&output)
		writeScalar(&output, "hitch_store_subscription_streams", "gauge", o.node.messages.active())
	}
	poolMetrics := o.node.CachePoolMetrics()
	if o.node.cachePool != nil {
		cacheBytes = uint64(max(poolMetrics.ValueBytes, 0))
	}
	writeScalar(&output, "hitch_store_tarp_live_bytes", "gauge", live)
	writeScalar(&output, "hitch_store_tarp_selected_bytes", "gauge", selected)
	writeScalar(&output, "hitch_store_tarp_obsolete_bytes", "gauge", obsolete)
	writeScalar(&output, "hitch_store_tarp_selected_segments", "gauge", segments)
	writeScalar(&output, "hitch_store_tarp_index_keys", "gauge", indexKeys)
	writeScalar(&output, "hitch_store_tarp_value_cache_bytes", "gauge", cacheBytes)
	writeScalar(&output, "hitch_store_tarp_cache_pool_total_budget_bytes", "gauge", uint64(max(poolMetrics.TotalBudgetBytes, 0)))
	writeScalar(&output, "hitch_store_tarp_cache_pool_value_budget_bytes", "gauge", uint64(max(poolMetrics.ValueBudgetBytes, 0)))
	writeScalar(&output, "hitch_store_tarp_cache_pool_page_budget_bytes", "gauge", uint64(max(poolMetrics.PageBudgetBytes, 0)))
	writeScalar(&output, "hitch_store_tarp_cache_pool_value_bytes", "gauge", uint64(max(poolMetrics.ValueBytes, 0)))
	writeScalar(&output, "hitch_store_tarp_cache_pool_page_bytes", "gauge", uint64(max(poolMetrics.PageBytes, 0)))
	writeScalar(&output, "hitch_store_tarp_cache_pool_value_entries", "gauge", poolMetrics.ValueEntries)
	writeScalar(&output, "hitch_store_tarp_cache_pool_page_entries", "gauge", poolMetrics.PageEntries)
	writeScalar(&output, "hitch_store_tarp_cache_pool_value_hits_total", "counter", poolMetrics.ValueHits)
	writeScalar(&output, "hitch_store_tarp_cache_pool_value_misses_total", "counter", poolMetrics.ValueMisses)
	writeScalar(&output, "hitch_store_tarp_cache_pool_value_evictions_total", "counter", poolMetrics.ValueEvictions)
	writeScalar(&output, "hitch_store_tarp_cache_pool_page_hits_total", "counter", poolMetrics.PageHits)
	writeScalar(&output, "hitch_store_tarp_cache_pool_page_misses_total", "counter", poolMetrics.PageMisses)
	writeScalar(&output, "hitch_store_tarp_cache_pool_page_evictions_total", "counter", poolMetrics.PageEvictions)
	writeScalar(&output, "hitch_store_tarp_cache_pool_active_dbs", "gauge", poolMetrics.ActiveDBs)
	writeType(&output, "hitch_store_mvcc_read_floor", "gauge")
	fmt.Fprintf(&output, "hitch_store_mvcc_read_floor{aggregate=%q} %d\n", "min", minFloor)
	fmt.Fprintf(&output, "hitch_store_mvcc_read_floor{aggregate=%q} %d\n", "max", maxFloor)
	writeType(&output, "hitch_store_mvcc_phase_floor", "gauge")
	fmt.Fprintf(&output, "hitch_store_mvcc_phase_floor{aggregate=%q} %d\n", "min", minPhase)
	fmt.Fprintf(&output, "hitch_store_mvcc_phase_floor{aggregate=%q} %d\n", "max", maxPhase)
	if o.node.catalog != nil {
		floor := o.node.catalog.PhaseFloor()
		writeScalar(&output, "hitch_store_catalog_phase_floor_proposed", "gauge", floor.Through)
		writeScalar(&output, "hitch_store_catalog_phase_floor_certified", "gauge", floor.Certified)
	}
	writeScalar(&output, "hitch_store_mvcc_checkpoint_sampled_replicas", "gauge", familySamples)
	writeScalar(&output, "hitch_store_mvcc_checkpoint_sample_max_lag_entries", "gauge", maxFamilyLag)
	writeType(&output, "hitch_store_mvcc_checkpoint_records", "gauge")
	writeType(&output, "hitch_store_mvcc_checkpoint_bytes", "gauge")
	for i, family := range mvcc.RecordFamilies {
		fmt.Fprintf(&output, "hitch_store_mvcc_checkpoint_records{family=%q} %d\n", family, families[i].Records)
		fmt.Fprintf(&output, "hitch_store_mvcc_checkpoint_bytes{family=%q} %d\n", family, families[i].Bytes)
	}
	heap := [...]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(heap[:])
	writeScalar(&output, "hitch_store_go_heap_objects_bytes", "gauge", heap[0].Value.Uint64())
	if free, err := filesystemFree(o.node.cfg.DataDir); err == nil {
		writeScalar(&output, "hitch_store_disk_available_bytes", "gauge", free)
	}
	if read, written, ok := processDiskIO(); ok {
		writeScalar(&output, "hitch_store_disk_read_bytes_total", "counter", read)
		writeScalar(&output, "hitch_store_disk_written_bytes_total", "counter", written)
	}
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) == nil {
		const name = "process_cpu_seconds_total"
		writeType(&output, name, "counter")
		fmt.Fprintf(&output, "%s %g\n", name, time.Duration(usage.Utime.Nano()+usage.Stime.Nano()).Seconds())
	}
	o.node.raftMetrics.write(&output)
	o.node.raftReadyPersist.write(&output)
	o.node.raftJournalWrites.write(&output)
	o.node.storeWALMetrics.write(&output)
	o.node.raftCheckpoint.write(&output)
	o.node.raftTransport.write(&output)
	writeTarpCommitMetrics(&output, o.node.tarpMetrics.Snapshot())
	recovery := o.node.RecoveryStats()
	o.node.txnRecovery.writeMetrics(&output)
	writeScalar(&output, "hitch_store_recovery_expiry_decisions_total", "counter", recovery.ExpiryDecisions)
	writeScalar(&output, "hitch_store_recovery_completed_total", "counter", recovery.Completed)
	writeScalar(&output, "hitch_store_recovery_failed_attempts_total", "counter", recovery.FailedAttempts)
	writeScalar(&output, "hitch_store_foreground_in_flight", "gauge", uint64(max(o.inflight.Load(), 0)))
	writeScalar(&output, "hitch_store_timestamp_in_flight", "gauge", uint64(max(o.timestampInflight.Load(), 0)))
	activeSort := uint64(0)
	if o.sorting.Load() {
		activeSort = 1
	}
	writeScalar(&output, "hitch_store_maintenance_active", "gauge", activeSort)
	if sampler := o.node.splitSampler; sampler != nil {
		sampler.writeMetrics(&output)
	}
	return output.Bytes()
}

var pressureLabels = func() [mvcc.PressureLimit]string {
	var labels [mvcc.PressureLimit]string
	for mask := mvcc.PersistencePressure(1); mask < mvcc.PressureLimit; mask++ {
		var names []string
		for _, reason := range []struct {
			bit  mvcc.PersistencePressure
			name string
		}{
			{mvcc.PressureFailed, "failed"}, {mvcc.PressureFrames, "frames"},
			{mvcc.PressureBytes, "bytes"}, {mvcc.PressureEntries, "entries"},
			{mvcc.PressureOldest, "oldest"},
		} {
			if mask&reason.bit != 0 {
				names = append(names, reason.name)
			}
		}
		labels[mask] = strings.Join(names, "+")
	}
	return labels
}()

func (a *writeAdmission) writeBacklogMetrics(output *bytes.Buffer) {
	const name = "hitch_store_write_backlog_rejected_by_reason_total"
	writeType(output, name, "counter")
	// Each rejection hits one bucket. Sum exactly the values exposed in
	// this scrape, even if admission proceeds while metrics are rendered.
	var total uint64
	for mask := mvcc.PersistencePressure(1); mask < mvcc.PressureLimit; mask++ {
		count := a.queueRejected[mask].Load()
		total += count
		fmt.Fprintf(output, "%s{reasons=%q} %d\n", name, pressureLabels[mask], count)
	}
	writeScalar(output, "hitch_store_write_backlog_rejected_total", "counter", total)
}

func requestMetricKeys[V any](data map[rpcMetricKey]V) []rpcMetricKey {
	return slices.SortedFunc(maps.Keys(data), func(a, b rpcMetricKey) int {
		if a.operation != b.operation {
			return strings.Compare(a.operation, b.operation)
		}
		return strings.Compare(a.outcome, b.outcome)
	})
}

func writeRequestMetrics(output *bytes.Buffer, data map[rpcMetricKey]*durationMetric, count, duration, label string) {
	keys := requestMetricKeys(data)
	if count != "" {
		writeType(output, count, "counter")
		for _, key := range keys {
			fmt.Fprintf(output, "%s{%s} %d\n", count, requestLabels(label, key), data[key].count)
		}
	}
	writeType(output, duration, "histogram")
	for _, key := range keys {
		writeHistogram(output, duration, requestLabels(label, key), data[key])
	}
}

func requestLabels(label string, key rpcMetricKey) string {
	return label + "=" + strconv.Quote(key.operation) + ",outcome=" + strconv.Quote(key.outcome)
}

func writeSortedCounters(output *bytes.Buffer, name, label string, counters map[string]uint64) {
	writeType(output, name, "counter")
	for _, key := range slices.Sorted(maps.Keys(counters)) {
		fmt.Fprintf(output, "%s{%s=%q} %d\n", name, label, key, counters[key])
	}
}

func writeHistogram(output *bytes.Buffer, name, labels string, metric *durationMetric) {
	var cumulative uint64
	for i, bound := range durationBounds {
		cumulative += metric.buckets[i]
		fmt.Fprintf(output, "%s_bucket{%s,le=%q} %d\n", name, labels,
			strconv.FormatFloat(bound, 'g', -1, 64), cumulative)
	}
	fmt.Fprintf(output, "%s_bucket{%s,le=\"+Inf\"} %d\n", name, labels, metric.count)
	fmt.Fprintf(output, "%s_sum{%s} %g\n", name, labels, metric.seconds)
	fmt.Fprintf(output, "%s_count{%s} %d\n", name, labels, metric.count)
}

func writeType(output *bytes.Buffer, name, kind string) {
	fmt.Fprintf(output, "# TYPE %s %s\n", name, kind)
}

func writeScalar(output *bytes.Buffer, name, kind string, value uint64) {
	writeType(output, name, kind)
	fmt.Fprintf(output, "%s %d\n", name, value)
}
