package node

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

type raftGroupRole int

const (
	raftCatalog raftGroupRole = iota
	raftShard
	raftGroupRoles
)

var raftGroups = [raftGroupRoles]string{"catalog", "data"}
var raftProposalPhases = [...]string{"queue", "quorum", "post_quorum_persist", "commit", "apply", "apply_sync"}
var raftStorageOutcomes = [...]string{"ok", "error"}

var walDurationBounds = [...]float64{0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.003, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10}
var walBatchRequestBounds = [...]uint64{1, 2, 4, 8, 16, 24, 32, 64}

type walDurationMetric struct {
	count   uint64
	seconds float64
	buckets [len(walDurationBounds)]uint64
}

func (m *walDurationMetric) add(duration time.Duration) {
	seconds := duration.Seconds()
	m.count++
	m.seconds += seconds
	for i, bound := range walDurationBounds {
		if seconds <= bound {
			m.buckets[i]++
			return
		}
	}
}

func writeWALHistogram(output *bytes.Buffer, name, labels string, metric *walDurationMetric) {
	var cumulative uint64
	for i, bound := range walDurationBounds {
		cumulative += metric.buckets[i]
		fmt.Fprintf(output, "%s_bucket{%s,le=%q} %d\n", name, labels,
			strconv.FormatFloat(bound, 'g', -1, 64), cumulative)
	}
	fmt.Fprintf(output, "%s_bucket{%s,le=\"+Inf\"} %d\n", name, labels, metric.count)
	fmt.Fprintf(output, "%s_sum{%s} %g\n", name, labels, metric.seconds)
	fmt.Fprintf(output, "%s_count{%s} %d\n", name, labels, metric.count)
}

type walCountMetric struct {
	count   uint64
	sum     uint64
	buckets [len(walBatchRequestBounds)]uint64
}

func (m *walCountMetric) add(n uint64) {
	m.count++
	m.sum += n
	for i, bound := range walBatchRequestBounds {
		if n <= bound {
			m.buckets[i]++
			return
		}
	}
}

func writeWALCountHistogram(output *bytes.Buffer, name string, metric *walCountMetric) {
	var cumulative uint64
	for i, bound := range walBatchRequestBounds {
		cumulative += metric.buckets[i]
		fmt.Fprintf(output, "%s_bucket{le=%q} %d\n", name, strconv.FormatUint(bound, 10), cumulative)
	}
	fmt.Fprintf(output, "%s_bucket{le=\"+Inf\"} %d\n", name, metric.count)
	fmt.Fprintf(output, "%s_sum %d\n", name, metric.sum)
	fmt.Fprintf(output, "%s_count %d\n", name, metric.count)
}

type raftProposalMetrics struct {
	mu     sync.Mutex
	phases [raftGroupRoles][len(raftProposalPhases)]walDurationMetric
}

func (m *raftProposalMetrics) observer(group raftGroupRole) func(consensus.ProposalTimings) {
	return func(timings consensus.ProposalTimings) {
		m.mu.Lock()
		defer m.mu.Unlock()
		for phase, elapsed := range [...]time.Duration{
			timings.Queue,
			timings.Quorum,
			timings.PostQuorumPersist,
			timings.Commit,
			timings.Apply,
			timings.ApplySync,
		} {
			m.phases[group][phase].add(elapsed)
		}
	}
}

func (m *raftProposalMetrics) write(output *bytes.Buffer) {
	const name = "hitch_store_raft_proposal_duration_seconds"
	m.mu.Lock()
	phases := m.phases
	m.mu.Unlock()
	writeType(output, name, "histogram")
	for group, groupName := range raftGroups {
		for phase, phaseName := range raftProposalPhases {
			metric := &phases[group][phase]
			if metric.count != 0 {
				labels := fmt.Sprintf("group=%q,phase=%q", groupName, phaseName)
				writeWALHistogram(output, name, labels, metric)
			}
		}
	}
}

var raftJournalWriteKinds = [...]string{
	consensus.JournalWriteEntries:             "entries",
	consensus.JournalWriteHardStateMustSync:   "hard_state_must_sync",
	consensus.JournalWriteHardStateCommitOnly: "hard_state_commit_only",
	consensus.JournalWriteConfState:           "conf_state",
	consensus.JournalWriteApplied:             "applied",
	consensus.JournalWriteSnapshot:            "snapshot",
	consensus.JournalWriteCompact:             "compact",
}

var raftJournalWriteActions = [...]string{"synced", "deferred"}

type raftJournalWriteMetrics struct {
	mu     sync.Mutex
	counts [raftGroupRoles][len(raftJournalWriteKinds)][len(raftJournalWriteActions)]uint64
}

func (m *raftJournalWriteMetrics) observer(group raftGroupRole) func(consensus.JournalWriteKind, bool) {
	return func(kind consensus.JournalWriteKind, synced bool) {
		action := 0
		if !synced {
			action = 1
		}
		m.mu.Lock()
		m.counts[group][kind][action]++
		m.mu.Unlock()
	}
}

func (m *raftJournalWriteMetrics) write(output *bytes.Buffer) {
	const name = "hitch_store_raft_journal_writes_total"
	m.mu.Lock()
	counts := m.counts
	m.mu.Unlock()
	writeType(output, name, "counter")
	for group, groupName := range raftGroups {
		for kind, kindName := range raftJournalWriteKinds {
			for action, actionName := range raftJournalWriteActions {
				if value := counts[group][kind][action]; value != 0 {
					fmt.Fprintf(output, "%s{group=%q,kind=%q,action=%q} %d\n",
						name, groupName, kindName, actionName, value)
				}
			}
		}
	}
}

var storeWALModes = [...]string{"urgent", "batchable"}
var storeWALRequestPhases = [...]string{"queue", "coalesce", "sync"}
var storeWALTriggers = [...]string{
	consensus.StoreWALTriggerImmediate: "immediate",
	consensus.StoreWALTriggerUrgent:    "urgent",
	consensus.StoreWALTriggerTarget:    "target",
	consensus.StoreWALTriggerTimer:     "timer",
}

type storeWALMetrics struct {
	mu            sync.Mutex
	requestsTotal [len(storeWALModes)][len(raftStorageOutcomes)]uint64
	requestPhases [len(storeWALModes)][len(storeWALRequestPhases)]walDurationMetric
	batchesTotal  [len(storeWALTriggers)][len(raftStorageOutcomes)]uint64
	batchSync     [len(storeWALTriggers)][len(raftStorageOutcomes)]walDurationMetric
	batchRequests walCountMetric
}

func (m *storeWALMetrics) observer() consensus.StoreWALObserver {
	return func(sample consensus.StoreWALBatchSample) {
		outcome := 0
		if !sample.OK {
			outcome = 1
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		m.batchesTotal[sample.Trigger][outcome]++
		m.batchSync[sample.Trigger][outcome].add(sample.Sync)
		m.batchRequests.add(uint64(len(sample.Requests)))
		for _, req := range sample.Requests {
			mode := 0
			if req.Batchable {
				mode = 1
			}
			m.requestsTotal[mode][outcome]++
			m.requestPhases[mode][0].add(req.Queue)
			m.requestPhases[mode][1].add(req.Coalesce)
			m.requestPhases[mode][2].add(req.Sync)
		}
	}
}

func (m *storeWALMetrics) write(output *bytes.Buffer) {
	m.mu.Lock()
	requestsTotal := m.requestsTotal
	requestPhases := m.requestPhases
	batchesTotal := m.batchesTotal
	batchSync := m.batchSync
	batchRequests := m.batchRequests
	m.mu.Unlock()

	const reqTotalName = "hitch_store_wal_requests_total"
	writeType(output, reqTotalName, "counter")
	for mode, modeName := range storeWALModes {
		for outcome, outcomeName := range raftStorageOutcomes {
			if value := requestsTotal[mode][outcome]; value != 0 {
				fmt.Fprintf(output, "%s{mode=%q,outcome=%q} %d\n", reqTotalName, modeName, outcomeName, value)
			}
		}
	}

	const batchTotalName = "hitch_store_wal_batches_total"
	writeType(output, batchTotalName, "counter")
	for trigger, triggerName := range storeWALTriggers {
		for outcome, outcomeName := range raftStorageOutcomes {
			if value := batchesTotal[trigger][outcome]; value != 0 {
				fmt.Fprintf(output, "%s{trigger=%q,outcome=%q} %d\n", batchTotalName, triggerName, outcomeName, value)
			}
		}
	}

	const reqDurName = "hitch_store_wal_request_duration_seconds"
	writeType(output, reqDurName, "histogram")
	for mode, modeName := range storeWALModes {
		for phase, phaseName := range storeWALRequestPhases {
			if metric := &requestPhases[mode][phase]; metric.count != 0 {
				labels := fmt.Sprintf("mode=%q,phase=%q", modeName, phaseName)
				writeWALHistogram(output, reqDurName, labels, metric)
			}
		}
	}

	const syncDurName = "hitch_store_wal_sync_duration_seconds"
	writeType(output, syncDurName, "histogram")
	for trigger, triggerName := range storeWALTriggers {
		for outcome, outcomeName := range raftStorageOutcomes {
			if metric := &batchSync[trigger][outcome]; metric.count != 0 {
				labels := fmt.Sprintf("trigger=%q,outcome=%q", triggerName, outcomeName)
				writeWALHistogram(output, syncDurName, labels, metric)
			}
		}
	}

	const batchReqName = "hitch_store_wal_batch_requests"
	writeType(output, batchReqName, "histogram")
	if batchRequests.count != 0 {
		writeWALCountHistogram(output, batchReqName, &batchRequests)
	}
}

var raftReadyPersistKinds = [...]string{
	consensus.ReadyPersistHardState: "hard_state",
	consensus.ReadyPersistEntries:   "entries",
	consensus.ReadyPersistSnapshot:  "snapshot",
}

type raftReadyPersistMetrics struct {
	mu    sync.Mutex
	kinds [raftGroupRoles][len(raftReadyPersistKinds)][len(raftStorageOutcomes)]durationMetric
}

func (m *raftReadyPersistMetrics) observer(group raftGroupRole) func(consensus.ReadyPersistKind, time.Duration, bool) {
	return func(kind consensus.ReadyPersistKind, elapsed time.Duration, ok bool) {
		outcome := 0
		if !ok {
			outcome = 1
		}
		m.mu.Lock()
		m.kinds[group][kind][outcome].add(elapsed)
		m.mu.Unlock()
	}
}

func (m *raftReadyPersistMetrics) write(output *bytes.Buffer) {
	const name = "hitch_store_raft_ready_persist_duration_seconds"
	m.mu.Lock()
	kinds := m.kinds
	m.mu.Unlock()
	writeType(output, name, "histogram")
	for group, groupName := range raftGroups {
		for kind, kindName := range raftReadyPersistKinds {
			for outcome, outcomeName := range raftStorageOutcomes {
				if metric := &kinds[group][kind][outcome]; metric.count != 0 {
					labels := fmt.Sprintf("group=%q,kind=%q,outcome=%q", groupName, kindName, outcomeName)
					writeHistogram(output, name, labels, metric)
				}
			}
		}
	}
}

var raftCheckpointPhases = [...]string{
	consensus.CheckpointCapture: "capture", consensus.CheckpointPersist: "persist",
	consensus.CheckpointSend: "send", consensus.CheckpointInstall: "install", consensus.CheckpointSeed: "seed",
}

type raftCheckpointMetrics struct {
	mu     sync.Mutex
	phases [raftGroupRoles][len(raftCheckpointPhases)][len(raftStorageOutcomes)]durationMetric
	sizes  [raftGroupRoles][len(raftCheckpointPhases)]uint64
}

func (m *raftCheckpointMetrics) size(group raftGroupRole, phase consensus.CheckpointPhase, size uint64) {
	m.mu.Lock()
	m.sizes[group][phase] = max(m.sizes[group][phase], size)
	m.mu.Unlock()
}

func (m *raftCheckpointMetrics) observer(group raftGroupRole) func(consensus.CheckpointPhase, time.Duration, bool) {
	return func(phase consensus.CheckpointPhase, elapsed time.Duration, ok bool) {
		outcome := 0
		if !ok {
			outcome = 1
		}
		m.mu.Lock()
		m.phases[group][phase][outcome].add(elapsed)
		m.mu.Unlock()
	}
}

func (m *raftCheckpointMetrics) write(output *bytes.Buffer) {
	const name = "hitch_store_raft_checkpoint_duration_seconds"
	m.mu.Lock()
	phases := m.phases
	sizes := m.sizes
	m.mu.Unlock()
	writeType(output, name, "histogram")
	for group, groupName := range raftGroups {
		for phase, phaseName := range raftCheckpointPhases {
			for outcome, outcomeName := range raftStorageOutcomes {
				metric := &phases[group][phase][outcome]
				if metric.count != 0 {
					labels := fmt.Sprintf("group=%q,phase=%q,outcome=%q", groupName, phaseName, outcomeName)
					writeHistogram(output, name, labels, metric)
				}
			}
		}
	}
	const bytesMetric = "hitch_store_snapshot_size_bytes"
	writeType(output, bytesMetric, "gauge")
	for group, groupName := range raftGroups {
		for phase, phaseName := range raftCheckpointPhases {
			if value := sizes[group][phase]; value != 0 {
				fmt.Fprintf(output, "%s{group=%q,phase=%q} %d\n", bytesMetric, groupName, phaseName, value)
			}
		}
	}
}

func writeTarpCommitMetrics(output *bytes.Buffer, stats telemetry.TarpStats) {
	const name = "hitch_store_tarp_commit_duration_seconds"
	writeType(output, name, "histogram")
	keys := slices.SortedFunc(maps.Keys(stats.Series), func(a, b telemetry.TarpLabels) int {
		return cmp.Or(cmp.Compare(a.Group, b.Group), cmp.Compare(a.Database, b.Database), cmp.Compare(a.Phase, b.Phase),
			cmp.Compare(a.Path, b.Path), cmp.Compare(a.Outcome, b.Outcome))
	})
	for _, key := range keys {
		metric := stats.Series[key]
		labels := fmt.Sprintf("group=%q,database=%q,phase=%q,path=%q,outcome=%q", key.Group, key.Database, key.Phase, key.Path, key.Outcome)
		for i, bound := range stats.Bounds {
			fmt.Fprintf(output, "%s_bucket{%s,le=%q} %d\n", name, labels,
				strconv.FormatFloat(bound.Seconds(), 'g', -1, 64), metric.Buckets[i])
		}
		fmt.Fprintf(output, "%s_bucket{%s,le=\"+Inf\"} %d\n", name, labels, metric.Count)
		fmt.Fprintf(output, "%s_sum{%s} %g\n", name, labels, float64(metric.TotalNanoseconds)/float64(time.Second))
		fmt.Fprintf(output, "%s_count{%s} %d\n", name, labels, metric.Count)
	}
}
