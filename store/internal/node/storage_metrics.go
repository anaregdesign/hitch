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
var raftProposalPhases = [...]string{"queue", "commit", "apply"}
var raftStorageOutcomes = [...]string{"ok", "error"}

type raftProposalMetrics struct {
	mu     sync.Mutex
	phases [raftGroupRoles][len(raftProposalPhases)]durationMetric
}

func (m *raftProposalMetrics) observer(group raftGroupRole) func(time.Duration, time.Duration, time.Duration) {
	return func(queue, commit, apply time.Duration) {
		m.mu.Lock()
		defer m.mu.Unlock()
		for phase, elapsed := range [...]time.Duration{queue, commit, apply} {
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
				writeHistogram(output, name, labels, metric)
			}
		}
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
