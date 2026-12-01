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

	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

type raftGroupRole int

const (
	raftCatalog raftGroupRole = iota
	raftData
	raftGroupRoles
)

var raftGroups = [raftGroupRoles]string{"catalog", "data"}
var raftProposalPhases = [...]string{"queue", "commit", "apply"}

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
