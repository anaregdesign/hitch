package node

import (
	"bytes"
	"fmt"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

func raftRole(group uint64) raftGroupRole {
	if group == catalogID {
		return raftCatalog
	}
	return raftData
}

func batchGroup(messages []*cluster.RaftMessage) string {
	role := raftRole(messages[0].ShardId)
	for _, message := range messages[1:] {
		if raftRole(message.ShardId) != role {
			return "mixed"
		}
	}
	return raftGroups[role]
}

type raftTransportMetrics struct {
	mu       sync.Mutex
	queued   [raftGroupRoles]durationMetric
	rejected [raftGroupRoles][peerOfferResults]uint64
	sent     map[rpcMetricKey]durationMetric
}

func (m *raftTransportMetrics) observeQueue(role raftGroupRole, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queued[role].add(elapsed)
}

func (m *raftTransportMetrics) reject(role raftGroupRole, reason peerOfferResult) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rejected[role][reason]++
}

func (m *raftTransportMetrics) observeSend(group, outcome string, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sent == nil {
		m.sent = make(map[rpcMetricKey]durationMetric)
	}
	key := rpcMetricKey{group, outcome}
	metric := m.sent[key]
	metric.add(elapsed)
	m.sent[key] = metric
}

func (m *raftTransportMetrics) write(output *bytes.Buffer) {
	const queue = "hitch_store_raft_peer_queue_duration_seconds"
	const rejections = "hitch_store_raft_peer_queue_rejections_total"
	m.mu.Lock()
	queued, rejected := m.queued, m.rejected
	sent := make(map[rpcMetricKey]*durationMetric, len(m.sent))
	for key, metric := range m.sent {
		sent[key] = &metric
	}
	m.mu.Unlock()
	writeType(output, queue, "histogram")
	for role, group := range raftGroups {
		if queued[role].count != 0 {
			writeHistogram(output, queue, fmt.Sprintf("group=%q", group), &queued[role])
		}
	}
	writeType(output, rejections, "counter")
	for role, group := range raftGroups {
		fmt.Fprintf(output, "%s{group=%q,reason=\"byte_limit\"} %d\n", rejections, group, rejected[role][peerOfferByteLimit])
		fmt.Fprintf(output, "%s{group=%q,reason=\"message_limit\"} %d\n", rejections, group, rejected[role][peerOfferMessageLimit])
	}
	writeRequestMetrics(output, sent, "", "hitch_store_raft_peer_send_duration_seconds", "group")
}
