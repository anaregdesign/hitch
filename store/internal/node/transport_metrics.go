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

type raftTransportMetrics struct {
	mu       sync.Mutex
	queued   [raftGroupRoles]durationMetric
	rejected [raftGroupRoles][peerOfferResults]uint64
	messages [raftGroupRoles]uint64
	sent     map[rpcMetricKey]durationMetric
	admitted map[rpcMetricKey]durationMetric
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

func (m *raftTransportMetrics) observeSend(batch []*cluster.RaftMessage, outcome string, elapsed time.Duration) {
	var messages [raftGroupRoles]uint64
	for _, message := range batch {
		messages[raftRole(message.ShardId)]++
	}
	group := "mixed"
	if messages[raftCatalog] == 0 {
		group = raftGroups[raftData]
	} else if messages[raftData] == 0 {
		group = raftGroups[raftCatalog]
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sent == nil {
		m.sent = make(map[rpcMetricKey]durationMetric)
	}
	for role, count := range messages {
		m.messages[role] += count
	}
	key := rpcMetricKey{group, outcome}
	metric := m.sent[key]
	metric.add(elapsed)
	m.sent[key] = metric
}

func (m *raftTransportMetrics) observeAdmission(role raftGroupRole, outcome string, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.admitted == nil {
		m.admitted = make(map[rpcMetricKey]durationMetric)
	}
	key := rpcMetricKey{raftGroups[role], outcome}
	metric := m.admitted[key]
	metric.add(elapsed)
	m.admitted[key] = metric
}

func (m *raftTransportMetrics) write(output *bytes.Buffer) {
	const queue = "hitch_store_raft_peer_queue_duration_seconds"
	const rejections = "hitch_store_raft_peer_queue_rejections_total"
	const messageCount = "hitch_store_raft_peer_messages_attempted_total"
	m.mu.Lock()
	queued, rejected, messages := m.queued, m.rejected, m.messages
	sent := make(map[rpcMetricKey]*durationMetric, len(m.sent))
	for key, metric := range m.sent {
		sent[key] = &metric
	}
	admitted := make(map[rpcMetricKey]*durationMetric, len(m.admitted))
	for key, metric := range m.admitted {
		admitted[key] = &metric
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
	writeType(output, messageCount, "counter")
	for role, group := range raftGroups {
		fmt.Fprintf(output, "%s{group=%q} %d\n", messageCount, group, messages[role])
	}
	writeRequestMetrics(output, sent, "", "hitch_store_raft_peer_send_duration_seconds", "group")
	writeRequestMetrics(output, admitted, "", "hitch_store_raft_peer_admission_duration_seconds", "group")
}
