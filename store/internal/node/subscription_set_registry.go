package node

import cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"

type subscriptionPartition struct {
	keyspace, topic string
	partition       uint32
}

func partitionOf(topic *cluster.TopicPartition) subscriptionPartition {
	return subscriptionPartition{topic.GetKeyspace(), topic.GetTopicId(), topic.GetPartition()}
}

// Protected by messageSignals.mu. The channel has one slot per member,
// and taking a notice resets its bit before the next serialized check.
func (w *subscriptionWaiter) notice() {
	if !w.signaled {
		w.signaled = true
		w.notices <- w
	}
}

func (m *messageSignals) consumed(w *subscriptionWaiter) {
	m.mu.Lock()
	w.signaled = false
	m.mu.Unlock()
}

// Count a stream before reading its opening envelope. Bound per-member
// metadata independently from the number of active transport streams.
func (m *messageSignals) admitSet() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.streams)+m.sets >= maxSubscriptionStreams {
		return false
	}
	m.sets++
	return true
}

func (m *messageSignals) attachSet(members []setMember) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(members) > maxSetMembers*8-m.members {
		return false
	}
	for i := range members {
		w := &members[i].waiter
		key := partitionOf(w.topic)
		if m.byPartition[key] == nil {
			m.byPartition[key] = make(map[*subscriptionWaiter]struct{})
		}
		m.byPartition[key][w] = struct{}{}
	}
	m.members += len(members)
	return true
}

func (m *messageSignals) removeSet(members []setMember) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range members {
		w := &members[i].waiter
		key := partitionOf(w.topic)
		delete(m.byPartition[key], w)
		if len(m.byPartition[key]) == 0 {
			delete(m.byPartition, key)
		}
	}
	m.members -= len(members)
	m.sets--
}
