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
	if !m.budget.take(subscriptionUsage{streams: 1, bytes: streamCharge}) {
		return false
	}
	m.mu.Lock()
	m.sets++
	m.mu.Unlock()
	return true
}

// Charge each page before allocating and registering the member table.
func (m *messageSignals) stage(count int, payload uint32) (subscriptionUsage, bool) {
	charge := subscriptionUsage{members: uint64(count), bytes: memberCharge*uint64(count) + uint64(payload)}
	return charge, m.budget.take(charge)
}

func (m *messageSignals) attachSet(members []setMember) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range members {
		w := &members[i].waiter
		key := partitionOf(w.topic)
		if m.byPartition[key] == nil {
			m.byPartition[key] = make(map[*subscriptionWaiter]struct{})
		}
		m.byPartition[key][w] = struct{}{}
	}
	m.members += len(members)
}

func (m *messageSignals) removeSet(members []setMember, staged subscriptionUsage) {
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
	staged.streams = 1
	staged.bytes += streamCharge
	m.budget.release(staged)
}
