package node

import (
	"context"
	"slices"
	"sync"
	"time"
)

const (
	peerQueueBytes        = 32 << 20
	peerQueueMessages     = 256
	peerRoleReservedBytes = maxInternal
	peerRoleReservedItems = 32
	peerDataGroupBytes    = peerQueueBytes / 2
	peerDataGroupMessages = peerQueueMessages / 2
	peerDataDispatchers   = 2
)

type peerOfferResult int

const (
	peerOfferAccepted peerOfferResult = iota
	peerOfferByteLimit
	peerOfferMessageLimit
	peerOfferResults
	peerOfferClosed
)

type peerGroupQueue struct {
	pending []delivery
	bytes   int
	items   int
	sending bool
}

// raftPeerQueue shares a destination's budget across groups and includes
// messages in flight. Ready groups rotate after each batch and have at
// most one worker. The catalog has a worker independent of data traffic.
type raftPeerQueue struct {
	mu            sync.Mutex
	maxBatchBytes int
	groups        map[uint64]*peerGroupQueue
	ready         [raftGroupRoles][]*peerGroupQueue
	notify        [raftGroupRoles]chan struct{}
	bytes         [raftGroupRoles]int
	items         [raftGroupRoles]int
	closed        bool
}

func newRaftPeerQueue(maxBatchBytes int) *raftPeerQueue {
	return &raftPeerQueue{
		maxBatchBytes: maxBatchBytes,
		groups:        make(map[uint64]*peerGroupQueue),
		notify:        [raftGroupRoles]chan struct{}{make(chan struct{}, 1), make(chan struct{}, 1)},
	}
}

func (q *raftPeerQueue) offer(item delivery) peerOfferResult {
	role := raftRole(item.group)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return peerOfferClosed
	}
	group := q.groups[item.group]
	if item.size > q.maxBatchBytes || item.size > peerQueueBytes-q.bytes[raftCatalog]-q.bytes[raftData] ||
		item.size > peerQueueBytes-peerRoleReservedBytes-q.bytes[role] ||
		(role == raftData && group != nil && item.size > peerDataGroupBytes-group.bytes) {
		return peerOfferByteLimit
	}
	if q.items[raftCatalog]+q.items[raftData] >= peerQueueMessages ||
		q.items[role] >= peerQueueMessages-peerRoleReservedItems ||
		(role == raftData && group != nil && group.items >= peerDataGroupMessages) {
		return peerOfferMessageLimit
	}
	if group == nil {
		group = new(peerGroupQueue)
		q.groups[item.group] = group
	}
	if len(group.pending) == 0 && !group.sending {
		q.ready[role] = append(q.ready[role], group)
		q.signal(role)
	}
	item.queuedAt = time.Now()
	group.pending = append(group.pending, item)
	group.bytes += item.size
	group.items++
	q.bytes[role] += item.size
	q.items[role]++
	return peerOfferAccepted
}

func (q *raftPeerQueue) take(ctx context.Context, role raftGroupRole, batch []delivery) int {
	for ctx.Err() == nil {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return 0
		}
		if ready := q.ready[role]; len(ready) != 0 {
			group := ready[0]
			q.ready[role] = slices.Delete(ready, 0, 1)
			group.sending = true
			count, remaining := 0, q.maxBatchBytes
			for count < len(batch) && count < len(group.pending) && group.pending[count].size <= remaining {
				remaining -= group.pending[count].size
				count++
			}
			copy(batch, group.pending[:count])
			group.pending = slices.Delete(group.pending, 0, count)
			if len(q.ready[role]) != 0 {
				q.signal(role)
			}
			q.mu.Unlock()
			return count
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0
		case <-q.notify[role]:
		}
	}
	return 0
}

func (q *raftPeerQueue) complete(batch []delivery) {
	groupID := batch[0].group
	role := raftRole(groupID)
	var bytes int
	for _, item := range batch {
		bytes += item.size
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	group := q.groups[groupID]
	group.sending = false
	group.bytes -= bytes
	group.items -= len(batch)
	q.bytes[role] -= bytes
	q.items[role] -= len(batch)
	if len(group.pending) == 0 {
		delete(q.groups, groupID)
		return
	}
	q.ready[role] = append(q.ready[role], group)
	q.signal(role)
}

func (q *raftPeerQueue) signal(role raftGroupRole) {
	select {
	case q.notify[role] <- struct{}{}:
	default:
	}
}

func (q *raftPeerQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.groups = nil
	q.ready = [raftGroupRoles][]*peerGroupQueue{}
	q.bytes = [raftGroupRoles]int{}
	q.items = [raftGroupRoles]int{}
}
