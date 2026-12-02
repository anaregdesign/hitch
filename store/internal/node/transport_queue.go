package node

import (
	"context"
	"slices"
	"sync"
	"time"
)

const (
	peerQueueBytes         = 32 << 20
	peerQueueMessages      = 256
	peerRoleReservedBytes  = maxInternal
	peerRoleReservedItems  = 32
	peerShardGroupBytes    = peerQueueBytes / 2
	peerShardGroupMessages = peerQueueMessages / 2
	// The default Raft heartbeat interval is two 50 ms ticks.
	peerStandbyAfter = 100 * time.Millisecond
)

type peerDispatchLane uint8

const (
	peerCatalogLane peerDispatchLane = iota
	peerShardLane
	peerStandbyLane
)

func (lane peerDispatchLane) role() raftGroupRole {
	if lane == peerCatalogLane {
		return raftCatalog
	}
	return raftShard
}

type peerOfferResult int

const (
	peerOfferAccepted peerOfferResult = iota
	peerOfferByteLimit
	peerOfferMessageLimit
	peerOfferResults
	peerOfferClosed
	peerOfferRetired
)

type peerGroupQueue struct {
	replicaID uint64
	pending   []delivery
	bytes     int
	items     int
	sending   bool
}

// raftPeerQueue shares a destination's budget across ready and in-flight
// work. A shard worker may take multiple ready shard Raft groups without
// waiting to fill the batch. Each group remains in flight until the shared
// RPC returns. A separate worker serves the catalog Raft group. The standby
// shard worker takes work when the primary shard RPC exceeds one heartbeat.
type raftPeerQueue struct {
	mu            sync.Mutex
	maxBatchBytes int
	groups        map[uint64]*peerGroupQueue
	ready         [raftGroupRoles][]*peerGroupQueue
	notify        [raftGroupRoles]chan struct{}
	standbyWake   chan struct{}
	primarySince  time.Time
	bytes         [raftGroupRoles]int
	items         [raftGroupRoles]int
	closed        bool
}

func newRaftPeerQueue(maxBatchBytes int) *raftPeerQueue {
	return &raftPeerQueue{
		maxBatchBytes: maxBatchBytes,
		groups:        make(map[uint64]*peerGroupQueue),
		notify:        [raftGroupRoles]chan struct{}{make(chan struct{}, 1), make(chan struct{}, 1)},
		standbyWake:   make(chan struct{}, 1),
	}
}

func (q *raftPeerQueue) offer(item delivery) peerOfferResult {
	role := raftRole(item.group)
	replicaID := item.msg.GetFrom()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return peerOfferClosed
	}
	group := q.groups[item.group]
	if group != nil && replicaID != group.replicaID {
		if replicaID < group.replicaID {
			return peerOfferRetired
		}
		// Catalog assignments advance replica IDs. Release the retired queue
		// before checking admission for its replacement. If a batch is still
		// running, retain its charges and serialize through its completion.
		q.discardPending(role, group)
		group.replicaID = replicaID
		if !group.sending {
			delete(q.groups, item.group)
			group = nil
		}
	}
	if item.size > q.maxBatchBytes || item.size > peerQueueBytes-q.bytes[raftCatalog]-q.bytes[raftShard] ||
		item.size > peerQueueBytes-peerRoleReservedBytes-q.bytes[role] ||
		(role == raftShard && group != nil && item.size > peerShardGroupBytes-group.bytes) {
		return peerOfferByteLimit
	}
	if q.items[raftCatalog]+q.items[raftShard] >= peerQueueMessages ||
		q.items[role] >= peerQueueMessages-peerRoleReservedItems ||
		(role == raftShard && group != nil && group.items >= peerShardGroupMessages) {
		return peerOfferMessageLimit
	}
	if group == nil {
		group = &peerGroupQueue{replicaID: replicaID}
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

func (q *raftPeerQueue) discardPending(role raftGroupRole, group *peerGroupQueue) {
	var bytes int
	for _, item := range group.pending {
		bytes += item.size
	}
	items := len(group.pending)
	group.pending = nil
	group.bytes -= bytes
	group.items -= items
	q.bytes[role] -= bytes
	q.items[role] -= items
	if !group.sending {
		q.ready[role] = slices.DeleteFunc(q.ready[role], func(queued *peerGroupQueue) bool { return queued == group })
	}
}

func (q *raftPeerQueue) take(ctx context.Context, lane peerDispatchLane, batch []delivery) int {
	if lane == peerStandbyLane {
		return q.takeStandby(ctx, batch)
	}
	role := lane.role()
	for ctx.Err() == nil {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return 0
		}
		if len(q.ready[role]) != 0 {
			count := q.takeReady(role, batch)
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

func (q *raftPeerQueue) takeStandby(ctx context.Context, batch []delivery) int {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for ctx.Err() == nil {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return 0
		}
		if len(q.ready[raftShard]) == 0 || q.primarySince.IsZero() {
			q.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-q.standbyWake:
			}
			continue
		}
		remaining := time.Until(q.primarySince.Add(peerStandbyAfter))
		if remaining <= 0 {
			count := q.takeReady(raftShard, batch)
			q.mu.Unlock()
			return count
		}
		q.mu.Unlock()
		if timer == nil {
			timer = time.NewTimer(remaining)
		} else {
			timer.Reset(remaining)
		}
		// A replacement primary RPC can only move this deadline later. Check
		// the current RPC again at expiry instead of rearming for every offer.
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	return 0
}

// takeReady is called with q.mu held, after checking the worker's eligibility.
func (q *raftPeerQueue) takeReady(role raftGroupRole, batch []delivery) int {
	ready := q.ready[role]
	count, remaining := 0, q.maxBatchBytes
	groupsTaken := 0
	for _, group := range ready {
		if count == len(batch) || group.pending[0].size > remaining {
			break
		}
		group.sending = true
		groupsTaken++
		var entries int
		for count < len(batch) && entries < len(group.pending) && group.pending[entries].size <= remaining {
			entry := group.pending[entries]
			remaining -= entry.size
			batch[count] = entry
			count++
			entries++
		}
		group.pending = slices.Delete(group.pending, 0, entries)
	}
	q.ready[role] = slices.Delete(ready, 0, groupsTaken)
	if len(q.ready[role]) != 0 {
		q.signal(role)
	}
	return count
}

func (q *raftPeerQueue) startPrimarySend() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.primarySince = time.Now()
	if len(q.ready[raftShard]) != 0 {
		q.signalStandby()
	}
}

func (q *raftPeerQueue) complete(lane peerDispatchLane, batch []delivery) {
	role := lane.role()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	if lane == peerShardLane {
		q.primarySince = time.Time{}
	}
	for start := 0; start < len(batch); {
		groupID := batch[start].group
		end, bytes := start+1, batch[start].size
		for end < len(batch) && batch[end].group == groupID {
			bytes += batch[end].size
			end++
		}
		group := q.groups[groupID]
		group.sending = false
		group.bytes -= bytes
		group.items -= end - start
		q.bytes[role] -= bytes
		q.items[role] -= end - start
		if len(group.pending) == 0 {
			delete(q.groups, groupID)
		} else {
			q.ready[role] = append(q.ready[role], group)
		}
		start = end
	}
	if len(q.ready[role]) != 0 {
		q.signal(role)
	}
}

func (q *raftPeerQueue) signal(role raftGroupRole) {
	select {
	case q.notify[role] <- struct{}{}:
	default:
	}
	if role == raftShard && !q.primarySince.IsZero() {
		q.signalStandby()
	}
}

func (q *raftPeerQueue) signalStandby() {
	select {
	case q.standbyWake <- struct{}{}:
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
	q.primarySince = time.Time{}
}
