package node

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const maxOnePhaseBatch = 64

// onePhaseBatcher coalesces concurrent 1PC Apply requests on a Data Shard Leader
// into bounded turns (B = 1..64), allocates one contiguous timestamp range per turn
// from the Catalog Leader, and enqueues the commands into the Shard's Raft log in
// exact timestamp order without stalling the next TSO turn on Raft replication.
type onePhaseBatcher struct {
	node    *Node
	replica *raftReplica
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	mu             sync.Mutex
	closed         bool
	turnBusy       bool
	lastAssignedTs uint64
	queue          []*onePhaseWaiter
}

type onePhaseWaiter struct {
	ctx       context.Context
	req       *cluster.ApplyRequest
	mu        sync.Mutex
	abandoned bool
	completed bool
	future    *consensus.OrderedFuture
	err       error
	done      chan struct{}
}

func (w *onePhaseWaiter) complete(future *consensus.OrderedFuture, err error) {
	w.mu.Lock()
	if w.completed {
		w.mu.Unlock()
		if future != nil {
			future.Release()
		}
		return
	}
	w.completed = true
	if w.abandoned {
		w.mu.Unlock()
		if future != nil {
			future.Release()
		}
		close(w.done)
		return
	}
	w.future = future
	w.err = err
	w.mu.Unlock()
	close(w.done)
}

func (w *onePhaseWaiter) abandon() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.completed {
		return false
	}
	w.abandoned = true
	return true
}

func (w *onePhaseWaiter) isAbandoned() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.abandoned
}

func (b *onePhaseBatcher) init(n *Node, r *raftReplica) {
	b.node = n
	b.replica = r
	b.ctx, b.cancel = context.WithCancel(n.ctx)
}

func (b *onePhaseBatcher) stop() {
	if b.cancel == nil {
		return
	}
	b.cancel()
	b.mu.Lock()
	b.closed = true
	queued := b.queue
	b.queue = nil
	b.mu.Unlock()
	closedErr := proposalError(consensus.ErrClosed)
	for _, w := range queued {
		w.complete(nil, closedErr)
	}
	b.wg.Wait()
}

func (b *onePhaseBatcher) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

func (b *onePhaseBatcher) submit(ctx context.Context, req *cluster.ApplyRequest) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, proposalError(err)
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, proposalError(consensus.ErrClosed)
	}
	if !b.turnBusy && len(b.queue) == 0 {
		b.turnBusy = true
		lastAssigned := b.lastAssignedTs
		b.wg.Add(1)
		b.mu.Unlock()

		future, assignedTs, err := b.proposeSingleTurn(ctx, req, lastAssigned)
		b.advanceTurn(assignedTs)
		if err != nil {
			return nil, err
		}
		res, err := future.Wait()
		if err != nil {
			if errors.Is(err, consensus.ErrNotLeader) {
				return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, b.replica)
			}
			return nil, proposalError(err)
		}
		return res, nil
	}

	w := &onePhaseWaiter{
		ctx:  ctx,
		req:  req,
		done: make(chan struct{}),
	}
	b.queue = append(b.queue, w)
	b.mu.Unlock()

	select {
	case <-w.done:
	case <-ctx.Done():
		if w.abandon() {
			return nil, proposalError(ctx.Err())
		}
		if w.future != nil {
			w.future.Release()
		}
		return nil, proposalError(ctx.Err())
	}
	if w.err != nil {
		return nil, w.err
	}
	res, err := w.future.Wait()
	if err != nil {
		if errors.Is(err, consensus.ErrNotLeader) {
			return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, b.replica)
		}
		return nil, proposalError(err)
	}
	return res, nil
}

func (b *onePhaseBatcher) advanceTurn(assignedHigh uint64) {
	b.mu.Lock()
	if assignedHigh > b.lastAssignedTs {
		b.lastAssignedTs = assignedHigh
	}
	nextBatch := b.popNextBatchLocked()
	if len(nextBatch) == 0 {
		b.turnBusy = false
		b.mu.Unlock()
		b.wg.Done()
		return
	}
	lastAssigned := b.lastAssignedTs
	b.mu.Unlock()
	// Hand off b.wg's active turn token directly to the queued turn runner.
	go b.runQueuedTurns(nextBatch, lastAssigned)
}

func (b *onePhaseBatcher) popNextBatchLocked() []*onePhaseWaiter {
	if b.closed || len(b.queue) == 0 {
		return nil
	}
	var batch []*onePhaseWaiter
	i := 0
	for i < len(b.queue) && len(batch) < maxOnePhaseBatch {
		w := b.queue[i]
		b.queue[i] = nil
		i++
		if err := w.ctx.Err(); err != nil {
			w.complete(nil, proposalError(err))
			continue
		}
		if w.isAbandoned() {
			continue
		}
		batch = append(batch, w)
	}
	if i == len(b.queue) {
		b.queue = b.queue[:0]
	} else {
		b.queue = slices.Delete(b.queue, 0, i)
	}
	return batch
}

func (b *onePhaseBatcher) proposeSingleTurn(ctx context.Context, req *cluster.ApplyRequest, lastAssigned uint64) (*consensus.OrderedFuture, uint64, error) {
	if !b.replica.raft.IsLeader() {
		return nil, 0, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, b.replica)
	}
	turnCtx, cancel := context.WithCancel(ctx)
	stopBase := context.AfterFunc(b.ctx, cancel)
	defer func() {
		stopBase()
		cancel()
	}()

	minAfter := max(b.replica.shardState.FenceFloor(), req.GetMinAfterTs(), lastAssigned)
	first, err := b.node.allocateRange(turnCtx, 1, minAfter)
	if err != nil {
		if ctx.Err() == nil && b.isClosed() {
			return nil, 0, proposalError(consensus.ErrClosed)
		}
		return nil, 0, err
	}
	cmd, err := mvcc.ApplyCommand(req, first)
	if err != nil {
		return nil, 0, stateError(err, b.replica)
	}
	futures, err := b.replica.raft.EnqueueOrderedProposals(turnCtx, []consensus.OrderedCommand{{Context: ctx, Value: cmd}})
	if err != nil {
		if ctx.Err() == nil && b.isClosed() {
			return nil, 0, proposalError(consensus.ErrClosed)
		}
		if errors.Is(err, consensus.ErrNotLeader) {
			return nil, 0, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, b.replica)
		}
		return nil, 0, proposalError(err)
	}
	return futures[0], first, nil
}

func (b *onePhaseBatcher) runQueuedTurns(batch []*onePhaseWaiter, lastAssigned uint64) {
	defer b.wg.Done()
	for {
		assignedHigh := b.proposeBatchTurn(batch, lastAssigned)
		b.mu.Lock()
		if assignedHigh > b.lastAssignedTs {
			b.lastAssignedTs = assignedHigh
		}
		nextBatch := b.popNextBatchLocked()
		if len(nextBatch) == 0 {
			b.turnBusy = false
			b.mu.Unlock()
			return
		}
		lastAssigned = b.lastAssignedTs
		batch = nextBatch
		b.mu.Unlock()
	}
}

func (b *onePhaseBatcher) proposeBatchTurn(batch []*onePhaseWaiter, lastAssigned uint64) uint64 {
	if !b.replica.raft.IsLeader() {
		err := routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, b.replica)
		for _, w := range batch {
			w.complete(nil, err)
		}
		return 0
	}
	minAfter := max(b.replica.shardState.FenceFloor(), lastAssigned)
	for _, w := range batch {
		minAfter = max(minAfter, w.req.GetMinAfterTs())
	}

	turnCtx, cancel := b.turnContext(batch)
	defer cancel()

	first, err := b.node.allocateRange(turnCtx, uint32(len(batch)), minAfter)
	if err != nil {
		b.failBatch(batch, err)
		return 0
	}

	cmds := make([]consensus.OrderedCommand, len(batch))
	for i, w := range batch {
		cmd, err := mvcc.ApplyCommand(w.req, first+uint64(i))
		if err != nil {
			mapped := stateError(err, b.replica)
			for _, item := range batch {
				item.complete(nil, mapped)
			}
			return 0
		}
		cmds[i] = consensus.OrderedCommand{Context: w.ctx, Value: cmd}
	}

	futures, err := b.replica.raft.EnqueueOrderedProposals(turnCtx, cmds)
	if err != nil {
		if errors.Is(err, consensus.ErrNotLeader) {
			notLeader := routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, b.replica)
			for _, w := range batch {
				w.complete(nil, notLeader)
			}
			return 0
		}
		b.failBatch(batch, proposalError(err))
		return 0
	}

	for i, w := range batch {
		w.complete(futures[i], nil)
	}
	return first + uint64(len(batch)) - 1
}

func (b *onePhaseBatcher) failBatch(batch []*onePhaseWaiter, fallback error) {
	closed := b.isClosed()
	for _, w := range batch {
		switch {
		case w.ctx.Err() != nil:
			w.complete(nil, proposalError(w.ctx.Err()))
		case closed:
			w.complete(nil, proposalError(consensus.ErrClosed))
		default:
			w.complete(nil, fallback)
		}
	}
}

func (b *onePhaseBatcher) turnContext(batch []*onePhaseWaiter) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(b.ctx)
	if len(batch) == 1 {
		stop := context.AfterFunc(batch[0].ctx, cancel)
		return ctx, func() {
			stop()
			cancel()
		}
	}
	var remaining atomic.Int32
	remaining.Store(int32(len(batch)))
	stops := make([]func() bool, len(batch))
	for i, w := range batch {
		stops[i] = context.AfterFunc(w.ctx, func() {
			if remaining.Add(-1) == 0 {
				cancel()
			}
		})
	}
	return ctx, func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
}
