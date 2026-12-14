package node

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/consensus"
)

const (
	timestampRefillBudget = 2 * time.Second
	timestampQuorumBudget = 2 * time.Second
)

type timestampWindow struct {
	clock    boundedTime
	turns    timestampTurns
	qmu      sync.Mutex
	quorumWG sync.WaitGroup
	qActive  *timestampQuorumFlight
	qNext    *timestampQuorumFlight

	mu          sync.Mutex
	refills     sync.WaitGroup
	stopping    bool
	term        uint64
	termFloor   uint64
	issued      uint64
	phaseCut    uint64
	backupFloor uint64
	next        uint64
	upper       uint64
	queuedNext  uint64
	queuedUpper uint64
	nearLimit   bool
	inflight    *timestampRefill
}

type timestampQuorumFlight struct {
	done chan struct{}
	term uint64
	err  error
}

type timestampRefill struct {
	done chan struct{}
	err  error
}

func (w *timestampWindow) stop() {
	w.turns.stop()
	w.qmu.Lock()
	w.qNext = nil
	w.qmu.Unlock()

	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()

	w.quorumWG.Wait()
	w.refills.Wait()
}

func (n *Node) confirmCatalogLeaderTerm(ctx context.Context, current *raftReplica, count uint64) (uint64, error) {
	w := &n.timestamps
	began := n.timestampTrialStart()

	w.qmu.Lock()
	if w.qActive == nil {
		flight := &timestampQuorumFlight{done: make(chan struct{})}
		w.qActive = flight
		w.qmu.Unlock()

		term, err := n.executeQuorumFlight(ctx, current, flight)
		n.traceTimestamp("quorum_leader_term", began, count, term, 0, 0, err)
		if err != nil {
			return 0, proposalError(err)
		}
		return term, nil
	}
	if w.qNext == nil {
		w.qNext = &timestampQuorumFlight{done: make(chan struct{})}
	}
	wait := w.qNext
	w.qmu.Unlock()

	select {
	case <-wait.done:
		n.traceTimestamp("quorum_leader_term", began, count, wait.term, 0, 0, wait.err)
		if wait.err != nil {
			return 0, proposalError(wait.err)
		}
		return wait.term, nil
	case <-ctx.Done():
		err := ctx.Err()
		n.traceTimestamp("quorum_leader_term", began, count, 0, 0, 0, err)
		return 0, proposalError(err)
	case <-n.ctx.Done():
		n.traceTimestamp("quorum_leader_term", began, count, 0, 0, 0, consensus.ErrClosed)
		return 0, proposalError(consensus.ErrClosed)
	}
}

func (n *Node) executeQuorumFlight(callerCtx context.Context, current *raftReplica, flight *timestampQuorumFlight) (uint64, error) {
	w := &n.timestamps
	flightCtx, cancel := context.WithTimeout(context.WithoutCancel(callerCtx), timestampQuorumBudget)
	stop := context.AfterFunc(n.ctx, cancel)
	term, err := current.raft.QuorumLeaderTerm(flightCtx)
	stop()
	cancel()

	w.qmu.Lock()
	flight.term, flight.err = term, err
	close(flight.done)
	next := w.qNext
	w.qNext = nil
	w.qActive = next
	if next != nil {
		w.quorumWG.Go(func() {
			n.drainQuorumFlights(current, next)
		})
	}
	w.qmu.Unlock()

	if callerErr := callerCtx.Err(); callerErr != nil && err != nil {
		return 0, callerErr
	}
	return term, err
}

func (n *Node) drainQuorumFlights(current *raftReplica, flight *timestampQuorumFlight) {
	w := &n.timestamps
	for flight != nil {
		flightCtx, cancel := context.WithTimeout(n.ctx, timestampQuorumBudget)
		term, err := current.raft.QuorumLeaderTerm(flightCtx)
		cancel()

		w.qmu.Lock()
		flight.term, flight.err = term, err
		close(flight.done)
		flight = w.qNext
		w.qNext = nil
		w.qActive = flight
		w.qmu.Unlock()
	}
}

func (n *Node) allocateTimestamps(ctx context.Context, count, minAfter uint64) (uint64, error) {
	if count == 0 {
		count = 1
	}
	if count > catalog.MaxTimestampWindow {
		return 0, rpcError(connect.CodeInvalidArgument, "timestamp allocation count exceeds maximum window")
	}
	if minAfter > math.MaxUint64-1-count {
		return 0, connect.NewError(connect.CodeResourceExhausted, catalog.ErrExhausted)
	}
	current := n.localReplica(catalogGroupID)
	if current == nil {
		return 0, rpcError(connect.CodeUnavailable, "this Store is not a catalog voter")
	}
	if n.isShuttingDown() {
		return 0, proposalError(consensus.ErrNotLeader)
	}
	if n.cfg.ClockUncertaintyMicros != 0 {
		return n.catalogTimeRange(ctx, current, count, minAfter)
	}
	size := min(n.cfg.CatalogTimestampWindow, catalog.MaxTimestampWindow)
	if size <= 1 {
		return n.proposeTimestamp(ctx, current, 0, count, minAfter)
	}
	term, err := n.confirmCatalogLeaderTerm(ctx, current, count)
	if err != nil {
		return 0, err
	}
	return n.takeTimestamps(ctx, current, term, count, minAfter, uint64(size))
}

func (n *Node) takeTimestamps(ctx context.Context, current *raftReplica, term, count, minAfter, size uint64) (uint64, error) {
	w := &n.timestamps
	began := n.timestampTrialStart()
	waited := false
	lowWater := max(uint64(1), size/4)
	for {
		w.mu.Lock()
		if err := ctx.Err(); err != nil {
			w.mu.Unlock()
			return 0, proposalError(err)
		}
		if n.ctx.Err() != nil {
			w.mu.Unlock()
			return 0, proposalError(consensus.ErrClosed)
		}
		if w.stopping || w.term > term {
			w.mu.Unlock()
			return 0, proposalError(consensus.ErrNotLeader)
		}
		if w.term < term {
			w.term = term
			w.termFloor = n.catalog.TimestampHighWater()
			w.next, w.upper = 1, 0
			w.queuedNext, w.queuedUpper = 1, 0
			w.nearLimit = false
			w.inflight = nil
		}
		// Never allocate at or below a committed retirement cut, backup cut, or caller floor.
		floor := max(n.catalog.PhaseFloor().Through, w.phaseCut, w.backupFloor, minAfter)
		w.advancePastLocked(floor)
		if w.remaining() < count && w.queuedRemaining() > 0 {
			w.promoteQueuedLocked()
			w.advancePastLocked(floor)
		}
		remaining := w.remaining()
		if remaining >= count {
			first := w.next
			w.next += count
			w.issued = max(w.issued, first+count-1)
			if w.remaining() == 0 {
				w.promoteQueuedLocked()
			}
			if w.totalRemaining() <= lowWater && w.inflight == nil && !w.nearLimit && !w.stopping {
				w.startRefillLocked(n, current, term, size, 0, false)
			}
			w.mu.Unlock()
			operation := "window_hit"
			if waited {
				operation = "window_after_refill"
			}
			n.traceTimestamp(operation, began, count, term, first, first+count-1, nil)
			return first, nil
		}
		refill := w.inflight
		if refill == nil {
			bridge := w.nearLimit && remaining == 1 && minAfter == 0 && w.upper < math.MaxUint64-1
			if w.nearLimit && !bridge {
				w.mu.Unlock()
				return n.proposeTimestamp(ctx, current, term, count, minAfter)
			}
			refill = w.startRefillLocked(n, current, term, max(size, count), floor, bridge)
		}
		w.mu.Unlock()
		waited = true
		select {
		case <-refill.done:
			if refill.err != nil {
				return 0, refill.err
			}
		case <-ctx.Done():
			return 0, proposalError(ctx.Err())
		case <-n.ctx.Done():
			return 0, proposalError(consensus.ErrClosed)
		}
	}
}

func (w *timestampWindow) startRefillLocked(n *Node, current *raftReplica, term, size, minAfter uint64, bridge bool) *timestampRefill {
	refill := &timestampRefill{done: make(chan struct{})}
	w.inflight = refill
	refillCtx, cancel := context.WithTimeout(n.ctx, timestampRefillBudget)
	w.refills.Go(func() {
		defer cancel()
		n.refillTimestamps(refillCtx, current, term, size, minAfter, bridge, refill)
	})
	return refill
}

func (w *timestampWindow) remaining() uint64 {
	if w.upper < w.next {
		return 0
	}
	return w.upper - w.next + 1
}

func (w *timestampWindow) queuedRemaining() uint64 {
	if w.queuedUpper < w.queuedNext {
		return 0
	}
	return w.queuedUpper - w.queuedNext + 1
}

func (w *timestampWindow) totalRemaining() uint64 {
	return w.remaining() + w.queuedRemaining()
}

func (w *timestampWindow) promoteQueuedLocked() {
	if w.queuedRemaining() == 0 {
		w.next, w.upper = 1, 0
		w.queuedNext, w.queuedUpper = 1, 0
		return
	}
	w.next, w.upper = w.queuedNext, w.queuedUpper
	w.queuedNext, w.queuedUpper = 1, 0
}

func (w *timestampWindow) advancePastLocked(floor uint64) {
	if floor == 0 {
		return
	}
	if w.remaining() > 0 && w.next <= floor {
		if floor >= w.upper {
			w.promoteQueuedLocked()
		} else {
			w.next = floor + 1
		}
	}
	if w.remaining() > 0 && w.next <= floor {
		if floor >= w.upper {
			w.next, w.upper = 1, 0
		} else {
			w.next = floor + 1
		}
	}
	if w.queuedRemaining() > 0 && w.queuedNext <= floor {
		if floor >= w.queuedUpper {
			w.queuedNext, w.queuedUpper = 1, 0
		} else {
			w.queuedNext = floor + 1
		}
	}
}

func (w *timestampWindow) installReservationLocked(first, upper uint64) {
	switch {
	case w.remaining() == 0:
		w.next, w.upper = first, upper
	case w.upper+1 == first:
		w.upper = upper
		if w.queuedRemaining() > 0 && w.upper+1 == w.queuedNext {
			w.upper = w.queuedUpper
			w.queuedNext, w.queuedUpper = 1, 0
		}
	case w.queuedRemaining() == 0:
		w.queuedNext, w.queuedUpper = first, upper
	case w.queuedUpper+1 == first:
		w.queuedUpper = upper
	default:
		w.queuedNext, w.queuedUpper = first, upper
	}
}

func (n *Node) refillTimestamps(ctx context.Context, current *raftReplica, term, size, minAfter uint64, bridge bool, refill *timestampRefill) {
	var first, upper uint64
	var err error
	if bridge {
		first, err = n.proposeTimestamp(ctx, current, term, 1, 0)
		upper = first
	} else {
		began := n.timestampTrialStart()
		var result []byte
		result, err = current.raft.ProposeIfTerm(ctx, term, catalog.TimestampReservationFloorCommand(size, minAfter))
		if err != nil {
			err = proposalError(err)
		} else {
			first, upper, err = catalog.TimestampReservationAfter(result, size, minAfter)
		}
		n.traceTimestamp("reserve_timestamps", began, size, term, first, upper, err)
	}

	w := &n.timestamps
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inflight != refill || w.stopping {
		refill.err = proposalError(consensus.ErrNotLeader)
	} else {
		w.inflight = nil
		switch {
		case !bridge && errors.Is(err, catalog.ErrExhausted):
			w.nearLimit = true
		case err != nil:
			refill.err = err
		default:
			w.installReservationLocked(first, upper)
		}
	}
	close(refill.done)
}

func (n *Node) proposeTimestamp(ctx context.Context, current *raftReplica, term, count, minAfter uint64) (first uint64, err error) {
	began := n.timestampTrialStart()
	if !began.IsZero() {
		defer func() {
			var upper uint64
			if err == nil {
				upper = first + count - 1
			}
			n.traceTimestamp("direct_timestamp", began, count, term, first, upper, err)
		}()
	}
	var payload []byte
	scalar := count == 1 && minAfter == 0
	if scalar {
		payload = []byte{catalog.AllocateCommand}
	} else {
		payload = catalog.TimestampReservationFloorCommand(count, minAfter)
	}
	var result []byte
	if term == 0 {
		result, err = current.raft.Propose(ctx, payload)
	} else {
		result, err = current.raft.ProposeIfTerm(ctx, term, payload)
	}
	if err != nil {
		return 0, proposalError(err)
	}
	if scalar {
		first, err = catalog.Timestamp(result)
	} else {
		first, _, err = catalog.TimestampReservationAfter(result, count, minAfter)
	}
	if err != nil {
		return 0, connect.NewError(connect.CodeResourceExhausted, err)
	}
	n.timestamps.mu.Lock()
	n.timestamps.issued = max(n.timestamps.issued, first+count-1)
	n.timestamps.mu.Unlock()
	return first, nil
}

func (w *timestampWindow) fencePhaseCut(term, highWater uint64) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	cut := highWater
	if w.term == term {
		issued := max(w.termFloor, w.issued)
		if w.remaining() > 0 && w.next-1 > issued {
			issued = w.next - 1
		}
		cut = min(highWater, issued)
	}
	w.phaseCut = max(w.phaseCut, cut)
	w.advancePastLocked(w.phaseCut)
	return cut
}

func (w *timestampWindow) drainForBackup(term uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.term == term {
		w.next, w.upper = 1, 0
		w.queuedNext, w.queuedUpper = 1, 0
	}
}

func (w *timestampWindow) advancePastBackup(backupTs uint64) {
	if backupTs == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.backupFloor = max(w.backupFloor, backupTs)
	w.advancePastLocked(w.backupFloor)
}
