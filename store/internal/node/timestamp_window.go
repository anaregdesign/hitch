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

const timestampRefillBudget = 2 * time.Second

type timestampWindow struct {
	mu        sync.Mutex
	refills   sync.WaitGroup
	stopping  bool
	term      uint64
	next      uint64
	upper     uint64
	nearLimit bool
	inflight  *timestampRefill
}

type timestampRefill struct {
	done chan struct{}
	err  error
}

func (w *timestampWindow) stop() {
	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()
	w.refills.Wait()
}

func (n *Node) allocateTimestamps(ctx context.Context, count uint64) (uint64, error) {
	current := n.localReplica(catalogGroupID)
	if current == nil {
		return 0, rpcError(connect.CodeUnavailable, "this Store is not a catalog voter")
	}
	size := min(n.cfg.CatalogTimestampWindow, catalog.MaxTimestampWindow)
	if size <= 1 {
		return n.proposeTimestamp(ctx, current, 0, count)
	}
	began := n.timestampTrialStart()
	term, err := current.raft.QuorumLeaderTerm(ctx)
	n.traceTimestamp("quorum_leader_term", began, count, term, 0, 0, err)
	if err != nil {
		return 0, proposalError(err)
	}
	return n.takeTimestamps(ctx, current, term, count, uint64(size))
}

func (n *Node) takeTimestamps(ctx context.Context, current *raftReplica, term, count, size uint64) (uint64, error) {
	w := &n.timestamps
	began := n.timestampTrialStart()
	waited := false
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
			w.term, w.next, w.upper, w.nearLimit, w.inflight = term, 1, 0, false, nil
		}
		// A committed retirement cut includes unspent reservations. Requests
		// after that cut must never reuse those values.
		if through := n.catalog.PhaseFloor().Through; w.upper >= w.next && w.next <= through {
			w.next = min(w.upper, through) + 1
		}
		remaining := w.remaining()
		if remaining >= count {
			first := w.next
			w.next += count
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
			// At the tail, keep a lone reserved value available to a
			// scalar even if a pair cannot fit. When one more is available,
			// acquire that exact adjacent value with the legacy scalar command.
			bridge := w.nearLimit && remaining == 1 && w.upper < math.MaxUint64-1
			if w.nearLimit && !bridge {
				w.mu.Unlock()
				return n.proposeTimestamp(ctx, current, term, count)
			}
			refill = &timestampRefill{done: make(chan struct{})}
			w.inflight = refill
			refillCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timestampRefillBudget)
			stop := context.AfterFunc(n.ctx, cancel)
			w.refills.Go(func() {
				defer cancel()
				defer stop()
				n.refillTimestamps(refillCtx, current, term, size, bridge, refill)
			})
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

func (w *timestampWindow) remaining() uint64 {
	if w.upper < w.next {
		return 0
	}
	return w.upper - w.next + 1
}

func (n *Node) refillTimestamps(ctx context.Context, current *raftReplica, term, size uint64, bridge bool, refill *timestampRefill) {
	var first, upper uint64
	var err error
	if bridge {
		first, err = n.proposeTimestamp(ctx, current, term, 1)
		upper = first
	} else {
		began := n.timestampTrialStart()
		var result []byte
		result, err = current.raft.ProposeIfTerm(ctx, term, catalog.TimestampReservationCommand(size))
		if err != nil {
			err = proposalError(err)
		} else {
			first, upper, err = catalog.TimestampReservation(result, size)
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
			if w.remaining() == 0 || w.upper+1 != first {
				w.next = first
			}
			w.upper = upper
		}
	}
	close(refill.done)
}

func (n *Node) proposeTimestamp(ctx context.Context, current *raftReplica, term, count uint64) (first uint64, err error) {
	began := n.timestampTrialStart()
	command := catalog.AllocateCommand
	if count == 2 {
		command = catalog.AllocateOnePhaseCommand
	}
	if !began.IsZero() {
		defer func() {
			var upper uint64
			if err == nil {
				upper = first + count - 1
			}
			n.traceTimestamp("legacy_timestamp", began, count, term, first, upper, err)
		}()
	}
	var result []byte
	if term == 0 {
		result, err = current.raft.Propose(ctx, []byte{command})
	} else {
		result, err = current.raft.ProposeIfTerm(ctx, term, []byte{command})
	}
	if err != nil {
		return 0, proposalError(err)
	}
	if count == 2 {
		first, _, err = catalog.OnePhaseTimestamps(result)
	} else {
		first, err = catalog.Timestamp(result)
	}
	if err != nil {
		return 0, connect.NewError(connect.CodeResourceExhausted, err)
	}
	return first, nil
}
