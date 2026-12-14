package node

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/anaregdesign/hitch/store/internal/consensus"
)

const (
	maxTimestampTurns = 64
	turnCollectLimit  = 100 * time.Microsecond
)

// Each shard has only one allocating turn at a time. Share a single
// Catalog request across already-admitted turns from different local
// leaders. Never cache any part of the allocation for a future turn.
type timestampTurns struct {
	mu      sync.Mutex
	workers sync.WaitGroup
	stopped bool
	active  int
	pending *timestampGroup
}

type timestampTurn struct {
	ctx   context.Context
	count uint32
	floor uint64
	first uint64
}

type timestampGroup struct {
	sealed chan struct{}
	done   chan struct{}
	turns  []*timestampTurn
	err    error
}

type rangeAllocator func(context.Context, uint32, uint64) (uint64, error)

func (n *Node) allocateOnePhaseRange(ctx context.Context, count uint32, floor uint64) (uint64, error) {
	if n.cfg.ClockUncertaintyMicros != 0 {
		return n.localTimeRange(ctx, count, floor)
	}
	return n.timestamps.turns.allocate(n.ctx, ctx, count, floor, n.allocateRange)
}

func (b *timestampTurns) stop() {
	b.mu.Lock()
	b.stopped = true
	b.sealLocked()
	b.mu.Unlock()
	b.workers.Wait()
}

func (b *timestampTurns) sealLocked() {
	if g := b.pending; g != nil {
		b.pending = nil
		b.active++
		close(g.sealed)
	}
}

func (b *timestampTurns) finish() {
	b.mu.Lock()
	b.active--
	b.sealLocked()
	b.mu.Unlock()
	b.workers.Done()
}

func (b *timestampTurns) allocate(base, ctx context.Context, count uint32, floor uint64, reserve rangeAllocator) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, proposalError(err)
	}
	b.mu.Lock()
	if b.stopped || base.Err() != nil {
		b.mu.Unlock()
		return 0, proposalError(consensus.ErrClosed)
	}
	// Keep the first two allocations independent and immediate. An
	// exceptional request near timestamp exhaustion must not make an
	// unrelated turn impossible to satisfy.
	if b.active < 2 || count == 0 || count > maxOnePhaseBatch || floor > math.MaxUint64-1-maxTimestampTurns*maxOnePhaseBatch {
		b.active++
		b.workers.Add(1)
		b.mu.Unlock()
		defer b.finish()
		return reserve(ctx, count, floor)
	}
	t := &timestampTurn{ctx: ctx, count: count, floor: floor}
	g := b.pending
	if g == nil {
		g = &timestampGroup{sealed: make(chan struct{}), done: make(chan struct{})}
		b.pending = g
		b.workers.Add(1)
		go b.collect(base, g, reserve)
	}
	g.turns = append(g.turns, t)
	if len(g.turns) == maxTimestampTurns {
		b.sealLocked()
	}
	b.mu.Unlock()
	select {
	case <-ctx.Done():
		return 0, proposalError(ctx.Err())
	case <-base.Done():
		return 0, proposalError(consensus.ErrClosed)
	case <-g.done:
		if err := ctx.Err(); err != nil {
			return 0, proposalError(err)
		}
		return t.first, g.err
	}
}

func (b *timestampTurns) collect(base context.Context, g *timestampGroup, reserve rangeAllocator) {
	defer b.finish()
	defer close(g.done)
	timer := time.NewTimer(turnCollectLimit)
	defer timer.Stop()
	select {
	case <-g.sealed:
	case <-timer.C:
	case <-base.Done():
	}
	b.mu.Lock()
	if b.pending == g {
		b.sealLocked()
	}
	stopped := b.stopped
	b.mu.Unlock()
	if stopped || base.Err() != nil {
		g.err = proposalError(consensus.ErrClosed)
		return
	}
	var total uint32
	var floor uint64
	live := g.turns[:0]
	for _, t := range g.turns {
		if t.ctx.Err() == nil {
			live = append(live, t)
			total += t.count
			floor = max(floor, t.floor)
		}
	}
	if total == 0 {
		return
	}
	// One member's deadline must not cancel other shards' allocations.
	// A cancellation after sealing burns its slot, never shifts a later
	// member into its place or leaves a grant for future use.
	ctx, cancel := context.WithTimeout(base, timestampQuorumBudget)
	defer cancel()
	first, err := reserve(ctx, total, floor)
	if err != nil {
		g.err = err
		return
	}
	if first <= floor || first > math.MaxUint64-uint64(total) {
		g.err = errors.New("invalid combined Catalog timestamp allocation")
		return
	}
	for _, t := range live {
		t.first = first
		first += uint64(t.count)
	}
}
