package node

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const (
	defaultPrewriteIntentWaitBudget = 25 * time.Millisecond
	prewriteIntentWaitSlice         = 10 * time.Millisecond
	prewriteInlineResolveTimeout    = 250 * time.Millisecond
	maxPrewriteLatchWaitersPerKey   = 8
)

var errPrewriteLatchFull = errors.New("prewrite key latch waiter limit reached")

type keyLatchTable struct {
	mu      sync.Mutex
	held    map[string]chan struct{}
	waiters map[string]int
}

func prewriteLatchKeys(req *cluster.PrewriteRequest) []string {
	set := req.GetWriteSet()
	keyspace := req.GetTransaction().GetKeyspace()
	keys := make([]string, 0, len(set.GetChecks())+len(set.GetMutations()))
	for _, check := range set.GetChecks() {
		if k := check.GetCheck().GetKey(); len(k) != 0 {
			keys = append(keys, string(mvcc.PhysicalPosition(keyspace, k)))
		}
	}
	for _, mutation := range set.GetMutations() {
		if k := mutation.GetKey(); len(k) != 0 {
			keys = append(keys, string(mvcc.PhysicalPosition(keyspace, k)))
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// acquire reserves sorted, distinct keys in order. A free set takes one pass
// under the mutex. On first contention drop the provisional prefix before
// probing for a durable conflict, then use the usual bounded ordered wait.
func (t *keyLatchTable) acquire(ctx context.Context, sortedKeys []string, beforeWait func() error) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.mu.Lock()
	if t.held == nil {
		t.held = make(map[string]chan struct{}, len(sortedKeys))
	}
	for i := 0; i < len(sortedKeys); {
		key := sortedKeys[i]
		if _, busy := t.held[key]; !busy {
			t.held[key] = nil // Allocate a wake channel only if another request waits.
			i++
			continue
		}
		if beforeWait != nil {
			t.releaseLocked(sortedKeys[:i])
			t.mu.Unlock()
			if err := beforeWait(); err != nil {
				return nil, err
			}
			beforeWait = nil
			i = 0
			t.mu.Lock()
			continue
		}
		if err := t.waitLocked(ctx, key); err != nil {
			t.releaseLocked(sortedKeys[:i])
			t.mu.Unlock()
			return nil, err
		}
	}
	t.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			t.releaseLocked(sortedKeys)
			t.mu.Unlock()
		})
	}, nil
}

// waitLocked drops the mutex while sleeping and returns with it held.
func (t *keyLatchTable) waitLocked(ctx context.Context, key string) error {
	if t.waiters[key] >= maxPrewriteLatchWaitersPerKey {
		return errPrewriteLatchFull
	}
	if t.waiters == nil {
		t.waiters = make(map[string]int)
	}
	ch := t.held[key]
	if ch == nil {
		ch = make(chan struct{})
		t.held[key] = ch
	}
	t.waiters[key]++
	t.mu.Unlock()
	select {
	case <-ch:
	case <-ctx.Done():
	}
	t.mu.Lock()
	t.waiters[key]--
	if t.waiters[key] == 0 {
		delete(t.waiters, key)
	}
	return ctx.Err()
}

func (t *keyLatchTable) releaseLocked(keys []string) {
	for _, key := range keys {
		if ch := t.held[key]; ch != nil {
			close(ch)
		}
		delete(t.held, key)
	}
}

type prewriteState interface {
	SubscribeStateChange() <-chan struct{}
	CheckPrewriteLocal(context.Context, *cluster.PrewriteRequest) (mvcc.PrewritePrecheck, error)
}

type latchedPrewrite struct {
	release  func()
	changed  <-chan struct{}
	blocking []mvcc.BlockingIntentGroup
}

// checkPrewrite retains the latches only when the caller can propose. Ordered
// application still validates the request and determines the result.
func (t *keyLatchTable) checkPrewrite(ctx context.Context, keys []string, state prewriteState, req *cluster.PrewriteRequest) (latchedPrewrite, error) {
	release, err := t.acquire(ctx, keys, func() error {
		if _, err := state.CheckPrewriteLocal(ctx, req); errors.Is(err, mvcc.ErrTxnConflict) {
			return mvcc.ErrTxnConflict
		}
		return ctx.Err()
	})
	if err != nil {
		return latchedPrewrite{}, err
	}
	changed := state.SubscribeStateChange()
	check, err := state.CheckPrewriteLocal(ctx, req)
	if err != nil || len(check.Blocking) != 0 {
		release()
		return latchedPrewrite{changed: changed, blocking: check.Blocking}, err
	}
	return latchedPrewrite{release: release}, nil
}

func (n *Node) executeLatchedPrewrite(
	ctx context.Context,
	current *raftReplica,
	req *cluster.PrewriteRequest,
	command []byte,
) (*cluster.PrewriteResponse, error) {
	latchKeys := prewriteLatchKeys(req)
	var waitDeadline time.Time
	for {
		check, err := current.prewriteLatches.checkPrewrite(ctx, latchKeys, current.shardState, req)
		if err != nil {
			if errors.Is(err, mvcc.ErrTxnConflict) {
				if rErr := n.validateExactReadReplica(current, req.Target); rErr != nil {
					return nil, rErr
				}
				return nil, stateError(mvcc.ErrTxnConflict, current)
			}
			return nil, stateError(err, current)
		}
		if len(check.blocking) == 0 {
			result, propErr := current.raft.Propose(ctx, command)
			check.release()
			if propErr != nil {
				return nil, proposalError(propErr)
			}
			resp, decErr := mvcc.DecodePrewrite(result)
			if decErr != nil {
				return nil, stateError(decErr, current)
			}
			return resp, nil
		}
		if err := n.validateCurrentReadReplica(current, req.Target); err != nil {
			return nil, err
		}
		if (n.cfg.ResolveTerminalIntentsOnRead || n.cfg.BatchTerminalResolution) &&
			n.tryResolvePrewriteBlockingSecondaries(ctx, current, req.Target, check.blocking) {
			continue
		}

		if waitDeadline.IsZero() {
			budget := n.prewriteIntentWaitOverride
			if budget <= 0 {
				budget = defaultPrewriteIntentWaitBudget
			}
			waitDeadline = time.Now().Add(budget)
		}
		remaining := time.Until(waitDeadline)
		if remaining <= 0 {
			if _, qErr := current.raft.QuorumLeaderTerm(ctx); qErr != nil {
				return nil, proposalError(qErr)
			}
			if rErr := n.validateExactReadReplica(current, req.Target); rErr != nil {
				return nil, rErr
			}
			finalCheck, fErr := current.shardState.CheckPrewriteLocal(ctx, req)
			if errors.Is(fErr, mvcc.ErrTxnConflict) || (fErr == nil && len(finalCheck.Blocking) != 0) {
				return nil, stateError(mvcc.ErrTxnConflict, current)
			}
			if fErr != nil {
				return nil, stateError(fErr, current)
			}
			continue
		}

		timer := time.NewTimer(min(remaining, prewriteIntentWaitSlice))
		select {
		case <-check.changed:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, proposalError(ctx.Err())
		}
		timer.Stop()
	}
}

func (n *Node) tryResolvePrewriteBlockingSecondaries(
	ctx context.Context,
	current *raftReplica,
	target *cluster.ShardTarget,
	blocking []mvcc.BlockingIntentGroup,
) bool {
	var secondaryGroups []mvcc.BlockingIntentGroup
	var txns []*cluster.TxnRef
	for _, group := range blocking {
		if group.Secondary {
			secondaryGroups = append(secondaryGroups, group)
			txns = append(txns, group.Transaction)
		}
	}
	if len(secondaryGroups) == 0 {
		return false
	}
	probeCtx, cancel := context.WithTimeout(ctx, prewriteInlineResolveTimeout)
	defer cancel()
	statuses, failures := n.lookupTerminalPrimaries(probeCtx, txns, resolveLocksOperation, target.GetShardId())

	var batchEntries []*cluster.ResolveLocksEntry
	resolvedAny := false
	for i, group := range secondaryGroups {
		if failures[i] != nil || statuses[i] == nil {
			continue
		}
		if statuses[i].GetCommitted() == nil && statuses[i].GetRolledBack() == nil {
			continue
		}
		if n.cfg.BatchTerminalResolution {
			batchEntries = append(batchEntries, &cluster.ResolveLocksEntry{
				Transaction:         group.Transaction,
				Keys:                group.Keys,
				PushedPrimaryStatus: statuses[i],
			})
			continue
		}
		if _, err := n.proposeResolution(probeCtx, current, mvcc.SingleResolveRequest(target, group.Transaction, group.Keys), statuses[i]); err == nil {
			resolvedAny = true
		}
	}
	if len(batchEntries) != 0 {
		if err := n.resolveTerminalItems(probeCtx, current, target, batchEntries, resolveLocksOperation, false); err == nil {
			resolvedAny = true
		}
	}
	return resolvedAny
}
