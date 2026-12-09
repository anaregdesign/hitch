package node

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/terminalpb"
)

const (
	defaultPrewriteIntentWaitBudget = 25 * time.Millisecond
	prewriteIntentWaitSlice         = 10 * time.Millisecond
	prewriteInlineResolveTimeout    = 250 * time.Millisecond
	maxPrewriteLatchWaitersPerKey   = 8
)

type keyLatchTable struct {
	mu      sync.Mutex
	held    map[string]chan struct{}
	waiters map[string]int
}

func prewriteLatchKeys(req *cluster.PrewriteRequest) []string {
	set := req.GetWriteSet()
	keyspace := req.GetTransaction().GetKeyspaceId()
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

// acquire locks keys in strictly ascending lexicographic order so concurrent
// multi-key Prewrite requests on the same Shard Leader never deadlock.
func (t *keyLatchTable) acquire(ctx context.Context, sortedKeys []string) (func(), error) {
	for i := 0; i < len(sortedKeys); i++ {
		key := sortedKeys[i]
		for {
			t.mu.Lock()
			waitCh, busy := t.held[key]
			if !busy {
				if t.held == nil {
					t.held = make(map[string]chan struct{}, len(sortedKeys))
				}
				t.held[key] = make(chan struct{})
				t.mu.Unlock()
				break
			}
			if t.waiters[key] >= maxPrewriteLatchWaitersPerKey {
				t.mu.Unlock()
				t.releaseSlice(sortedKeys[:i])
				return nil, consensus.ErrBusy
			}
			if t.waiters == nil {
				t.waiters = make(map[string]int, len(sortedKeys))
			}
			t.waiters[key]++
			t.mu.Unlock()
			select {
			case <-waitCh:
				t.mu.Lock()
				if t.waiters[key] <= 1 {
					delete(t.waiters, key)
				} else {
					t.waiters[key]--
				}
				t.mu.Unlock()
			case <-ctx.Done():
				t.mu.Lock()
				if t.waiters[key] <= 1 {
					delete(t.waiters, key)
				} else {
					t.waiters[key]--
				}
				t.mu.Unlock()
				t.releaseSlice(sortedKeys[:i])
				return nil, ctx.Err()
			}
		}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			t.releaseSlice(sortedKeys)
		})
	}, nil
}

func (t *keyLatchTable) releaseSlice(keys []string) {
	if len(keys) == 0 {
		return
	}
	t.mu.Lock()
	for _, key := range keys {
		if ch, ok := t.held[key]; ok {
			delete(t.held, key)
			close(ch)
		}
	}
	t.mu.Unlock()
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
		if _, fastErr := current.shardState.CheckPrewriteLocal(ctx, req); errors.Is(fastErr, mvcc.ErrTxnConflict) {
			if rErr := n.validateExactReadReplica(current, req.Target); rErr != nil {
				return nil, rErr
			}
			return nil, stateError(mvcc.ErrTxnConflict, current)
		}
		release, err := current.prewriteLatches.acquire(ctx, latchKeys)
		if err != nil {
			return nil, proposalError(err)
		}
		changed := current.shardState.SubscribeStateChange()
		precheck, err := current.shardState.CheckPrewriteLocal(ctx, req)
		if err != nil {
			release()
			if errors.Is(err, mvcc.ErrTxnConflict) {
				if rErr := n.validateExactReadReplica(current, req.Target); rErr != nil {
					return nil, rErr
				}
				return nil, stateError(mvcc.ErrTxnConflict, current)
			}
			return nil, stateError(err, current)
		}
		if len(precheck.Blocking) == 0 {
			result, propErr := current.raft.Propose(ctx, command)
			release()
			if propErr != nil {
				return nil, proposalError(propErr)
			}
			resp, decErr := mvcc.DecodePrewrite(result)
			if decErr != nil {
				return nil, stateError(decErr, current)
			}
			return resp, nil
		}
		release()

		if err := n.validateCurrentReadReplica(current, req.Target); err != nil {
			return nil, err
		}
		if (n.cfg.ResolveTerminalIntentsOnRead || n.cfg.BatchTerminalResolution) &&
			n.tryResolvePrewriteBlockingSecondaries(ctx, current, req.Target, precheck.Blocking) {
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
		case <-changed:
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

	var batchItems []*terminalpb.SecondaryKeys
	resolvedAny := false
	for i, group := range secondaryGroups {
		if failures[i] != nil || statuses[i] == nil {
			continue
		}
		if statuses[i].GetCommitted() == nil && statuses[i].GetRolledBack() == nil {
			continue
		}
		if n.cfg.BatchTerminalResolution {
			batchItems = append(batchItems, &terminalpb.SecondaryKeys{
				Transaction: group.Transaction,
				Keys:        group.Keys,
			})
			continue
		}
		if _, err := n.proposeResolution(probeCtx, current, &cluster.ResolveLocksRequest{
			Target:      target,
			Transaction: group.Transaction,
			Keys:        group.Keys,
		}, statuses[i]); err == nil {
			resolvedAny = true
		}
	}
	if len(batchItems) != 0 {
		if err := n.resolveTerminalItems(probeCtx, current, target, batchItems, resolveLocksOperation, false); err == nil {
			resolvedAny = true
		}
	}
	return resolvedAny
}
