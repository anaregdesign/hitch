package node

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const (
	primaryLease        = 5 * time.Second
	recoveryInterval    = 150 * time.Millisecond
	recoveryGroupBudget = 1200 * time.Millisecond
	recoveryBatch       = 8
)

type leaseKey struct {
	group   *shard
	startTs uint64
}

type leaseObservation struct {
	term       uint64
	rangeEpoch uint64
	expiresAt  time.Time
}

type recoveryState struct {
	mu             sync.Mutex
	observed       map[leaseKey]leaseObservation
	expiryResolved atomic.Uint64
	completed      atomic.Uint64
	retries        atomic.Uint64
}

// RecoveryStats contains monotonic per-process counters for Store recovery.
type RecoveryStats struct {
	ExpiryDecisions uint64
	Completed       uint64
	FailedAttempts  uint64
}

func (n *Node) RecoveryStats() RecoveryStats {
	return RecoveryStats{
		ExpiryDecisions: n.txnRecovery.expiryResolved.Load(),
		Completed:       n.txnRecovery.completed.Load(),
		FailedAttempts:  n.txnRecovery.retries.Load(),
	}
}

func (r *recoveryState) expired(group *shard, target *cluster.ShardTarget, txn *cluster.TxnRef, term uint64) bool {
	key := leaseKey{group: group, startTs: txn.StartTs}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	observation, exists := r.observed[key]
	if !exists || observation.term != term || observation.rangeEpoch != target.RangeEpoch {
		if r.observed == nil {
			r.observed = make(map[leaseKey]leaseObservation)
		}
		r.observed[key] = leaseObservation{term: term, rangeEpoch: target.RangeEpoch, expiresAt: now.Add(primaryLease)}
		return false
	}
	return !now.Before(observation.expiresAt)
}

func (r *recoveryState) forget(group *shard, txn *cluster.TxnRef) {
	r.mu.Lock()
	delete(r.observed, leaseKey{group: group, startTs: txn.GetStartTs()})
	r.mu.Unlock()
}

func (r *recoveryState) prune(live map[*shard]struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key := range r.observed {
		if _, found := live[key.group]; !found || !key.group.group.IsLeader() {
			delete(r.observed, key)
		}
	}
}

type recoveryCursor struct {
	term       uint64
	rangeEpoch uint64
	after      []byte
	resolved   map[uint64]int
}

func (n *Node) startRecovery() {
	n.worker.Go(func() {
		timer := time.NewTicker(recoveryInterval)
		defer timer.Stop()
		cursors := make(map[*shard]*recoveryCursor)
		for {
			select {
			case <-n.ctx.Done():
				return
			case <-timer.C:
			}
			live := make(map[*shard]struct{})
			for _, current := range n.LocalGroups() {
				if current.data == nil || !current.group.IsLeader() || n.ctx.Err() != nil {
					continue
				}
				live[current] = struct{}{}
				cursor := cursors[current]
				if cursor == nil {
					cursor = new(recoveryCursor)
					cursors[current] = cursor
				}
				ctx, cancel := context.WithTimeout(n.ctx, recoveryGroupBudget)
				n.recoverGroup(ctx, current, cursor)
				cancel()
			}
			for current := range cursors {
				if _, found := live[current]; !found {
					delete(cursors, current)
				}
			}
			n.txnRecovery.prune(live)
		}
	})
}

func (n *Node) recoverGroup(ctx context.Context, current *shard, cursor *recoveryCursor) {
	state, err := current.group.Status(ctx)
	if err != nil || state.Lead != current.replicaID {
		return
	}
	target := current.data.Target()
	term := state.GetTerm()
	if term != cursor.term || target.RangeEpoch != cursor.rangeEpoch {
		*cursor = recoveryCursor{term: term, rangeEpoch: target.RangeEpoch, resolved: make(map[uint64]int)}
	}
	work, next, err := current.data.RecoveryWork(ctx, cursor.after, recoveryBatch)
	if err != nil {
		n.txnRecovery.retries.Add(1)
		return
	}
	cursor.after = next
	for _, item := range work {
		if ctx.Err() != nil {
			return
		}
		if item.Status.GetPending() != nil {
			request := &cluster.FinishPrimaryRequest{
				Target: target, Transaction: item.Transaction,
				Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
					Mode: cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED,
				}},
			}
			response, err := n.expirePending(ctx, current, request, term)
			if err != nil {
				n.txnRecovery.retries.Add(1)
				continue
			}
			item.Status = response.Status
		}
		if item.Status.GetCommitted() == nil && item.Status.GetRolledBack() == nil {
			continue
		}
		n.txnRecovery.forget(current, item.Transaction)
		if err := n.recoverTerminal(ctx, current, cursor, target, item); err != nil {
			n.txnRecovery.retries.Add(1)
		}
	}
}

func (n *Node) recoverTerminal(ctx context.Context, current *shard, cursor *recoveryCursor,
	target *cluster.ShardTarget, item mvcc.RecoveryItem,
) error {
	startTs := item.Transaction.StartTs
	for index := cursor.resolved[startTs]; index < len(item.Keys); index++ {
		if err := n.resolveSecondary(ctx, item.Transaction, item.Keys[index]); err != nil {
			return err
		}
		cursor.resolved[startTs] = index + 1
	}
	command, err := mvcc.RecoveryCompleteCommand(target, item.Transaction)
	if err != nil {
		return err
	}
	result, err := current.group.ProposeIfTerm(ctx, cursor.term, command)
	if err != nil {
		return err
	}
	if err := mvcc.CheckOutcome(result); err != nil {
		return err
	}
	delete(cursor.resolved, startTs)
	n.txnRecovery.completed.Add(1)
	return nil
}
