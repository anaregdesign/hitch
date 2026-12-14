package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	primaryLease             = 5 * time.Second
	secondaryOrphanGrace     = time.Second
	recoveryInterval         = 150 * time.Millisecond
	recoveryShardBudget      = 1200 * time.Millisecond
	recoveryCompletionBudget = 1200 * time.Millisecond
	recoveryBatch            = 8
	recoveryWorkers          = 4
	recoveryQueueLimit       = 64
	// Running items retain their slots. Allow another complete batch to
	// accumulate while one runs, plus one slot reserved for discovery.
	recoveryShardLimit   = 2*recoveryBatch + 1
	recoveryShardWorkers = 2
)

type leaseKey struct {
	replica *raftReplica
	startTs uint64
}

type leaseObservation struct {
	term       uint64
	rangeEpoch uint64
	expiresAt  time.Time
}

type recoveryState struct {
	mu                sync.Mutex
	observed          map[leaseKey]leaseObservation
	queue             []recoveryTask
	wake              chan struct{}
	active            map[leaseKey]struct{}
	outstanding       map[*raftReplica]int
	running           map[*raftReplica]int
	secondaryObserved map[leaseKey]time.Time
	secondaryQueue    []secondaryIntentTask
	secondaryWake     chan struct{}
	secondaryActive   map[leaseKey]struct{}
	queued            [recoverySources][recoveryAdmissions]uint64
	latency           [recoverySources][recoveryStages]durationMetric
	statusTerminal    atomic.Uint64
	statusFenced      atomic.Uint64
	routes            [txnRouteOperations][txnRouteOutcomes]atomic.Uint64
	expiryResolved    atomic.Uint64
	completed         atomic.Uint64
	retries           atomic.Uint64
}

type secondaryIntentTask struct {
	replica *raftReplica
	target  *cluster.ShardTarget
	item    mvcc.SecondaryIntentItem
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

func (r *recoveryState) expired(replica *raftReplica, target *cluster.ShardTarget, txn *cluster.TxnRef, term uint64) bool {
	key := leaseKey{replica: replica, startTs: txn.StartTs}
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

func (r *recoveryState) forget(replica *raftReplica, txn *cluster.TxnRef) {
	r.mu.Lock()
	delete(r.observed, leaseKey{replica: replica, startTs: txn.GetStartTs()})
	r.mu.Unlock()
}

func (r *recoveryState) prune(live map[*raftReplica]struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key := range r.observed {
		if _, found := live[key.replica]; !found || !key.replica.raft.IsLeader() {
			delete(r.observed, key)
		}
	}
	for key := range r.secondaryObserved {
		if _, found := live[key.replica]; !found || !key.replica.raft.IsLeader() || key.replica.shardState.AppliedIntents() == 0 {
			delete(r.secondaryObserved, key)
		}
	}
}

func (r *recoveryState) clearSecondaryReplica(replica *raftReplica) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key := range r.secondaryObserved {
		if key.replica == replica {
			delete(r.secondaryObserved, key)
		}
	}
}

func (r *recoveryState) forgetSecondary(replica *raftReplica, txn *cluster.TxnRef) {
	r.mu.Lock()
	delete(r.secondaryObserved, leaseKey{replica: replica, startTs: txn.GetStartTs()})
	r.mu.Unlock()
}

func (r *recoveryState) scheduleSecondaryIfAged(replica *raftReplica, target *cluster.ShardTarget, item mvcc.SecondaryIntentItem) {
	key := leaseKey{replica: replica, startTs: item.Transaction.GetStartTs()}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.secondaryObserved == nil {
		r.secondaryObserved = make(map[leaseKey]time.Time)
	}
	firstSeen, exists := r.secondaryObserved[key]
	if !exists {
		r.secondaryObserved[key] = now
		return
	}
	if now.Sub(firstSeen) < secondaryOrphanGrace {
		return
	}
	if r.secondaryWake == nil || len(r.secondaryActive) >= recoveryQueueLimit {
		return
	}
	if _, active := r.secondaryActive[key]; active {
		return
	}
	r.secondaryQueue = append(r.secondaryQueue, secondaryIntentTask{
		replica: replica,
		target:  proto.CloneOf(target),
		item:    item,
	})
	r.secondaryActive[key] = struct{}{}
	select {
	case r.secondaryWake <- struct{}{}:
	default:
	}
}

func (r *recoveryState) nextSecondaryBatch(ctx context.Context) ([]secondaryIntentTask, bool) {
	for ctx.Err() == nil {
		r.mu.Lock()
		if len(r.secondaryQueue) != 0 {
			first := r.secondaryQueue[0]
			batch := make([]secondaryIntentTask, 0, min(recoveryBatch, len(r.secondaryQueue)))
			remaining := r.secondaryQueue[:0]
			for _, task := range r.secondaryQueue {
				if task.replica == first.replica && len(batch) < recoveryBatch && proto.Equal(task.target, first.target) {
					batch = append(batch, task)
				} else {
					remaining = append(remaining, task)
				}
			}
			for i := len(remaining); i < len(r.secondaryQueue); i++ {
				r.secondaryQueue[i] = secondaryIntentTask{}
			}
			r.secondaryQueue = remaining
			if len(r.secondaryQueue) != 0 {
				select {
				case r.secondaryWake <- struct{}{}:
				default:
				}
			}
			r.mu.Unlock()
			return batch, true
		}
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, false
		case <-r.secondaryWake:
		}
	}
	return nil, false
}

func (r *recoveryState) finishSecondaryBatch(tasks []secondaryIntentTask) {
	r.mu.Lock()
	for _, task := range tasks {
		delete(r.secondaryActive, leaseKey{replica: task.replica, startTs: task.item.Transaction.GetStartTs()})
	}
	r.mu.Unlock()
}

type recoveryCursor struct {
	target      *cluster.ShardTarget
	after       []byte
	intentAfter []byte
}

type recoverySource int

const (
	recoveryDecision recoverySource = iota
	recoveryScan
	recoverySources
)

type recoveryAdmission int

const (
	recoveryQueued recoveryAdmission = iota
	recoveryDuplicate
	recoveryFull
	recoveryAdmissions
)

type recoveryStage int

const (
	recoverySecondaries recoveryStage = iota
	recoveryCompletion
	recoveryStages
)

type recoveryTask struct {
	replica    *raftReplica
	txn        *cluster.TxnRef
	source     recoverySource
	queuedAt   time.Time
	retryAfter time.Time
	progress   recoveryProgress
}

type recoveryProgress struct {
	term                uint64
	target              *cluster.ShardTarget
	resolved            int
	secondariesObserved bool
	completion          recoveryCompletionState
}

type recoveryCompletionState uint8

const (
	recoveryNotCompleted recoveryCompletionState = iota
	recoveryCompletionUnconfirmed
	recoveryCompletionObserved
)

func (p *recoveryProgress) bind(term uint64, target *cluster.ShardTarget) {
	if p.term != term || !proto.Equal(p.target, target) {
		*p = recoveryProgress{term: term, target: target}
	}
}

func (task *recoveryTask) retryCompletion(err error) bool {
	progress := &task.progress
	if errors.Is(err, context.DeadlineExceeded) && progress.completion == recoveryNotCompleted {
		progress.completion = recoveryCompletionUnconfirmed
		// Give the first ambiguous completion its own confirmation turn,
		// even if secondary resolution already used the ordinary retry.
		task.retryAfter = time.Time{}
	}
	return progress.resolved != 0 || progress.completion == recoveryCompletionUnconfirmed
}

func (r *recoveryState) schedule(task recoveryTask) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := leaseKey{replica: task.replica, startTs: task.txn.StartTs}
	if _, found := r.active[key]; found {
		r.queued[task.source][recoveryDuplicate]++
		return
	}
	storeLimit, shardLimit := recoveryQueueLimit, recoveryShardLimit
	if task.source == recoveryDecision {
		// Reserve scan admission under a continuous stream of new decisions.
		storeLimit -= recoveryWorkers
		shardLimit--
	}
	if r.wake == nil || len(r.active) >= storeLimit || r.outstanding[task.replica] >= shardLimit {
		r.queued[task.source][recoveryFull]++
		task.replica.recoveryScanDue.Store(true)
		return
	}
	r.queue = append(r.queue, task)
	r.active[key] = struct{}{}
	r.outstanding[task.replica]++
	r.queued[task.source][recoveryQueued]++
	r.signal()
}

// signal is called with r.mu held. One woken worker can wake another after it
// dequeues a task, while each shard keeps its own upper bound on running work.
func (r *recoveryState) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *recoveryState) next(ctx context.Context) (recoveryTask, bool) {
	for ctx.Err() == nil {
		r.mu.Lock()
		now := time.Now()
		var nextRetry time.Time
		for i, task := range r.queue {
			if r.running[task.replica] >= recoveryShardWorkers {
				continue
			}
			if task.retryAfter.After(now) {
				if nextRetry.IsZero() || task.retryAfter.Before(nextRetry) {
					nextRetry = task.retryAfter
				}
				continue
			}
			copy(r.queue[i:], r.queue[i+1:])
			r.queue[len(r.queue)-1] = recoveryTask{}
			r.queue = r.queue[:len(r.queue)-1]
			r.running[task.replica]++
			if len(r.queue) != 0 {
				r.signal()
			}
			r.mu.Unlock()
			return task, true
		}
		r.mu.Unlock()
		var timer *time.Timer
		var retry <-chan time.Time
		if !nextRetry.IsZero() {
			timer = time.NewTimer(time.Until(nextRetry))
			retry = timer.C
		}
		select {
		case <-ctx.Done():
		case <-r.wake:
		case <-retry:
		}
		if timer != nil {
			timer.Stop()
		}
	}
	return recoveryTask{}, false
}

func (r *recoveryState) finishTurn(task recoveryTask, more bool, err error) {
	if err == nil {
		task.retryAfter = time.Time{}
	} else {
		r.retries.Add(1)
		// Retry once with the current offset. Release the bounded slot on
		// persistent failure so a periodic scan can rediscover the manifest.
		more = more && task.retryAfter.IsZero()
		task.retryAfter = time.Now().Add(recoveryInterval)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if more {
		r.queue = append(r.queue, task)
	} else {
		delete(r.active, leaseKey{replica: task.replica, startTs: task.txn.StartTs})
		if r.outstanding[task.replica]--; r.outstanding[task.replica] == 0 {
			delete(r.outstanding, task.replica)
		}
	}
	if r.running[task.replica]--; r.running[task.replica] == 0 {
		delete(r.running, task.replica)
	}
	if len(r.queue) != 0 {
		r.signal()
	}
}

func (r *recoveryState) observe(task recoveryTask, stage recoveryStage) {
	elapsed := time.Since(task.queuedAt)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.latency[task.source][stage].add(elapsed)
}

func (n *Node) notifyRecovery(current *raftReplica, txn *cluster.TxnRef) {
	n.txnRecovery.schedule(recoveryTask{replica: current, txn: proto.CloneOf(txn), source: recoveryDecision, queuedAt: time.Now()})
}

func (r *recoveryState) prepare() {
	r.queue = make([]recoveryTask, 0, recoveryQueueLimit)
	r.wake = make(chan struct{}, 1)
	r.active = make(map[leaseKey]struct{})
	r.outstanding = make(map[*raftReplica]int)
	r.running = make(map[*raftReplica]int)
	r.secondaryObserved = make(map[leaseKey]time.Time)
	r.secondaryQueue = make([]secondaryIntentTask, 0, recoveryQueueLimit)
	r.secondaryWake = make(chan struct{}, 1)
	r.secondaryActive = make(map[leaseKey]struct{})
}

func (n *Node) startRecovery() {
	r := &n.txnRecovery
	r.prepare()
	for range recoveryWorkers {
		n.worker.Go(func() {
			if n.cfg.BatchTerminalResolution {
				n.runRecoveryBatches()
				return
			}
			for {
				task, ok := r.next(n.ctx)
				if !ok {
					return
				}
				more, err := n.recoverTransaction(&task)
				r.finishTurn(task, more, err)
			}
		})
	}
	for range recoveryShardWorkers {
		n.worker.Go(func() {
			for {
				tasks, ok := r.nextSecondaryBatch(n.ctx)
				if !ok {
					return
				}
				n.recoverSecondaryBatch(tasks)
				r.finishSecondaryBatch(tasks)
			}
		})
	}
	n.worker.Go(func() {
		timer := time.NewTicker(recoveryInterval)
		defer timer.Stop()
		cursors := make(map[*raftReplica]*recoveryCursor)
		first := 0
		for {
			select {
			case <-n.ctx.Done():
				return
			case <-timer.C:
			}
			live := make(map[*raftReplica]struct{})
			replicas := n.localReplicas()
			for i := range replicas {
				current := replicas[(first+i)%len(replicas)]
				if current.shardState == nil || !current.raft.IsLeader() || n.ctx.Err() != nil {
					continue
				}
				live[current] = struct{}{}
				cursor := cursors[current]
				if cursor == nil {
					cursor = new(recoveryCursor)
					cursors[current] = cursor
				}
				ctx, cancel := context.WithTimeout(n.ctx, recoveryShardBudget)
				n.scanRecovery(ctx, current, cursor)
				cancel()
			}
			if len(replicas) != 0 {
				first = (first + 1) % len(replicas)
			}
			for current := range cursors {
				if _, found := live[current]; !found {
					delete(cursors, current)
				}
			}
			r.prune(live)
		}
	})
}

func (n *Node) scanRecovery(ctx context.Context, current *raftReplica, cursor *recoveryCursor) {
	target := current.shardState.Target()
	if !proto.Equal(target, cursor.target) {
		*cursor = recoveryCursor{target: target}
	}
	work, next, err := current.shardState.RecoveryWork(ctx, cursor.after, recoveryBatch)
	if err != nil {
		n.txnRecovery.retries.Add(1)
		return
	}
	cursor.after = next
	for _, item := range work {
		n.txnRecovery.schedule(recoveryTask{replica: current, txn: item.Transaction, source: recoveryScan, queuedAt: time.Now()})
	}
	if current.shardState.AppliedIntents() == 0 {
		cursor.intentAfter = nil
		n.txnRecovery.clearSecondaryReplica(current)
		return
	}
	intents, nextIntent, err := current.shardState.SecondaryIntentWork(ctx, cursor.intentAfter, recoveryBatch)
	if err != nil {
		n.txnRecovery.retries.Add(1)
		return
	}
	cursor.intentAfter = nextIntent
	for _, item := range intents {
		n.txnRecovery.scheduleSecondaryIfAged(current, target, item)
	}
}

func (n *Node) recoverSecondaryBatch(tasks []secondaryIntentTask) {
	if len(tasks) == 0 {
		return
	}
	current := tasks[0].replica
	target := tasks[0].target
	if current.shardState == nil || !current.raft.IsLeader() || !proto.Equal(current.shardState.Target(), target) {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, recoveryShardBudget)
	defer cancel()
	txns := make([]*cluster.TxnRef, len(tasks))
	for i, task := range tasks {
		txns[i] = task.item.Transaction
	}
	statuses, failures := n.lookupTerminalPrimaries(ctx, txns, resolveLocksOperation, target.ShardId)
	for i, task := range tasks {
		if ctx.Err() != nil {
			return
		}
		if failures[i] != nil {
			n.txnRecovery.retries.Add(1)
			continue
		}
		if statuses[i] != nil {
			continue
		}
		status, err := n.expireRemotePrimary(ctx, task.item.Transaction)
		if err != nil {
			n.txnRecovery.retries.Add(1)
			continue
		}
		if status.GetCommitted() != nil || status.GetRolledBack() != nil {
			statuses[i] = status
		}
	}
	var batchEntries []*cluster.ResolveLocksEntry
	for i, task := range tasks {
		status := statuses[i]
		if status == nil || (status.GetCommitted() == nil && status.GetRolledBack() == nil) {
			continue
		}
		if n.cfg.BatchTerminalResolution {
			batchEntries = append(batchEntries, &cluster.ResolveLocksEntry{
				Transaction:         task.item.Transaction,
				Keys:                task.item.Keys,
				PushedPrimaryStatus: status,
			})
			continue
		}
		_, err := n.proposeResolution(ctx, current, mvcc.SingleResolveRequest(target, task.item.Transaction, task.item.Keys), status)
		if err != nil {
			n.txnRecovery.retries.Add(1)
			continue
		}
		n.txnRecovery.forgetSecondary(current, task.item.Transaction)
	}
	if len(batchEntries) != 0 {
		if err := n.resolveTerminalItems(ctx, current, target, batchEntries, resolveLocksOperation, false); err != nil {
			n.txnRecovery.retries.Add(1)
			return
		}
		for _, entry := range batchEntries {
			n.txnRecovery.forgetSecondary(current, entry.Transaction)
		}
	}
}

func (n *Node) recoverTransaction(task *recoveryTask) (more bool, err error) {
	current := task.replica
	ctx, cancel := context.WithTimeout(n.ctx, recoveryShardBudget)
	defer cancel()
	state, err := current.raft.Status(ctx)
	if err != nil || state.Lead != current.replicaID {
		return false, err
	}
	target := current.shardState.Target()
	task.progress.bind(state.GetTerm(), target)
	item, err := current.shardState.FindRecoveryWork(ctx, target, task.txn)
	if err != nil {
		return task.progress.completion == recoveryCompletionUnconfirmed, err
	}
	if item == nil {
		return n.confirmRecoveryCompletion(ctx, task)
	}
	if item.Status.GetPending() != nil {
		status, err := n.recoverPending(ctx, current, target, task.txn, state.GetTerm())
		if err != nil {
			return false, err
		}
		item.Status = status
	}
	if item.Status.GetCommitted() == nil && item.Status.GetRolledBack() == nil {
		return false, nil
	}

	n.txnRecovery.forget(current, task.txn)
	progress := &task.progress
	if progress.resolved < len(item.Keys) {
		count, err := n.resolveSecondaryBatch(ctx, task.txn, item.Keys[progress.resolved:])
		if err != nil {
			return progress.resolved != 0, err
		}
		progress.resolved += count
		if progress.resolved < len(item.Keys) {
			return true, nil
		}
	}
	if !progress.secondariesObserved {
		n.txnRecovery.observe(*task, recoverySecondaries)
		n.traceRecovery("recovery_secondaries", recoverySourceLabel(task.source), task.txn, task.queuedAt, len(item.Keys), nil)
		progress.secondariesObserved = true
	}
	command, err := mvcc.RecoveryCompleteCommand(target, task.txn)
	if err != nil {
		return false, err
	}
	completeCtx, completeCancel := context.WithTimeout(n.ctx, recoveryCompletionBudget)
	defer completeCancel()
	result, err := current.raft.ProposeIfTerm(completeCtx, state.GetTerm(), command)
	if err != nil {
		return task.retryCompletion(err), err
	}
	if err := mvcc.CheckOutcome(result); err != nil {
		return false, err
	}
	n.observeRecoveryCompletion(task)
	return false, nil
}

func (n *Node) confirmRecoveryCompletion(ctx context.Context, task *recoveryTask) (more bool, err error) {
	progress, current := &task.progress, task.replica
	if progress.completion != recoveryCompletionUnconfirmed {
		return false, nil
	}
	// In the same ownership and leader term, a missing manifest plus an
	// exact terminal primary confirms a completion whose reply was lost.
	status, err := current.shardState.TerminalPrimary(ctx, progress.target, task.txn)
	if err != nil {
		return true, err
	}
	if status.GetCommitted() == nil && status.GetRolledBack() == nil {
		return false, nil
	}
	state, err := current.raft.Status(ctx)
	if err != nil {
		return true, err
	}
	if state.Lead == current.replicaID && state.GetTerm() == progress.term && proto.Equal(current.shardState.Target(), progress.target) {
		n.observeRecoveryCompletion(task)
	}
	return false, nil
}

func (n *Node) observeRecoveryCompletion(task *recoveryTask) {
	progress := &task.progress
	if progress.completion != recoveryCompletionObserved {
		progress.completion = recoveryCompletionObserved
		n.txnRecovery.observe(*task, recoveryCompletion)
		n.traceRecovery("recovery_completion", recoverySourceLabel(task.source), task.txn, task.queuedAt, progress.resolved, nil)
		n.txnRecovery.completed.Add(1)
	}
}

func (n *Node) recoverPending(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, txn *cluster.TxnRef, term uint64) (*cluster.PrimaryStatus, error) {
	request := &cluster.FinishPrimaryRequest{
		Target: target, Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
			Mode: cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED,
		}},
	}
	response, err := n.expirePending(ctx, current, request, term)
	return response.GetStatus(), err
}
