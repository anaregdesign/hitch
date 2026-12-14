package node

import (
	"context"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	recoveryDecisionQuiet = 2 * time.Millisecond
	recoveryDecisionMax   = 4 * time.Millisecond
	recoveryDestinations  = 4
)

func (r *recoveryState) nextBatch(ctx context.Context) []recoveryTask {
	for ctx.Err() == nil {
		r.mu.Lock()
		now := time.Now()
		var wakeAt time.Time
		var seen [recoveryQueueLimit]*raftReplica
		seenCount := 0
		recordWake := func(at time.Time) {
			if wakeAt.IsZero() || at.Before(wakeAt) {
				wakeAt = at
			}
		}
		for i, task := range r.queue {
			if r.running[task.replica] != 0 || slices.Contains(seen[:seenCount], task.replica) {
				continue
			}
			if task.retryAfter.After(now) {
				recordWake(task.retryAfter)
				continue
			}
			seen[seenCount] = task.replica
			seenCount++
			last := task.queuedAt
			scan := false
			count := 0
			for _, item := range r.queue[i:] {
				if item.replica != task.replica || item.retryAfter.After(now) {
					continue
				}
				if item.queuedAt.After(last) {
					last = item.queuedAt
				}
				scan = scan || item.source == recoveryScan
				count++
			}
			readyAt := task.queuedAt.Add(recoveryDecisionMax)
			if quiet := last.Add(recoveryDecisionQuiet); quiet.Before(readyAt) {
				readyAt = quiet
			}
			if count < recoveryBatch && !scan && readyAt.After(now) {
				recordWake(readyAt)
				continue
			}
			batch := make([]recoveryTask, 0, min(count, recoveryBatch))
			r.queue = slices.DeleteFunc(r.queue, func(item recoveryTask) bool {
				if item.replica != task.replica || item.retryAfter.After(now) || len(batch) == recoveryBatch {
					return false
				}
				batch = append(batch, item)
				return true
			})
			r.running[task.replica] = len(batch)
			if len(r.queue) != 0 {
				r.signal()
			}
			r.mu.Unlock()
			return batch
		}
		r.mu.Unlock()
		var timer *time.Timer
		var alarm <-chan time.Time
		if !wakeAt.IsZero() {
			timer = time.NewTimer(time.Until(wakeAt))
			alarm = timer.C
		}
		select {
		case <-ctx.Done():
		case <-r.wake:
		case <-alarm:
		}
		if timer != nil {
			timer.Stop()
		}
	}
	return nil
}

type recoveryBatchResult struct {
	more bool
	err  error
}

func (n *Node) runRecoveryBatches() {
	r := &n.txnRecovery
	for {
		tasks := r.nextBatch(n.ctx)
		if len(tasks) == 0 {
			return
		}
		current := tasks[0].replica
		results := n.recoverTransactionBatch(tasks)
		hadErr := false
		for i, task := range tasks {
			if results[i].err != nil {
				hadErr = true
			}
			r.finishTurn(task, results[i].more, results[i].err)
		}
		if !hadErr && current.shardState != nil && current.raft.IsLeader() && n.ctx.Err() == nil && needsRecoveryRefill(tasks) {
			n.refillRecoveryAfterBatch(current)
		}
	}
}

// Consume the hint before scanning so an admission failure racing the scan
// requests another pass. The periodic cursor remains the authority for
// rediscovery after a crash, leadership change, failure or missed wake.
func needsRecoveryRefill(tasks []recoveryTask) bool {
	if tasks[0].replica.recoveryScanDue.Swap(false) {
		return true
	}
	for _, task := range tasks {
		if task.source == recoveryScan {
			return true
		}
	}
	return false
}

func (n *Node) refillRecoveryAfterBatch(current *raftReplica) {
	ctx, cancel := context.WithTimeout(n.ctx, recoveryShardBudget)
	defer cancel()
	var after []byte
	scheduled := 0
	for range 4 {
		work, next, err := current.shardState.RecoveryWork(ctx, after, recoveryBatch)
		if err != nil || len(work) == 0 {
			return
		}
		now := time.Now()
		for _, item := range work {
			if item.Status.GetCommitted() != nil || item.Status.GetRolledBack() != nil {
				n.txnRecovery.schedule(recoveryTask{
					replica:  current,
					txn:      item.Transaction,
					source:   recoveryScan,
					queuedAt: now,
				})
				scheduled++
				if scheduled >= recoveryBatch {
					return
				}
			}
		}
		if len(next) == 0 {
			return
		}
		after = next
	}
}

func (n *Node) recoverTransactionBatch(tasks []recoveryTask) []recoveryBatchResult {
	results := make([]recoveryBatchResult, len(tasks))
	current := tasks[0].replica
	ctx, cancel := context.WithTimeout(n.ctx, recoveryShardBudget)
	defer cancel()
	status, err := current.raft.Status(ctx)
	if err != nil || status.Lead != current.replicaID {
		for i := range results {
			results[i].err = err
		}
		return results
	}
	term, target := status.GetTerm(), current.shardState.Target()
	txns := make([]*cluster.TxnRef, len(tasks))
	for i := range tasks {
		txns[i] = tasks[i].txn
		tasks[i].progress.bind(term, target)
	}
	items, err := current.shardState.FindRecoveryWorkBatch(ctx, target, txns)
	if err != nil {
		// Isolate a stale manifest after a target or phase transition.
		if retryableBatchOutcome(err) {
			for i := range tasks {
				results[i].more, results[i].err = n.recoverTransaction(&tasks[i])
			}
		} else {
			for i := range results {
				results[i] = recoveryBatchResult{tasks[i].progress.completion == recoveryCompletionUnconfirmed, err}
			}
		}
		return results
	}
	for i, item := range items {
		if item == nil {
			results[i].more, results[i].err = n.confirmRecoveryCompletion(ctx, &tasks[i])
			continue
		}
		if item.Status.GetPending() != nil {
			item.Status, results[i].err = n.recoverPending(ctx, current, target, txns[i], term)
		}
		if item.Status.GetCommitted() == nil && item.Status.GetRolledBack() == nil {
			items[i] = nil
			continue
		}
		n.txnRecovery.forget(current, txns[i])
	}
	n.resolveRecoveryBatch(ctx, tasks, items, results)

	var complete []int
	var refs []*cluster.TxnRef
	for i, item := range items {
		task := &tasks[i]
		if item == nil || results[i].err != nil {
			continue
		}
		if task.progress.resolved < len(item.Keys) {
			results[i].more = true
			continue
		}
		if !task.progress.secondariesObserved {
			n.txnRecovery.observe(*task, recoverySecondaries)
			n.traceRecovery("recovery_secondaries", recoverySourceLabel(task.source), task.txn, task.queuedAt, len(item.Keys), nil)
			task.progress.secondariesObserved = true
		}
		complete, refs = append(complete, i), append(refs, task.txn)
	}
	if len(complete) == 0 {
		return results
	}
	completeCtx, completeCancel := context.WithTimeout(n.ctx, recoveryCompletionBudget)
	defer completeCancel()
	batch := len(complete) > 1
	rejected, err := proposeRecoveryComplete(completeCtx, current, target, term, refs, batch)
	for i, index := range complete {
		task := &tasks[index]
		failure := err
		if batch && rejected {
			_, failure = proposeRecoveryComplete(completeCtx, current, target, term, refs[i:i+1], false)
		}
		if failure != nil {
			results[index] = recoveryBatchResult{task.retryCompletion(failure), failure}
			continue
		}
		n.observeRecoveryCompletion(task)
	}
	return results
}

func proposeRecoveryComplete(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, term uint64, txns []*cluster.TxnRef, batch bool) (rejected bool, err error) {
	var command []byte
	if batch {
		command, err = mvcc.BatchRecoveryCompleteCommand(target, txns)
	} else {
		command, err = mvcc.RecoveryCompleteCommand(target, txns[0])
	}
	if err != nil {
		return retryableBatchOutcome(err), err
	}
	result, err := current.raft.ProposeIfTerm(ctx, term, command)
	if err != nil {
		return false, err
	}
	err = mvcc.CheckOutcome(result)
	return retryableBatchOutcome(err), err
}

type recoverySecondaryPart struct {
	entry *cluster.ResolveLocksEntry
	err   error
}

type recoveryDestination struct {
	route txnOwnerRoute
	parts []*recoverySecondaryPart
}

type secondaryResolutionBatch struct {
	keys  [][]byte
	route txnOwnerRoute
}

func (n *Node) planSecondaryResolution(ctx context.Context, keyspace string, keys [][]byte) secondaryResolutionBatch {
	physical := mvcc.PhysicalPosition(keyspace, keys[0])
	route, peer := n.txnRouteHint(physical)
	first := txnOwnerRoute{route: route, peer: peer}
	if route == nil {
		var err error
		route, err = n.lookupTxnRoute(ctx, physical)
		if err != nil {
			// No destination to batch: retry this suffix with the normal routing budget.
			return secondaryResolutionBatch{keys: keys}
		}
		first = txnOwnerRoute{route: route, fromCatalog: true}
	}
	batch, _ := recoveryRangeKeys(keyspace, route.Range, keys)
	return secondaryResolutionBatch{keys: batch, route: first}
}

func (n *Node) resolveSecondarySlice(ctx context.Context, txn *cluster.TxnRef, status *cluster.PrimaryStatus, batch secondaryResolutionBatch) error {
	for len(batch.keys) != 0 {
		if err := ctx.Err(); err != nil {
			return proposalError(err)
		}
		count, err := n.resolveSecondaryBatchVia(ctx, txn, batch.keys, status, batch.route)
		if err != nil {
			return err
		}
		if count <= 0 || count > len(batch.keys) {
			return rpcError(connect.CodeDataLoss, "secondary resolution returned an invalid key count")
		}
		batch.keys, batch.route = batch.keys[count:], txnOwnerRoute{}
	}
	return nil
}

func (n *Node) resolveRecoveryBatch(ctx context.Context, tasks []recoveryTask, items []*mvcc.RecoveryItem, results []recoveryBatchResult) {
	parts := make([][]*recoverySecondaryPart, len(tasks))
	var destinations []recoveryDestination
	for i, item := range items {
		if item == nil || results[i].err != nil || tasks[i].progress.resolved >= len(item.Keys) {
			continue
		}
		txn := tasks[i].txn
		for keys := item.Keys[tasks[i].progress.resolved:]; len(keys) != 0; {
			planned := n.planSecondaryResolution(ctx, txn.Keyspace, keys)
			part := &recoverySecondaryPart{entry: &cluster.ResolveLocksEntry{
				Transaction:         txn,
				Keys:                planned.keys,
				PushedPrimaryStatus: item.Status,
			}}
			parts[i] = append(parts[i], part)
			j := slices.IndexFunc(destinations, func(destination recoveryDestination) bool {
				return planned.route.route != nil && proto.Equal(destination.route.route.GetTarget(), planned.route.route.GetTarget())
			})
			if j < 0 {
				j = len(destinations)
				destinations = append(destinations, recoveryDestination{route: planned.route})
			}
			destinations[j].parts = append(destinations[j].parts, part)
			keys = keys[len(planned.keys):]
		}
	}
	if len(destinations) == 0 {
		return
	}
	indices := make(chan int, len(destinations))
	for i := range destinations {
		indices <- i
	}
	close(indices)
	var wg sync.WaitGroup
	for range min(recoveryDestinations, len(destinations)) {
		wg.Go(func() {
			for i := range indices {
				n.resolveRecoveryDestination(ctx, destinations[i])
			}
		})
	}
	wg.Wait()
	for i, list := range parts {
		for _, part := range list {
			if part.err != nil {
				results[i] = recoveryBatchResult{tasks[i].progress.resolved != 0, part.err}
				break
			}
			tasks[i].progress.resolved += len(part.entry.Keys)
		}
	}
}

func (n *Node) resolveRecoveryDestination(ctx context.Context, destination recoveryDestination) {
	for parts := destination.parts; len(parts) != 0; {
		if err := ctx.Err(); err != nil {
			for _, part := range parts {
				part.err = proposalError(err)
			}
			return
		}
		if destination.route.route == nil || len(parts) == 1 {
			part := parts[0]
			part.err = n.resolveSecondarySlice(ctx, part.entry.Transaction, part.entry.PushedPrimaryStatus, secondaryResolutionBatch{part.entry.Keys, destination.route})
			parts = parts[1:]
			continue
		}
		msg := &cluster.ResolveLocksRequest{Target: destination.route.route.Target}
		var keys int
		for _, part := range parts[:min(len(parts), mvcc.MaxTerminalBatch)] {
			keys += len(part.entry.Keys)
			if keys > mvcc.MaxOperations || slices.ContainsFunc(msg.Entries, func(entry *cluster.ResolveLocksEntry) bool {
				return proto.Equal(entry.Transaction, part.entry.Transaction)
			}) {
				break
			}
			msg.Entries = append(msg.Entries, part.entry)
			if proto.Size(msg) > mvcc.MaxCommandBytes {
				msg.Entries = msg.Entries[:len(msg.Entries)-1]
				break
			}
		}
		count := len(msg.Entries)
		if count <= 1 {
			part := parts[0]
			part.err = n.resolveSecondarySlice(ctx, part.entry.Transaction, part.entry.PushedPrimaryStatus, secondaryResolutionBatch{part.entry.Keys, destination.route})
			parts = parts[1:]
			continue
		}
		err := n.resolveRecoveryRPC(ctx, destination.route, msg.Entries)
		for _, part := range parts[:count] {
			part.err = err
			switch connect.CodeOf(err) {
			case connect.CodeAborted, connect.CodeResourceExhausted, connect.CodeUnimplemented:
				// Replan exact suffixes when a refresh divides this group
				// or the destination rejects a batch. Lost replies use the
				// existing bounded retry/scan policy instead.
				part.err = n.resolveSecondarySlice(ctx, part.entry.Transaction, part.entry.PushedPrimaryStatus, secondaryResolutionBatch{keys: part.entry.Keys})
			}
		}
		parts = parts[count:]
	}
}

func (n *Node) resolveRecoveryRPC(ctx context.Context, first txnOwnerRoute, entries []*cluster.ResolveLocksEntry) (err error) {
	txn := entries[0].Transaction
	start := n.terminalTrialStart()
	defer func() {
		n.traceTerminalRead(start, batchResolveOperation, "batch_resolve_turn", "", first.route.Target.ShardId, txn, len(entries), err)
	}()
	_, err = callTxnOwner(ctx, n, txnResolveLocks, txn.Keyspace, entries[0].Keys[0], first,
		func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (struct{}, error) {
			for _, entry := range entries {
				if owned, remaining := recoveryRangeKeys(entry.Transaction.Keyspace, route.Range, entry.Keys); len(owned) == 0 || len(remaining) != 0 {
					return struct{}{}, rpcError(connect.CodeAborted, "secondary batch crossed a refreshed range boundary")
				}
			}
			request := connect.NewRequest(&cluster.ResolveLocksRequest{Target: route.Target, Entries: entries})
			var err error
			if remote == nil {
				_, err = n.ResolveLocks(n.storeCaller(ctx), request)
			} else {
				_, err = remote.txn.ResolveLocks(ctx, request)
			}
			return struct{}{}, err
		})
	return err
}
