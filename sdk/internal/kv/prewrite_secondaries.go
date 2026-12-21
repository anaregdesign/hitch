package kv

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

const (
	maxQueuedResolveEntries = 4096
	maxBatchResolveEntries  = 64
	asyncResolveHopTimeout  = 250 * time.Millisecond
)

type prewriteBatch struct {
	keys     []transactionKey
	route    *cluster.ShardRoute
	manifest *cluster.PrimaryPrewrite
}

type prewriteWaveResult struct {
	minCommitTimestamp  uint64
	condition           *pb.ConditionFailed
	secondaries         []prewriteBatch
	primaryFastRejected bool
}

// FinishPrimary resolves one logical key, even when its Prewrite prepared a
// whole shard. Retain the rest of every dispatched batch across route changes.
func (w *prewriteWaveResult) addSecondaries(batch prewriteBatch) {
	if batch.manifest != nil {
		batch.keys = batch.keys[1:]
		batch.manifest = nil
	}
	if len(batch.keys) != 0 {
		w.secondaries = append(w.secondaries, batch)
	}
}

type queuedResolve struct {
	*cluster.ResolveLocksEntry
	done chan struct{}
}

type shardResolveQueue struct {
	route   *cluster.ShardRoute
	entries []queuedResolve
	running bool
}

type lockResolver interface {
	ResolveLocks(context.Context, *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error)
}

func (h *Coordinator) prewriteWave(
	ctx context.Context,
	ref *cluster.TxnRef,
	keys []transactionKey,
	manifest *cluster.PrimaryPrewrite,
	primaryRoute *cluster.ShardRoute,
	retry bool,
) (prewriteWaveResult, error) {
	return h.prewriteWaveMode(ctx, ref, keys, manifest, primaryRoute, retry, false)
}

func (h *Coordinator) prewriteWaveMode(
	ctx context.Context,
	ref *cluster.TxnRef,
	keys []transactionKey,
	manifest *cluster.PrimaryPrewrite,
	primaryRoute *cluster.ShardRoute,
	retry bool,
	primaryFirst bool,
) (prewriteWaveResult, error) {
	limit := h.parallelSecondaryPrewriteLimit
	first := h.nextPrewriteBatch(ctx, ref, keys, primaryRoute)
	first.manifest = manifest
	remaining := keys[len(first.keys):]
	var wave prewriteWaveResult
	var batches []prewriteBatch
	if limit <= 1 || primaryFirst || len(remaining) == 0 {
		result, err := h.prewriteSubset(ctx, ref, first, retry)
		// Only a single definitive rejection excludes an earlier dispatch
		// that prepared part of this batch before a split or lost reply.
		if !result.rejected {
			wave.addSecondaries(first)
		}
		wave.minCommitTimestamp = result.minCommitTimestamp
		wave.condition = result.condition
		wave.primaryFastRejected = primaryFirst && result.rejected
		if err != nil || wave.condition != nil || len(remaining) == 0 {
			return wave, err
		}
		retry = result.retried
		if limit <= 1 {
			batch := prewriteBatch{keys: remaining}
			wave.addSecondaries(batch)
			result, err := h.prewriteSubset(ctx, ref, batch, retry)
			wave.minCommitTimestamp = max(wave.minCommitTimestamp, result.minCommitTimestamp)
			wave.condition = result.condition
			return wave, err
		}
	} else {
		batches = append(batches, first)
	}
	for len(remaining) != 0 {
		batch := h.nextPrewriteBatch(ctx, ref, remaining, nil)
		batches = append(batches, batch)
		remaining = remaining[len(batch.keys):]
	}
	return h.executePrewriteBatches(ctx, ref, batches, limit, retry, wave)
}

func (h *Coordinator) executePrewriteBatches(
	ctx context.Context,
	ref *cluster.TxnRef,
	batches []prewriteBatch,
	limit int,
	retry bool,
	wave prewriteWaveResult,
) (prewriteWaveResult, error) {
	type outcome struct {
		result     prewriteResult
		err        error
		completed  bool
		dispatched bool
	}
	outcomes := make([]outcome, len(batches))
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	slots := make(chan struct{}, min(limit, len(batches)))
	var workers sync.WaitGroup
launch:
	for i, batch := range batches {
		select {
		case slots <- struct{}{}:
		case <-workCtx.Done():
			break launch
		}
		if workCtx.Err() != nil {
			<-slots
			break
		}
		outcomes[i].dispatched = true
		workers.Go(func() {
			defer func() { <-slots }()
			result, err := h.prewriteSubset(workCtx, ref, batch, retry)
			// A canceled sibling is not the reason we stopped. The caller's
			// deadline or cancellation, if any, is handled separately below.
			if errors.Is(err, context.Canceled) && workCtx.Err() == context.Canceled && ctx.Err() == nil {
				return
			}
			outcomes[i].result = result
			outcomes[i].err = err
			outcomes[i].completed = true
			if err != nil || result.condition != nil {
				cancel()
			}
		})
	}
	workers.Wait()

	for i := range batches {
		if !outcomes[i].dispatched {
			continue
		}
		if outcomes[i].completed && outcomes[i].result.rejected {
			continue
		}
		wave.addSecondaries(batches[i])
	}

	// All dispatched requests must return before the caller may commit or roll back.
	// Prefer a definite public outcome, with the batch order breaking ties.
	var firstError, definiteError error
	allPrepared := true
	for _, item := range outcomes {
		if !item.completed {
			allPrepared = false
			continue
		}
		if item.result.condition != nil {
			wave.condition = item.result.condition
			return wave, nil
		}
		if item.err != nil {
			allPrepared = false
			if firstError == nil {
				firstError = item.err
			}
			if definiteError == nil && effectFreeApplyError(item.err) {
				definiteError = item.err
			}
			continue
		}
		wave.minCommitTimestamp = max(wave.minCommitTimestamp, item.result.minCommitTimestamp)
	}
	if definiteError != nil {
		return wave, definiteError
	}
	if firstError != nil {
		return wave, firstError
	}
	if ctx.Err() != nil || !allPrepared {
		return wave, unavailable(ctx)
	}
	return wave, nil
}

func (h *Coordinator) nextPrewriteBatch(
	ctx context.Context,
	ref *cluster.TxnRef,
	keys []transactionKey,
	hint *cluster.ShardRoute,
) prewriteBatch {
	position := physicalPosition(ref.Keyspace, keys[0].logical)
	route := hint
	var err error
	if route == nil || !validTransactionRoute(route, position, ref) {
		route, err = h.routes.Lookup(ctx, position)
	}
	if err != nil || !validTransactionRoute(route, position, ref) {
		route, err = h.routes.Refresh(ctx, position)
	}
	if err != nil || !validTransactionRoute(route, position, ref) {
		// Let the normal prewrite retry policy resolve the unplanned suffix.
		return prewriteBatch{keys: keys}
	}
	count := 1
	for count < len(keys) && contains(route.Range, physicalPosition(ref.Keyspace, keys[count].logical)) {
		count++
	}
	return prewriteBatch{keys: keys[:count:count], route: route}
}

func (h *Coordinator) prewriteSubset(ctx context.Context, ref *cluster.TxnRef, batch prewriteBatch, retry bool) (prewriteResult, error) {
	var combined prewriteResult
	for len(batch.keys) != 0 {
		manifest := batch.manifest
		if manifest != nil && !bytes.Equal(batch.keys[0].logical, ref.PrimaryKey) {
			manifest = nil
		}
		result, err := h.prewriteShard(ctx, ref, batch.keys, manifest, retry, batch.route)
		combined.dispatched += result.dispatched
		combined.retried = combined.retried || result.retried
		if err != nil || result.condition != nil {
			result.dispatched = combined.dispatched
			result.rejected = result.rejected && combined.dispatched == 1
			result.retried = combined.retried
			return result, err
		}
		combined.minCommitTimestamp = max(combined.minCommitTimestamp, result.minCommitTimestamp)
		retry = result.retried
		batch.keys, batch.route = batch.keys[result.count:], nil
	}
	return combined, nil
}

func extractLogicalKeys(items []transactionKey) [][]byte {
	keys := make([][]byte, 0, len(items))
	for _, item := range items {
		if len(item.logical) != 0 {
			keys = append(keys, bytes.Clone(item.logical))
		}
	}
	return keys
}

// A terminal result is authoritative regardless of cleanup. Give a healthy
// push time to finish before an immediate 1PC sees the old intent. Share one
// budget across all shards and leave time to deliver the decision. On timeout
// the queue can finish independently and the Store can recover the manifest.
func (h *Coordinator) resolveSecondaries(ctx context.Context, ref *cluster.TxnRef, decision *cluster.PrimaryStatus, batches []prewriteBatch) {
	if len(batches) == 0 || (decision.GetRolledBack() == nil && decision.GetCommitted().GetCommitTs() <= ref.StartTs) {
		return
	}
	budget := 200 * time.Millisecond
	if deadline, ok := ctx.Deadline(); ok {
		if rem := time.Until(deadline); rem < 400*time.Millisecond {
			budget = min(50*time.Millisecond, rem/2)
		}
	}
	cleanCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if decision.GetRolledBack() != nil {
		h.resolveRolledBackSecondaries(cleanCtx, ref, decision, batches)
		return
	}

	// A push can outlive Apply. Detach the identity and logical keys from
	// caller-owned request buffers before handing them to a worker.
	ref = proto.CloneOf(ref)
	pending := make([]<-chan struct{}, 0, len(batches))
	for _, batch := range batches {
		for len(batch.keys) > 0 {
			part := h.nextPrewriteBatch(cleanCtx, ref, batch.keys, batch.route)
			if part.route == nil {
				break
			}
			done := h.enqueueShardResolve(part.route, &cluster.ResolveLocksEntry{
				Transaction:         ref,
				Keys:                extractLogicalKeys(part.keys),
				PushedPrimaryStatus: decision,
			})
			if done != nil {
				pending = append(pending, done)
			}
			batch.keys, batch.route = batch.keys[len(part.keys):], nil
		}
	}
	for _, done := range pending {
		select {
		case <-done:
		case <-cleanCtx.Done():
			return
		}
	}
}

func newerRouteTarget(candidate, existing *cluster.ShardRoute) bool {
	if existing == nil {
		return true
	}
	ct, et := candidate.GetTarget(), existing.GetTarget()
	if ct.GetRangeEpoch() != et.GetRangeEpoch() {
		return ct.GetRangeEpoch() > et.GetRangeEpoch()
	}
	return ct.GetMembershipVersion() >= et.GetMembershipVersion()
}

func (h *Coordinator) enqueueShardResolve(route *cluster.ShardRoute, entry *cluster.ResolveLocksEntry) <-chan struct{} {
	shardID := route.GetTarget().GetShardId()
	if shardID == 0 || entry == nil {
		return nil
	}
	h.pushMu.Lock()
	defer h.pushMu.Unlock()
	if h.pushClosed || h.pushQueues == nil || h.pushCtx == nil {
		return nil
	}
	q := h.pushQueues[shardID]
	if q == nil {
		q = &shardResolveQueue{route: route}
		h.pushQueues[shardID] = q
	} else if newerRouteTarget(route, q.route) {
		q.route = route
	}
	if len(q.entries) >= maxQueuedResolveEntries {
		return nil
	}
	done := make(chan struct{})
	q.entries = append(q.entries, queuedResolve{entry, done})
	if !q.running {
		q.running = true
		h.pushWG.Add(1)
		go h.runShardResolveQueue(h.pushCtx, shardID, q)
	}
	return done
}

func (h *Coordinator) runShardResolveQueue(ctx context.Context, shardID uint64, q *shardResolveQueue) {
	defer h.pushWG.Done()
	type txnAddr struct {
		keyspace string
		primary  string
		startTs  uint64
	}
	for {
		h.pushMu.Lock()
		if ctx.Err() != nil || len(q.entries) == 0 {
			for _, pending := range q.entries {
				close(pending.done)
			}
			q.entries = nil
			q.running = false
			delete(h.pushQueues, shardID)
			h.pushMu.Unlock()
			return
		}
		limit := min(maxBatchResolveEntries, len(q.entries))
		seen := make(map[txnAddr]bool, limit)
		totalKeys := 0
		n := 0
		for n < limit {
			entry := q.entries[n]
			addr := txnAddr{
				keyspace: entry.GetTransaction().GetKeyspace(),
				primary:  string(entry.GetTransaction().GetPrimaryKey()),
				startTs:  entry.GetTransaction().GetStartTs(),
			}
			keys := len(entry.GetKeys())
			if n > 0 && (seen[addr] || totalKeys+keys > maxOperations) {
				break
			}
			seen[addr] = true
			totalKeys += keys
			n++
		}
		pending := q.entries[:n:n]
		batch := make([]*cluster.ResolveLocksEntry, n)
		for i, item := range pending {
			batch[i] = item.ResolveLocksEntry
		}
		q.entries = q.entries[n:]
		route := q.route
		h.pushMu.Unlock()

		h.flushShardResolveBatch(ctx, route, batch)
		for _, item := range pending {
			close(item.done)
		}
		clear(pending)
	}
}

// A queued route can retain a stale leader even after a successful Prewrite
// through another replica. An exact terminal push is safe to repeat after a
// transport failure. Regroup keys only after a routing rejection.
func (h *Coordinator) pushResolution(ctx context.Context, route *cluster.ShardRoute, req *cluster.ResolveLocksRequest, calls *StoreRPCSeries) (resolved, staleRoute bool) {
	for _, replica := range candidateReplicas(route) {
		if ctx.Err() != nil {
			break
		}
		store, err := h.routes.Replica(replica)
		if err != nil {
			continue
		}
		resolver, ok := store.(lockResolver)
		if !ok {
			return false, false
		}
		hop, cancel := context.WithTimeout(ctx, asyncResolveHopTimeout)
		_, err = resolver.ResolveLocks(calls.Next(hop), req)
		cancel()
		if err == nil {
			h.routes.ObserveLeaderHint(route, replica.ReplicaId)
			return true, false
		}
		if rejection := routeFailure(err); rejection != nil {
			h.routes.ObserveRouteHint(rejection.RouteHint)
			if rejection.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
				continue
			}
			return false, true
		}
		if f := failureOf(err); f != nil && f.Code != CodeUnavailable && f.Code != CodeDeadlineExceeded {
			break
		}
	}
	return false, false
}

func (h *Coordinator) flushShardResolveBatch(ctx context.Context, route *cluster.ShardRoute, entries []*cluster.ResolveLocksEntry) {
	if ctx.Err() != nil || route == nil || len(entries) == 0 {
		return
	}
	req := &cluster.ResolveLocksRequest{Target: route.Target, Entries: entries}
	var calls StoreRPCSeries
	_, staleRoute := h.pushResolution(ctx, route, req, &calls)
	if !staleRoute || ctx.Err() != nil {
		return
	}
	fallbackCtx, cancel := context.WithTimeout(ctx, asyncResolveHopTimeout)
	defer cancel()
	for _, entry := range entries {
		if fallbackCtx.Err() != nil {
			return
		}
		h.resolveBatchBestEffort(fallbackCtx, entry.Transaction, entry.PushedPrimaryStatus, entry.Keys, nil)
	}
}

func (h *Coordinator) resolveRolledBackSecondaries(cleanCtx context.Context, ref *cluster.TxnRef, decision *cluster.PrimaryStatus, batches []prewriteBatch) {
	var workers sync.WaitGroup
	limit := max(1, min(h.parallelSecondaryPrewriteLimit, len(batches)))
	slots := make(chan struct{}, limit)
launch:
	for _, batch := range batches {
		participantKeys := extractLogicalKeys(batch.keys)
		if len(participantKeys) == 0 {
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-cleanCtx.Done():
			break launch
		}
		workers.Go(func() {
			defer func() { <-slots }()
			h.resolveBatchBestEffort(cleanCtx, ref, decision, participantKeys, batch.route)
		})
	}
	workers.Wait()
}

func (h *Coordinator) resolveBatchBestEffort(ctx context.Context, ref *cluster.TxnRef, pushed *cluster.PrimaryStatus, keys [][]byte, hint *cluster.ShardRoute) {
	for len(keys) != 0 && ctx.Err() == nil {
		position := physicalPosition(ref.Keyspace, keys[0])
		resolved := false
		var count int
		var calls StoreRPCSeries
		for refresh := 0; refresh < 2 && ctx.Err() == nil; refresh++ {
			route := hint
			hint = nil
			var err error
			if refresh > 0 {
				route, err = h.routes.Refresh(ctx, position)
			} else if route == nil || !validTransactionRoute(route, position, ref) {
				route, err = h.routes.Lookup(ctx, position)
			}
			if err != nil || !validTransactionRoute(route, position, ref) {
				continue
			}
			count = 1
			for count < len(keys) && contains(route.Range, physicalPosition(ref.Keyspace, keys[count])) {
				count++
			}
			req := &cluster.ResolveLocksRequest{
				Target: route.Target,
				Entries: []*cluster.ResolveLocksEntry{{
					Transaction:         ref,
					Keys:                keys[:count:count],
					PushedPrimaryStatus: pushed,
				}},
			}
			var staleRoute bool
			resolved, staleRoute = h.pushResolution(ctx, route, req, &calls)
			if resolved || !staleRoute {
				break
			}
		}
		if !resolved {
			return
		}
		keys = keys[count:]
	}
}
