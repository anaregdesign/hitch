package kv

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

type prewriteBatch struct {
	keys     []transactionKey
	route    *cluster.ShardRoute
	manifest *cluster.PrimaryPrewrite
}

type prewriteWaveResult struct {
	minCommitTimestamp  uint64
	condition           *pb.ConditionFailed
	primaryPrepared     bool
	cleanupSecondaries  []prewriteBatch
	primaryFastRejected bool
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
	if limit <= 1 {
		primaryResult, err := h.prewriteShard(ctx, ref, keys, manifest, retry, nil)
		if err != nil || primaryResult.condition != nil {
			return prewriteWaveResult{
				condition:           primaryResult.condition,
				primaryFastRejected: primaryFirst && err != nil && effectFreeApplyError(err) && primaryResult.dispatched == 1,
			}, err
		}
		remaining := keys[primaryResult.count:]
		if len(remaining) == 0 {
			return prewriteWaveResult{minCommitTimestamp: primaryResult.minCommitTimestamp, primaryPrepared: true}, nil
		}
		secondaryResult, err := h.prewriteSubset(ctx, ref, prewriteBatch{keys: remaining}, primaryResult.retried)
		if err != nil || secondaryResult.condition != nil {
			return prewriteWaveResult{condition: secondaryResult.condition, primaryPrepared: true}, err
		}
		return prewriteWaveResult{
			minCommitTimestamp: max(primaryResult.minCommitTimestamp, secondaryResult.minCommitTimestamp),
			primaryPrepared:    true,
		}, nil
	}

	if primaryFirst {
		primaryResult, err := h.prewriteShard(ctx, ref, keys, manifest, retry, primaryRoute)
		if err != nil || primaryResult.condition != nil {
			return prewriteWaveResult{
				condition:           primaryResult.condition,
				primaryFastRejected: err != nil && effectFreeApplyError(err) && primaryResult.dispatched == 1,
			}, err
		}
		remaining := keys[primaryResult.count:]
		if len(remaining) == 0 {
			return prewriteWaveResult{minCommitTimestamp: primaryResult.minCommitTimestamp, primaryPrepared: true}, nil
		}
		var secBatches []prewriteBatch
		for rem := remaining; len(rem) != 0; {
			batch := h.nextPrewriteBatch(ctx, ref, rem, nil)
			secBatches = append(secBatches, batch)
			rem = rem[len(batch.keys):]
		}
		secWave, err := h.executePrewriteBatches(ctx, ref, secBatches, limit, primaryResult.retried, true)
		secWave.primaryPrepared = true
		if err != nil || secWave.condition != nil {
			return secWave, err
		}
		return prewriteWaveResult{
			minCommitTimestamp: max(primaryResult.minCommitTimestamp, secWave.minCommitTimestamp),
			primaryPrepared:    true,
		}, nil
	}

	first := h.nextPrewriteBatch(ctx, ref, keys, primaryRoute)
	first.manifest = manifest
	if len(first.keys) == len(keys) {
		result, err := h.prewriteSubset(ctx, ref, first, retry)
		return prewriteWaveResult{
			minCommitTimestamp: result.minCommitTimestamp,
			condition:          result.condition,
			primaryPrepared:    err == nil && result.condition == nil,
		}, err
	}
	batches := []prewriteBatch{first}
	for remaining := keys[len(first.keys):]; len(remaining) != 0; {
		batch := h.nextPrewriteBatch(ctx, ref, remaining, nil)
		batches = append(batches, batch)
		remaining = remaining[len(batch.keys):]
	}
	return h.executePrewriteBatches(ctx, ref, batches, limit, retry, false)
}

func (h *Coordinator) executePrewriteBatches(
	ctx context.Context,
	ref *cluster.TxnRef,
	batches []prewriteBatch,
	limit int,
	retry bool,
	primaryAlreadyPrepared bool,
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

	primaryPrepared := primaryAlreadyPrepared || (outcomes[0].completed && outcomes[0].err == nil && outcomes[0].result.condition == nil)
	var cleanupSecondaries []prewriteBatch
	startIdx := 1
	if primaryAlreadyPrepared {
		startIdx = 0
	}
	for i := startIdx; i < len(batches); i++ {
		if !outcomes[i].dispatched {
			continue
		}
		if outcomes[i].completed && outcomes[i].err != nil && effectFreeApplyError(outcomes[i].err) && outcomes[i].result.dispatched == 1 {
			continue
		}
		cleanupSecondaries = append(cleanupSecondaries, batches[i])
	}

	// All dispatched requests must return before the caller may commit or roll back.
	// Prefer a definite public outcome, with the batch order breaking ties.
	var minCommitTimestamp uint64
	var firstError, definiteError error
	allPrepared := true
	for _, item := range outcomes {
		if !item.completed {
			allPrepared = false
			continue
		}
		if item.result.condition != nil {
			return prewriteWaveResult{
				condition:          item.result.condition,
				primaryPrepared:    primaryPrepared,
				cleanupSecondaries: cleanupSecondaries,
			}, nil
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
		minCommitTimestamp = max(minCommitTimestamp, item.result.minCommitTimestamp)
	}
	if definiteError != nil {
		return prewriteWaveResult{primaryPrepared: primaryPrepared, cleanupSecondaries: cleanupSecondaries}, definiteError
	}
	if firstError != nil {
		return prewriteWaveResult{primaryPrepared: primaryPrepared, cleanupSecondaries: cleanupSecondaries}, firstError
	}
	if ctx.Err() != nil || !allPrepared {
		return prewriteWaveResult{primaryPrepared: primaryPrepared, cleanupSecondaries: cleanupSecondaries}, unavailable(ctx)
	}
	return prewriteWaveResult{minCommitTimestamp: minCommitTimestamp, primaryPrepared: true}, nil
}

func (h *Coordinator) nextPrewriteBatch(
	ctx context.Context,
	ref *cluster.TxnRef,
	keys []transactionKey,
	hint *cluster.ShardRoute,
) prewriteBatch {
	position := physicalPosition(ref.KeyspaceId, keys[0].logical)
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
	for count < len(keys) && contains(route.Range, physicalPosition(ref.KeyspaceId, keys[count].logical)) {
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
			result.retried = combined.retried
			return result, err
		}
		combined.minCommitTimestamp = max(combined.minCommitTimestamp, result.minCommitTimestamp)
		retry = result.retried
		batch.keys, batch.route = batch.keys[result.count:], nil
	}
	return combined, nil
}

func (h *Coordinator) resolveRolledBackSecondaries(ctx context.Context, ref *cluster.TxnRef, batches []prewriteBatch) {
	if ctx.Err() != nil {
		return
	}
	budget := 200 * time.Millisecond
	if deadline, ok := ctx.Deadline(); ok {
		if rem := time.Until(deadline); rem < 400*time.Millisecond {
			budget = min(50*time.Millisecond, max(time.Millisecond, rem/2))
		}
	}
	cleanCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	var workers sync.WaitGroup
	limit := max(1, min(h.parallelSecondaryPrewriteLimit, len(batches)))
	slots := make(chan struct{}, limit)
	for _, batch := range batches {
		participantKeys := make([][]byte, 0, len(batch.keys))
		for _, item := range batch.keys {
			if len(item.logical) != 0 {
				participantKeys = append(participantKeys, item.logical)
			}
		}
		if len(participantKeys) == 0 {
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-cleanCtx.Done():
			break
		}
		workers.Go(func() {
			defer func() { <-slots }()
			h.resolveBatchBestEffort(cleanCtx, ref, participantKeys, batch.route)
		})
	}
	workers.Wait()
}

func (h *Coordinator) resolveBatchBestEffort(ctx context.Context, ref *cluster.TxnRef, keys [][]byte, hint *cluster.ShardRoute) {
	for len(keys) != 0 && ctx.Err() == nil {
		position := physicalPosition(ref.KeyspaceId, keys[0])
		resolved := false
		var count int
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
			for count < len(keys) && contains(route.Range, physicalPosition(ref.KeyspaceId, keys[count])) {
				count++
			}
			req := &cluster.ResolveLocksRequest{
				Target:      route.Target,
				Transaction: ref,
				Keys:        keys[:count:count],
			}
			staleRoute := false
			for _, replica := range candidateReplicas(route) {
				store, err := h.routes.Replica(replica)
				if err != nil {
					continue
				}
				resolver, ok := store.(lockResolver)
				if !ok {
					return
				}
				hop, cancel := context.WithTimeout(ctx, replicaDeadline)
				_, err = resolver.ResolveLocks(hop, req)
				cancel()
				if err == nil {
					h.routes.ObserveLeaderHint(route, replica.ReplicaId)
					resolved = true
					break
				}
				if rejection := routeFailure(err); rejection != nil {
					h.routes.ObserveRouteHint(rejection.RouteHint)
					if rejection.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
						continue
					}
					staleRoute = true
				}
				break
			}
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
