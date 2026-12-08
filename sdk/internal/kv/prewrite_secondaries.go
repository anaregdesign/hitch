package kv

import (
	"context"
	"errors"
	"sync"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

type secondaryBatch struct {
	keys  []transactionKey
	route *cluster.ShardRoute
}

func (h *Coordinator) prewriteSecondaries(ctx context.Context, ref *cluster.TxnRef, keys []transactionKey, retry bool) (prewriteResult, error) {
	limit := h.parallelSecondaryPrewriteLimit
	if limit <= 1 || len(keys) <= 1 {
		return h.prewriteSubset(ctx, ref, secondaryBatch{keys: keys}, retry)
	}
	first := h.nextSecondaryBatch(ctx, ref, keys)
	if len(first.keys) == len(keys) {
		return h.prewriteSubset(ctx, ref, first, retry)
	}
	batches := []secondaryBatch{first}
	for keys = keys[len(first.keys):]; len(keys) != 0; {
		batch := h.nextSecondaryBatch(ctx, ref, keys)
		batches = append(batches, batch)
		keys = keys[len(batch.keys):]
	}

	type outcome struct {
		result prewriteResult
		err    error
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
		workers.Go(func() {
			defer func() { <-slots }()
			result, err := h.prewriteSubset(workCtx, ref, batch, retry)
			// A canceled sibling is not the reason we stopped. The caller's
			// deadline or cancellation, if any, is handled separately below.
			if errors.Is(err, context.Canceled) && workCtx.Err() == context.Canceled && ctx.Err() == nil {
				return
			}
			outcomes[i] = outcome{result, err}
			if err != nil || result.condition != nil {
				cancel()
			}
		})
	}
	workers.Wait()

	// All dispatched requests must return before the caller may roll back.
	// Prefer a definite public outcome, with the batch order breaking ties.
	var combined prewriteResult
	var firstError, definiteError error
	for _, outcome := range outcomes {
		if outcome.result.condition != nil {
			return outcome.result, nil
		}
		if outcome.err != nil {
			if firstError == nil {
				firstError = outcome.err
			}
			if definiteError == nil && effectFreeApplyError(outcome.err) {
				definiteError = outcome.err
			}
		}
		combined.minCommitTimestamp = max(combined.minCommitTimestamp, outcome.result.minCommitTimestamp)
	}
	if definiteError != nil {
		return prewriteResult{}, definiteError
	}
	if firstError != nil {
		return prewriteResult{}, firstError
	}
	if ctx.Err() != nil {
		return prewriteResult{}, unavailable(ctx)
	}
	return combined, nil
}

func (h *Coordinator) nextSecondaryBatch(ctx context.Context, ref *cluster.TxnRef, keys []transactionKey) secondaryBatch {
	position := physicalPosition(ref.KeyspaceId, keys[0].logical)
	route, err := h.routes.Lookup(ctx, position)
	if err != nil || !validTransactionRoute(route, position, ref) {
		route, err = h.routes.Refresh(ctx, position)
	}
	if err != nil || !validTransactionRoute(route, position, ref) {
		// Let the normal prewrite retry policy resolve the unplanned suffix.
		return secondaryBatch{keys: keys}
	}
	count := 1
	for count < len(keys) && contains(route.Range, physicalPosition(ref.KeyspaceId, keys[count].logical)) {
		count++
	}
	return secondaryBatch{keys: keys[:count:count], route: route}
}

func (h *Coordinator) prewriteSubset(ctx context.Context, ref *cluster.TxnRef, batch secondaryBatch, retry bool) (prewriteResult, error) {
	var combined prewriteResult
	for len(batch.keys) != 0 {
		result, err := h.prewriteShard(ctx, ref, batch.keys, nil, retry, batch.route)
		if err != nil || result.condition != nil {
			return result, err
		}
		combined.minCommitTimestamp = max(combined.minCommitTimestamp, result.minCommitTimestamp)
		retry = result.retried
		batch.keys, batch.route = batch.keys[result.count:], nil
	}
	return combined, nil
}
