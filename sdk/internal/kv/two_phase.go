package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func electionRetryAllowed(ctx context.Context, initialBudget, minRemaining time.Duration) bool {
	deadline, ok := ctx.Deadline()
	return ok && initialBudget >= 500*time.Millisecond && time.Until(deadline) >= minRemaining
}

func fallbackLeaderlessRoute(route *cluster.ShardRoute) *cluster.ShardRoute {
	if route == nil {
		return nil
	}
	cloned := proto.CloneOf(route)
	cloned.LeaderReplicaId = 0
	return cloned
}

type transactionKey struct {
	logical  []byte
	check    *cluster.IndexedCheck
	mutation *pb.Mutation
}

type prewriteResult struct {
	receipt            *cluster.SecondaryReceipt
	decision           *cluster.PrimaryStatus
	count              int
	minCommitTimestamp uint64
	condition          *pb.ConditionFailed
	retried            bool
	dispatched         int
}

func (h *Coordinator) coordinateTwoPhaseApply(ctx context.Context, input *pb.ApplyRequest, retry bool) (*pb.ApplyResponse, error) {
	return h.coordinateTwoPhaseApplyMode(ctx, input, retry, false)
}

func (h *Coordinator) coordinateTwoPhaseApplyMode(ctx context.Context, input *pb.ApplyRequest, retry, primaryFirst bool) (*pb.ApplyResponse, error) {
	resp, _, err := h.coordinateTwoPhaseAttempt(ctx, input, retry, primaryFirst)
	return resp, err
}

func (h *Coordinator) coordinateTwoPhaseAttempt(ctx context.Context, input *pb.ApplyRequest, retry, primaryFirst bool) (*pb.ApplyResponse, bool, error) {
	keys, err := applyKeys(input)
	if err != nil {
		return nil, false, err
	}
	contended, releaseKeys := h.recentConflicts.beginKeys(input.Keyspace, keys, time.Now())
	defer releaseKeys()
	if contended {
		primaryFirst = true
	}
	var initialBudget time.Duration
	prewriteCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		initialBudget = time.Until(deadline)
		if initialBudget >= 600*time.Millisecond {
			reserve := min(480*time.Millisecond, initialBudget*3/10)
			var cancelPrewrite context.CancelFunc
			prewriteCtx, cancelPrewrite = context.WithDeadline(ctx, deadline.Add(-reserve))
			defer cancelPrewrite()
		}
	}
	electionWait := initialBudget >= time.Second
	remainingKeys := transactionKeys(input, keys)
	manifest := &cluster.PrimaryPrewrite{ParticipantKeys: keys}
	if !primaryFirst && len(input.OperationId) == 0 && len(keys) == 2 {
		if ref, primary, secondary, err := h.beginCachedPair(prewriteCtx, input.Keyspace, remainingKeys); err != nil {
			return nil, false, err
		} else if ref != nil {
			return h.combinedAttempt(ctx, prewriteCtx, input, ref, remainingKeys, manifest, primary, secondary, retry, electionWait, ref.StartTs+1)
		}
	}
	var prefetchWG sync.WaitGroup
	if inspector, ok := h.routes.(routeCacheInspector); ok && len(keys) > 1 {
		prefetchWG.Go(func() {
			h.prefetchSecondaryRoutes(prewriteCtx, inspector, input.Keyspace, keys)
		})
	}
	var ref *cluster.TxnRef
	var primaryRoute *cluster.ShardRoute
	if len(input.OperationId) > 0 {
		primaryRoute, err = h.resolvePartitionRoute(prewriteCtx, physicalPosition(input.Keyspace, keys[0]), false)
		if err == nil {
			ref, err = h.operationRef(input, keys[0], primaryRoute.Target.ClusterIncarnation)
		}
	} else {
		ref, primaryRoute, err = h.beginTwoPhase(prewriteCtx, input.Keyspace, keys[0])
	}
	prefetchWG.Wait()
	if err != nil {
		return nil, false, err
	}
	if !primaryFirst && h.recentConflicts.isContended(input.Keyspace, keys, time.Now()) {
		primaryFirst = true
	}
	if !primaryFirst {
		if secondary := h.combinedRoute(ref, primaryRoute, remainingKeys); secondary != nil {
			return h.combinedAttempt(ctx, prewriteCtx, input, ref, remainingKeys, manifest, primaryRoute, secondary, retry, electionWait, 0)
		}
	}
	wave, err := h.prewriteWaveMode(prewriteCtx, ref, remainingKeys, manifest, primaryRoute, retry, primaryFirst)
	if err != nil || wave.condition != nil {
		if err != nil && retryableTwoPhaseConflict(err) {
			h.recentConflicts.mark(input.Keyspace, keys, time.Now())
		}
		if wave.primaryFastRejected && len(input.OperationId) == 0 {
			return nil, false, err
		}
		resp, rolledBack, rbErr := h.requestTwoPhaseRollbackWithBudget(ctx, input, ref, wave.condition, err, wave.cleanupSecondaries, electionWait)
		canRetryFailover := rolledBack && rbErr != nil && wave.condition == nil && !effectFreeApplyError(err)
		return resp, canRetryFailover, rbErr
	}
	commitTimestamp, err := h.allocateCommitTimestamp(ctx, ref, wave.minCommitTimestamp)
	if err != nil {
		resp, rolledBack, rbErr := h.requestTwoPhaseRollbackWithBudget(ctx, input, ref, nil, err, wave.preparedSecondaries, electionWait)
		canRetryFailover := rolledBack && rbErr != nil && !effectFreeApplyError(err)
		return resp, canRetryFailover, rbErr
	}
	decision := h.finishPrimary(ctx, ref, commitTimestamp)
	if terminalPrimaryDecision(decision) {
		if decision.GetCommitted().GetCommitTs() > ref.StartTs {
			h.enqueueCommittedSecondaries(ref, decision, wave.preparedSecondaries)
		} else if decision.GetRolledBack() != nil && len(wave.preparedSecondaries) != 0 {
			h.resolveRolledBackSecondaries(ctx, ref, decision, wave.preparedSecondaries)
		}
		resp, err := twoPhaseResult(input, ref, decision, nil, nil)
		return resp, decision.GetRolledBack() != nil && err != nil, err
	}
	decision = h.primaryStatus(ctx, ref)
	if terminalPrimaryDecision(decision) {
		if decision.GetCommitted().GetCommitTs() > ref.StartTs {
			h.enqueueCommittedSecondaries(ref, decision, wave.preparedSecondaries)
		} else if decision.GetRolledBack() != nil && len(wave.preparedSecondaries) != 0 {
			h.resolveRolledBackSecondaries(ctx, ref, decision, wave.preparedSecondaries)
		}
		resp, err := twoPhaseResult(input, ref, decision, nil, nil)
		return resp, decision.GetRolledBack() != nil && err != nil, err
	}
	if deadline, ok := ctx.Deadline(); ok && electionWait {
		for decision == nil && time.Until(deadline) >= 150*time.Millisecond {
			if pause(ctx, 2) != nil {
				break
			}
			decision = h.finishPrimary(ctx, ref, commitTimestamp)
			if decision == nil && time.Until(deadline) >= 100*time.Millisecond {
				decision = h.primaryStatus(ctx, ref)
			}
		}
		if terminalPrimaryDecision(decision) {
			if decision.GetCommitted().GetCommitTs() > ref.StartTs {
				h.enqueueCommittedSecondaries(ref, decision, wave.preparedSecondaries)
			} else if decision.GetRolledBack() != nil && len(wave.preparedSecondaries) != 0 {
				h.resolveRolledBackSecondaries(ctx, ref, decision, wave.preparedSecondaries)
			}
			resp, err := twoPhaseResult(input, ref, decision, nil, nil)
			return resp, decision.GetRolledBack() != nil && err != nil, err
		}
	}
	// The primary shard orders rollback against any delayed commit and returns
	// the resulting terminal decision.
	resp, rolledBack, rbErr := h.requestTwoPhaseRollbackWithBudget(ctx, input, ref, nil, nil, wave.preparedSecondaries, electionWait)
	return resp, rolledBack && rbErr != nil, rbErr
}

func transactionKeys(request *pb.ApplyRequest, keys [][]byte) []transactionKey {
	transaction := make([]transactionKey, len(keys))
	positions := make(map[string]int, len(keys))
	for i, key := range keys {
		transaction[i].logical = key
		positions[string(key)] = i
	}
	for i, check := range request.Checks {
		transaction[positions[string(check.Key)]].check = &cluster.IndexedCheck{RequestIndex: uint32(i), Check: check}
	}
	for _, mutation := range request.Mutations {
		transaction[positions[string(mutation.Key)]].mutation = mutation
	}
	for ordinal, pub := range request.Publications {
		item := &transaction[positions[string(pub.Key)]]
		if len(item.mutation.Publications) == 0 {
			item.mutation = proto.CloneOf(item.mutation)
		}
		local := proto.CloneOf(pub)
		local.Ordinal = uint32(ordinal)
		item.mutation.Publications = append(item.mutation.Publications, local)
	}
	return transaction
}

func (h *Coordinator) recordPhase(phase string, start time.Time, outcome string, err error) {
	if h.observePhase != nil {
		h.observePhase(phase, time.Since(start), outcome, err)
	}
}

func (h *Coordinator) prefetchSecondaryRoutes(ctx context.Context, inspector routeCacheInspector, keyspace string, keys [][]byte) {
	primaryCached, ok := inspector.PeekCachedRoute(physicalPosition(keyspace, keys[0]))
	if !ok || primaryCached.GetRange() == nil {
		return
	}
	i := 1
	for i < len(keys) && contains(primaryCached.Range, physicalPosition(keyspace, keys[i])) {
		i++
	}
	for i < len(keys) && ctx.Err() == nil {
		pos := physicalPosition(keyspace, keys[i])
		var route *cluster.ShardRoute
		if cached, hit := inspector.PeekCachedRoute(pos); hit && cached.GetRange() != nil {
			route = cached
		} else {
			fetched, err := h.routes.Lookup(ctx, pos)
			if err != nil || fetched.GetRange() == nil {
				return
			}
			route = fetched
		}
		i++
		for i < len(keys) && contains(route.Range, physicalPosition(keyspace, keys[i])) {
			i++
		}
	}
}

func (h *Coordinator) beginTwoPhase(ctx context.Context, keyspace string, primaryKey []byte) (_ *cluster.TxnRef, _ *cluster.ShardRoute, err error) {
	start := time.Now()
	defer func() { h.recordPhase("begin", start, "", err) }()
	primaryPhysicalKey := physicalPosition(keyspace, primaryKey)
	var initialBudget time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		initialBudget = time.Until(deadline)
	}
	lookup := h.routes.Lookup
	var lastRoute *cluster.ShardRoute
	for attempt := 0; ctx.Err() == nil; attempt++ {
		if attempt == 0 && lastRoute == nil {
			if inspector, ok := h.routes.(routeCacheInspector); ok && !inspector.HasCachedRoute(primaryPhysicalKey) {
				var (
					route    *cluster.ShardRoute
					routeErr error
					allocTS  uint64
					allocInc []byte
					allocErr error
					wg       sync.WaitGroup
				)
				wg.Go(func() {
					route, routeErr = lookup(ctx, primaryPhysicalKey)
				})
				wg.Go(func() {
					allocTS, allocInc, allocErr = inspector.AllocateTimestampWithIncarnation(ctx, nil, 0)
				})
				wg.Wait()
				lookup = h.routes.Refresh
				if routeErr != nil && effectFreeApplyError(routeErr) {
					return nil, nil, routeErr
				}
				if routeErr == nil && len(route.GetTarget().GetClusterIncarnation()) > 0 {
					lastRoute = route
					incarnation := route.Target.ClusterIncarnation
					if allocErr == nil && allocTS != 0 && allocTS < math.MaxUint64 && bytes.Equal(allocInc, incarnation) {
						return &cluster.TxnRef{
							Keyspace: keyspace, PrimaryKey: primaryKey, StartTs: allocTS,
							ClusterIncarnation: incarnation, CoordinatorId: h.coordinatorID,
						}, route, nil
					}
					if effectFreeApplyError(allocErr) {
						return nil, nil, allocErr
					}
				}
				if attempt+1 >= maxAttempts && !electionRetryAllowed(ctx, initialBudget, 150*time.Millisecond) {
					break
				}
				if pause(ctx, min(attempt, 2)) != nil {
					break
				}
				continue
			}
		}
		route := lastRoute
		var routeErr error
		if route == nil {
			route, routeErr = lookup(ctx, primaryPhysicalKey)
			lookup = h.routes.Refresh
			if routeErr != nil && effectFreeApplyError(routeErr) {
				return nil, nil, routeErr
			}
			if routeErr == nil && len(route.GetTarget().GetClusterIncarnation()) > 0 {
				lastRoute = route
			}
		}
		if route != nil && len(route.GetTarget().GetClusterIncarnation()) > 0 {
			incarnation := route.Target.ClusterIncarnation
			start, allocErr := h.routes.AllocateTimestamp(ctx, incarnation)
			if allocErr == nil && start != 0 && start < math.MaxUint64 {
				if attempt > 0 {
					route = fallbackLeaderlessRoute(route)
				}
				return &cluster.TxnRef{
					Keyspace: keyspace, PrimaryKey: primaryKey, StartTs: start,
					ClusterIncarnation: incarnation, CoordinatorId: h.coordinatorID,
				}, route, nil
			}
			if effectFreeApplyError(allocErr) {
				return nil, nil, allocErr
			}
		}
		if attempt+1 >= maxAttempts && !electionRetryAllowed(ctx, initialBudget, 150*time.Millisecond) {
			break
		}
		if pause(ctx, min(attempt, 2)) != nil {
			break
		}
	}
	return nil, nil, unavailable(ctx)
}

func (h *Coordinator) prewriteShard(ctx context.Context, ref *cluster.TxnRef, remainingKeys []transactionKey,
	manifest *cluster.PrimaryPrewrite, retry bool, initial *cluster.ShardRoute,
) (prewriteResult, error) {
	return h.prewriteParticipant(ctx, ref, remainingKeys, manifest, retry, initial, nil)
}

func (h *Coordinator) prewriteParticipant(ctx context.Context, ref *cluster.TxnRef, remainingKeys []transactionKey,
	manifest *cluster.PrimaryPrewrite, retry bool, initial *cluster.ShardRoute, primaryDigest []byte,
) (result prewriteResult, err error) {
	start := time.Now()
	defer func() {
		phase := "prewrite_secondary"
		if manifest.GetCombined() != nil {
			phase = "combined_primary"
		} else if manifest != nil {
			phase = "prewrite_primary"
		}
		outcome := ""
		if result.condition != nil {
			outcome = "condition_failed"
		}
		h.recordPhase(phase, start, outcome, err)
	}()
	physicalKey := physicalPosition(ref.Keyspace, remainingKeys[0].logical)
	lookup := h.routes.Lookup
	if initial != nil {
		lookup = func(context.Context, []byte) (*cluster.ShardRoute, error) { return initial, nil }
	}
	var initialBudget time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		initialBudget = time.Until(deadline)
	}
	var dispatched int
	var lastValidRoute *cluster.ShardRoute
	for attempt := 0; ctx.Err() == nil; attempt++ {
		sawTransient := false
		route, err := lookup(ctx, physicalKey)
		lookup = h.routes.Refresh
		if err != nil {
			if effectFreeApplyError(err) {
				return prewriteResult{retried: retry, dispatched: dispatched}, err
			}
			sawTransient = true
			if lastValidRoute != nil {
				route, err = fallbackLeaderlessRoute(lastValidRoute), nil
			}
		} else if validTransactionRoute(route, physicalKey, ref) {
			lastValidRoute = route
		}
		if err == nil && validTransactionRoute(route, physicalKey, ref) {
			count, set := writeSetForRoute(remainingKeys, route.Range, ref.Keyspace)
			request := &cluster.PrewriteRequest{
				Target: route.Target, Transaction: ref, WriteSet: set, Primary: manifest, PrimaryPutDigest: primaryDigest,
			}
			for _, replica := range candidateReplicas(route) {
				store, err := h.routes.Replica(replica)
				if err != nil {
					continue
				}
				dispatched++
				hopTimeout := replicaDeadline
				if attempt == 0 && initialBudget > 0 && initialBudget <= 2*time.Second {
					hopTimeout = min(replicaDeadline, max(550*time.Millisecond, initialBudget/2))
				}
				hop, cancel := context.WithTimeout(ctx, hopTimeout)
				response, err := store.Prewrite(withWorkloadAttempt(hop, retry), request)
				cancel()
				if err == nil {
					h.routes.ObserveLeaderHint(route, replica.ReplicaId)
					if combined := manifest.GetCombined(); combined != nil {
						d := response.GetDecision()
						if d.GetCommitted().GetCommitTs() != combined.CommitTs && d.GetRolledBack() == nil {
							return prewriteResult{}, status(CodeInternal, "missing combined primary decision")
						}
						return prewriteResult{count: count, decision: d, retried: retry, dispatched: dispatched}, nil
					}
					if minCommit := response.GetPrepared().GetMinCommitTs(); minCommit > ref.StartTs {
						r, err := secondaryReceipt(request, response.GetPrepared())
						if err != nil {
							return prewriteResult{}, err
						}
						return prewriteResult{count: count, minCommitTimestamp: minCommit, retried: retry, dispatched: dispatched, receipt: r}, nil
					}
					if condition := response.GetConditionFailed(); condition != nil && reportedCheck(set, condition.CheckIndex) {
						return prewriteResult{condition: condition, dispatched: dispatched}, nil
					}
					retry = true
					break
				}
				if rejection := routeFailure(err); rejection != nil {
					h.routes.ObserveRouteHint(rejection.RouteHint)
					sawTransient = true
					if rejection.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
						continue
					}
					break
				}
				if effectFreeApplyError(err) {
					return prewriteResult{retried: retry, dispatched: dispatched}, err
				}
				// Repeating the same logical prewrite is safe after an
				// ambiguous attempt. A new route may split the write set.
				retry = true
			}
		}
		if attempt+1 >= maxAttempts {
			if !sawTransient || !electionRetryAllowed(ctx, initialBudget, 150*time.Millisecond) {
				break
			}
		}
		if pause(ctx, min(attempt, 2)) != nil {
			break
		}
	}
	return prewriteResult{retried: retry, dispatched: dispatched}, unavailable(ctx)
}

func validTransactionRoute(route *cluster.ShardRoute, physicalKey []byte, ref *cluster.TxnRef) bool {
	return route.GetRange() != nil && contains(route.Range, physicalKey) &&
		bytes.Equal(route.GetTarget().GetClusterIncarnation(), ref.ClusterIncarnation)
}

func writeSetForRoute(remainingKeys []transactionKey, bounds *cluster.PhysicalKeyRange, keyspace string) (int, *cluster.TxnWriteSet) {
	set := new(cluster.TxnWriteSet)
	for i, operation := range remainingKeys {
		if !contains(bounds, physicalPosition(keyspace, operation.logical)) {
			return i, set
		}
		if operation.check != nil {
			set.Checks = append(set.Checks, operation.check)
		}
		if operation.mutation != nil {
			set.Mutations = append(set.Mutations, operation.mutation)
		}
	}
	return len(remainingKeys), set
}

func reportedCheck(set *cluster.TxnWriteSet, index uint32) bool {
	for _, check := range set.Checks {
		if check.RequestIndex == index {
			return true
		}
	}
	return false
}

func (h *Coordinator) allocateCommitTimestamp(ctx context.Context, ref *cluster.TxnRef, minCommitTimestamp uint64) (_ uint64, err error) {
	start := time.Now()
	defer func() { h.recordPhase("allocate_commit_ts", start, "", err) }()
	var initialBudget time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		initialBudget = time.Until(deadline)
	}
	minAfterTs := ref.StartTs
	if minCommitTimestamp > 0 && minCommitTimestamp-1 > minAfterTs {
		minAfterTs = minCommitTimestamp - 1
	}
	causal, hasCausal := h.routes.(causalTimestampAllocator)
	for attempt := 0; ctx.Err() == nil; attempt++ {
		var ts uint64
		if hasCausal {
			ts, err = causal.AllocateTimestampAfter(ctx, ref.ClusterIncarnation, minAfterTs)
		} else {
			ts, err = h.routes.AllocateTimestamp(ctx, ref.ClusterIncarnation)
		}
		if err == nil && ts > ref.StartTs && ts >= minCommitTimestamp {
			return ts, nil
		}
		if effectFreeApplyError(err) {
			return 0, err
		}
		if attempt+1 >= maxAttempts && !electionRetryAllowed(ctx, initialBudget, 120*time.Millisecond) {
			break
		}
		if pause(ctx, min(attempt, 2)) != nil {
			break
		}
	}
	return 0, unavailable(ctx)
}

func (h *Coordinator) requestTwoPhaseRollback(ctx context.Context, input *pb.ApplyRequest, ref *cluster.TxnRef,
	condition *pb.ConditionFailed, failure error, cleanupSecondaries []prewriteBatch,
) (*pb.ApplyResponse, bool, error) {
	return h.requestTwoPhaseRollbackWithBudget(ctx, input, ref, condition, failure, cleanupSecondaries, false)
}

func (h *Coordinator) requestTwoPhaseRollbackWithBudget(ctx context.Context, input *pb.ApplyRequest, ref *cluster.TxnRef,
	condition *pb.ConditionFailed, failure error, cleanupSecondaries []prewriteBatch, electionWait bool,
) (*pb.ApplyResponse, bool, error) {
	decision := h.finishWithCondition(ctx, ref, 0, h.cachedPrimaryFinishRoute, condition)
	if !terminalPrimaryDecision(decision) {
		decision = h.primaryStatus(ctx, ref)
	}
	if deadline, ok := ctx.Deadline(); ok && electionWait {
		for decision == nil && time.Until(deadline) >= 120*time.Millisecond {
			if pause(ctx, 2) != nil {
				break
			}
			decision = h.finishWithCondition(ctx, ref, 0, h.cachedPrimaryFinishRoute, condition)
			if decision == nil && time.Until(deadline) >= 80*time.Millisecond {
				decision = h.primaryStatus(ctx, ref)
			}
		}
	}
	rolledBack := decision.GetRolledBack() != nil
	if rolledBack && len(cleanupSecondaries) != 0 {
		h.resolveRolledBackSecondaries(ctx, ref, decision, cleanupSecondaries)
	} else if decision.GetCommitted().GetCommitTs() > ref.StartTs && len(cleanupSecondaries) != 0 {
		h.enqueueCommittedSecondaries(ref, decision, cleanupSecondaries)
	}
	resp, err := twoPhaseResult(input, ref, decision, condition, failure)
	return resp, rolledBack, err
}

func terminalPrimaryDecision(result *cluster.PrimaryStatus) bool {
	return result.GetCommitted() != nil || result.GetRolledBack() != nil
}

func twoPhaseResult(input *pb.ApplyRequest, ref *cluster.TxnRef, result *cluster.PrimaryStatus,
	condition *pb.ConditionFailed, failure error,
) (*pb.ApplyResponse, error) {
	if ts := result.GetCommitted().GetCommitTs(); ts > ref.StartTs {
		var revision []byte
		for _, mutation := range input.Mutations {
			if _, put := mutation.Operation.(*pb.Mutation_PutValue); put {
				revision = binary.BigEndian.AppendUint64(bytes.Clone(ref.ClusterIncarnation), ts)
				break
			}
		}
		return &pb.ApplyResponse{Result: &pb.ApplyResponse_Applied{Applied: &pb.Applied{Revision: revision}}}, nil
	}
	if result.GetRolledBack() != nil {
		if saved := result.GetRolledBack().GetConditionFailed(); saved != nil {
			condition = saved
		} else if len(ref.OperationId) > 0 {
			condition = nil
		}
		switch {
		case condition != nil:
			return &pb.ApplyResponse{Result: &pb.ApplyResponse_ConditionFailed{ConditionFailed: condition}}, nil
		case failure != nil && effectFreeApplyError(failure):
			return nil, failure
		default:
			return nil, status(CodeAborted, "distributed Apply was durably rolled back")
		}
	}
	return nil, detail(CodeUnavailable, pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT, "Apply outcome is unknown")
}

func (h *Coordinator) finishPrimary(ctx context.Context, ref *cluster.TxnRef, commitTimestamp uint64) *cluster.PrimaryStatus {
	return h.finishPrimaryWithRoute(ctx, ref, commitTimestamp, h.cachedPrimaryFinishRoute)
}

func (h *Coordinator) finishPrimaryWithRoute(ctx context.Context, ref *cluster.TxnRef, commitTimestamp uint64, useCached bool) (result *cluster.PrimaryStatus) {
	return h.finishWithCondition(ctx, ref, commitTimestamp, useCached, nil)
}

func (h *Coordinator) finishWithCondition(ctx context.Context, ref *cluster.TxnRef, commitTimestamp uint64, useCached bool, condition *pb.ConditionFailed) (result *cluster.PrimaryStatus) {
	start := time.Now()
	defer func() {
		phase := "commit_primary"
		if commitTimestamp == 0 {
			phase = "rollback_primary"
		}
		h.recordPhase(phase, start, phasePrimaryOutcome(result), nil)
	}()
	return h.contactPrimary(ctx, ref, useCached, func(ctx context.Context, store Replica, target *cluster.ShardTarget) (*cluster.PrimaryStatus, error) {
		request := &cluster.FinishPrimaryRequest{Target: target, Transaction: ref}
		if commitTimestamp == 0 {
			request.Decision = &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
				Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR, ConditionFailed: condition,
			}}
		} else {
			request.Decision = &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTimestamp}}
		}
		response, err := store.FinishPrimary(ctx, request)
		if err != nil {
			return nil, err
		}
		return response.GetStatus(), nil
	})
}

func (h *Coordinator) primaryStatus(ctx context.Context, ref *cluster.TxnRef) (result *cluster.PrimaryStatus) {
	start := time.Now()
	defer func() { h.recordPhase("primary_status", start, phasePrimaryOutcome(result), nil) }()
	return h.contactPrimary(ctx, ref, false, func(ctx context.Context, store Replica, target *cluster.ShardTarget) (*cluster.PrimaryStatus, error) {
		response, err := store.GetPrimaryStatus(ctx, &cluster.GetPrimaryStatusRequest{Target: target, Transaction: ref})
		if err != nil {
			return nil, err
		}
		return response.GetStatus(), nil
	})
}

func phasePrimaryOutcome(result *cluster.PrimaryStatus) string {
	switch {
	case result.GetCommitted() != nil:
		return "committed"
	case result.GetRolledBack() != nil:
		return "rolled_back"
	case result.GetPending() != nil:
		return "pending"
	default:
		return "unknown"
	}
}

func (h *Coordinator) contactPrimary(ctx context.Context, ref *cluster.TxnRef, useCached bool, invoke func(
	context.Context, Replica, *cluster.ShardTarget,
) (*cluster.PrimaryStatus, error)) *cluster.PrimaryStatus {
	physicalKey := physicalPosition(ref.Keyspace, ref.PrimaryKey)
	var initialBudget time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		initialBudget = time.Until(deadline)
	}
	var lastValidRoute *cluster.ShardRoute
	for attempt := 0; ctx.Err() == nil; {
		sawTransient := false
		cached := useCached
		useCached = false
		lookup := h.routes.Refresh
		if cached {
			lookup = h.routes.Lookup
		}
		route, err := lookup(ctx, physicalKey)
		chargeAttempt := !cached || err != nil
		if err != nil {
			sawTransient = true
			if !cached && lastValidRoute != nil && attempt >= maxAttempts-1 && electionRetryAllowed(ctx, initialBudget, 100*time.Millisecond) {
				route, err = fallbackLeaderlessRoute(lastValidRoute), nil
			}
		} else if validTransactionRoute(route, physicalKey, ref) {
			lastValidRoute = route
		}
		if err == nil && validTransactionRoute(route, physicalKey, ref) {
			for _, replica := range candidateReplicas(route) {
				store, err := h.routes.Replica(replica)
				if err != nil {
					continue
				}
				hop, cancel := context.WithTimeout(ctx, replicaDeadline)
				result, err := invoke(hop, store, route.Target)
				cancel()
				if err == nil {
					h.routes.ObserveLeaderHint(route, replica.ReplicaId)
					return result
				}
				if rejection := routeFailure(err); rejection != nil {
					h.routes.ObserveRouteHint(rejection.RouteHint)
					sawTransient = true
					if rejection.Reason != cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
						break
					}
				} else if cached {
					chargeAttempt = true
					break
				}
			}
		}
		// A stale cache entry does not reduce the fresh-route retry budget.
		if !chargeAttempt {
			continue
		}
		if attempt+1 >= maxAttempts && (!sawTransient || !electionRetryAllowed(ctx, initialBudget, 100*time.Millisecond)) {
			break
		}
		if pause(ctx, min(attempt, 2)) != nil {
			break
		}
		attempt++
	}
	return nil
}
