package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

type transactionKey struct {
	logical  []byte
	check    *cluster.IndexedCheck
	mutation *pb.Mutation
}

type prewriteResult struct {
	count              int
	minCommitTimestamp uint64
	condition          *pb.ConditionFailed
	retried            bool
}

func (h *Coordinator) coordinateTwoPhaseApply(ctx context.Context, input *pb.ApplyRequest, retry bool) (*pb.ApplyResponse, error) {
	keys, err := applyKeys(input)
	if err != nil {
		return nil, err
	}
	ref, err := h.beginTwoPhase(ctx, input.KeyspaceId, keys[0])
	if err != nil {
		return nil, err
	}
	remainingKeys := transactionKeys(input, keys)
	manifest := &cluster.PrimaryPrewrite{ParticipantKeys: keys}
	// Record the full manifest with the primary shard's prewrite before
	// sending prewrites to the other shards.
	result, err := h.prewriteShard(ctx, ref, remainingKeys, manifest, retry, nil)
	if err != nil || result.condition != nil {
		return h.requestTwoPhaseRollback(ctx, input, ref, result.condition, err)
	}
	minCommitTimestamp := result.minCommitTimestamp
	remainingKeys = remainingKeys[result.count:]
	result, err = h.prewriteSecondaries(ctx, ref, remainingKeys, result.retried)
	if err != nil || result.condition != nil {
		return h.requestTwoPhaseRollback(ctx, input, ref, result.condition, err)
	}
	minCommitTimestamp = max(minCommitTimestamp, result.minCommitTimestamp)
	commitTimestamp, err := h.allocateCommitTimestamp(ctx, ref, minCommitTimestamp)
	if err != nil {
		return h.requestTwoPhaseRollback(ctx, input, ref, nil, nil)
	}
	decision := h.finishPrimary(ctx, ref, commitTimestamp)
	if terminalPrimaryDecision(decision) {
		return twoPhaseResult(input, ref, decision, nil, nil)
	}
	decision = h.primaryStatus(ctx, ref)
	if terminalPrimaryDecision(decision) {
		return twoPhaseResult(input, ref, decision, nil, nil)
	}
	// The primary shard orders rollback against any delayed commit and returns
	// the resulting terminal decision.
	return h.requestTwoPhaseRollback(ctx, input, ref, nil, nil)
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
	return transaction
}

func (h *Coordinator) recordPhase(phase string, start time.Time, outcome string, err error) {
	if h.observePhase != nil {
		h.observePhase(phase, time.Since(start), outcome, err)
	}
}

func (h *Coordinator) beginTwoPhase(ctx context.Context, keyspaceID uint32, primaryKey []byte) (_ *cluster.TxnRef, err error) {
	start := time.Now()
	defer func() { h.recordPhase("begin", start, "", err) }()
	primaryPhysicalKey := physicalPosition(keyspaceID, primaryKey)
	lookup := h.routes.Lookup
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := lookup(ctx, primaryPhysicalKey)
		lookup = h.routes.Refresh
		if err == nil && len(route.GetTarget().GetClusterIncarnation()) > 0 {
			incarnation := route.Target.ClusterIncarnation
			start, err := h.routes.AllocateTimestamp(ctx, incarnation)
			if err == nil && start != 0 && start < math.MaxUint64 {
				return &cluster.TxnRef{
					KeyspaceId: keyspaceID, PrimaryKey: primaryKey, StartTs: start,
					ClusterIncarnation: incarnation, CoordinatorId: h.coordinatorID,
				}, nil
			}
			if effectFreeApplyError(err) {
				return nil, err
			}
		}
		if pause(ctx, attempt) != nil {
			break
		}
	}
	return nil, unavailable(ctx)
}

func (h *Coordinator) prewriteShard(ctx context.Context, ref *cluster.TxnRef, remainingKeys []transactionKey,
	manifest *cluster.PrimaryPrewrite, retry bool, initial *cluster.ShardRoute,
) (result prewriteResult, err error) {
	start := time.Now()
	defer func() {
		phase := "prewrite_secondary"
		if manifest != nil {
			phase = "prewrite_primary"
		}
		outcome := ""
		if result.condition != nil {
			outcome = "condition_failed"
		}
		h.recordPhase(phase, start, outcome, err)
	}()
	physicalKey := physicalPosition(ref.KeyspaceId, remainingKeys[0].logical)
	lookup := h.routes.Lookup
	if initial != nil {
		lookup = func(context.Context, []byte) (*cluster.ShardRoute, error) { return initial, nil }
	}
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := lookup(ctx, physicalKey)
		lookup = h.routes.Refresh
		if err == nil && validTransactionRoute(route, physicalKey, ref) {
			count, set := writeSetForRoute(remainingKeys, route.Range, ref.KeyspaceId)
			request := &cluster.PrewriteRequest{
				Target: route.Target, Transaction: ref, WriteSet: set, Primary: manifest,
			}
			for _, replica := range candidateReplicas(route) {
				store, err := h.routes.Replica(replica)
				if err != nil {
					continue
				}
				hop, cancel := context.WithTimeout(ctx, replicaDeadline)
				response, err := store.Prewrite(withWorkloadAttempt(hop, retry), request)
				cancel()
				if err == nil {
					h.routes.ObserveLeaderHint(route, replica.ReplicaId)
					if minCommit := response.GetPrepared().GetMinCommitTs(); minCommit > ref.StartTs {
						return prewriteResult{count: count, minCommitTimestamp: minCommit, retried: retry}, nil
					}
					if condition := response.GetConditionFailed(); condition != nil && reportedCheck(set, condition.CheckIndex) {
						return prewriteResult{condition: condition}, nil
					}
					retry = true
					break
				}
				if rejection := routeFailure(err); rejection != nil {
					h.routes.ObserveRouteHint(rejection.RouteHint)
					if rejection.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
						continue
					}
					break
				}
				if effectFreeApplyError(err) {
					return prewriteResult{}, err
				}
				// Repeating the same logical prewrite is safe after an
				// ambiguous attempt. A new route may split the write set.
				retry = true
			}
		}
		if pause(ctx, attempt) != nil {
			break
		}
	}
	return prewriteResult{}, unavailable(ctx)
}

func validTransactionRoute(route *cluster.ShardRoute, physicalKey []byte, ref *cluster.TxnRef) bool {
	return route.GetRange() != nil && contains(route.Range, physicalKey) &&
		bytes.Equal(route.GetTarget().GetClusterIncarnation(), ref.ClusterIncarnation)
}

func writeSetForRoute(remainingKeys []transactionKey, bounds *cluster.PhysicalKeyRange, keyspace uint32) (int, *cluster.TxnWriteSet) {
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
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		ts, err := h.routes.AllocateTimestamp(ctx, ref.ClusterIncarnation)
		if err == nil && ts > ref.StartTs && ts >= minCommitTimestamp {
			return ts, nil
		}
		if pause(ctx, attempt) != nil {
			break
		}
	}
	return 0, unavailable(ctx)
}

func (h *Coordinator) requestTwoPhaseRollback(ctx context.Context, input *pb.ApplyRequest, ref *cluster.TxnRef,
	condition *pb.ConditionFailed, failure error,
) (*pb.ApplyResponse, error) {
	decision := h.finishPrimary(ctx, ref, 0)
	if !terminalPrimaryDecision(decision) {
		decision = h.primaryStatus(ctx, ref)
	}
	return twoPhaseResult(input, ref, decision, condition, failure)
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

func (h *Coordinator) finishPrimary(ctx context.Context, ref *cluster.TxnRef, commitTimestamp uint64) (result *cluster.PrimaryStatus) {
	start := time.Now()
	defer func() {
		phase := "commit_primary"
		if commitTimestamp == 0 {
			phase = "rollback_primary"
		}
		h.recordPhase(phase, start, phasePrimaryOutcome(result), nil)
	}()
	return h.contactPrimary(ctx, ref, h.cachedPrimaryFinishRoute, func(ctx context.Context, store Replica, target *cluster.ShardTarget) (*cluster.PrimaryStatus, error) {
		request := &cluster.FinishPrimaryRequest{Target: target, Transaction: ref}
		if commitTimestamp == 0 {
			request.Decision = &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
				Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR,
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
	physicalKey := physicalPosition(ref.KeyspaceId, ref.PrimaryKey)
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; {
		cached := useCached
		useCached = false
		lookup := h.routes.Refresh
		if cached {
			lookup = h.routes.Lookup
		}
		route, err := lookup(ctx, physicalKey)
		chargeAttempt := !cached || err != nil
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
		if pause(ctx, attempt) != nil {
			break
		}
		attempt++
	}
	return nil
}
