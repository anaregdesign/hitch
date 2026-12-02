package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/routing"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

type transactionKey struct {
	logical  []byte
	check    *cluster.IndexedCheck
	mutation *pb.Mutation
}

type preparation struct {
	count     int
	minimum   uint64
	condition *pb.ConditionFailed
}

func (h *Handler) distributedApply(ctx context.Context, input *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	keys, err := applyKeys(input)
	if err != nil {
		return nil, err
	}
	ref, err := h.beginDistributed(ctx, input.KeyspaceId, keys[0])
	if err != nil {
		return nil, err
	}
	pending := transactionKeys(input, keys)
	manifest := &cluster.PrimaryPrewrite{ParticipantKeys: keys}
	// Record the full manifest alongside the primary shard's writes before
	// preparing any other shard.
	result, err := h.prepare(ctx, ref, pending, manifest)
	if err != nil || result.condition != nil {
		return h.abortDistributed(ctx, input, ref, result.condition, err)
	}
	minimum := result.minimum
	pending = pending[result.count:]
	for len(pending) > 0 {
		result, err = h.prepare(ctx, ref, pending, nil)
		if err != nil || result.condition != nil {
			return h.abortDistributed(ctx, input, ref, result.condition, err)
		}
		minimum = max(minimum, result.minimum)
		pending = pending[result.count:]
	}
	commitTimestamp, err := h.commitTimestamp(ctx, ref, minimum)
	if err != nil {
		return h.abortDistributed(ctx, input, ref, nil, nil)
	}
	decision := h.finishDistributed(ctx, ref, commitTimestamp)
	if terminal(decision) {
		return distributedResult(input, ref, decision, nil, nil)
	}
	decision = h.primaryStatus(ctx, ref)
	if terminal(decision) {
		return distributedResult(input, ref, decision, nil, nil)
	}
	// The primary orders this rollback against any delayed commit and
	// returns the terminal decision that won.
	return h.abortDistributed(ctx, input, ref, nil, nil)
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

func (h *Handler) recordPhase(phase string, start time.Time, outcome string, err error) {
	if h.observePhase != nil {
		h.observePhase(phase, time.Since(start), outcome, err)
	}
}

func (h *Handler) beginDistributed(ctx context.Context, keyspace uint32, primary []byte) (_ *cluster.TxnRef, err error) {
	start := time.Now()
	defer func() { h.recordPhase("begin", start, "", err) }()
	address := physical(keyspace, primary)
	lookup := h.routes.Lookup
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := lookup(ctx, address)
		lookup = h.routes.Refresh
		if err == nil && len(route.GetTarget().GetClusterIncarnation()) > 0 {
			incarnation := route.Target.ClusterIncarnation
			start, err := h.routes.AllocateTimestamp(ctx, incarnation)
			if err == nil && start != 0 && start < math.MaxUint64 {
				return &cluster.TxnRef{
					KeyspaceId: keyspace, PrimaryKey: primary, StartTs: start,
					ClusterIncarnation: incarnation, CoordinatorId: h.coordinator,
				}, nil
			}
		}
		if pause(ctx, attempt) != nil {
			break
		}
	}
	return nil, unavailable(ctx)
}

func (h *Handler) prepare(ctx context.Context, ref *cluster.TxnRef, pending []transactionKey, manifest *cluster.PrimaryPrewrite) (result preparation, err error) {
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
	address := physical(ref.KeyspaceId, pending[0].logical)
	lookup := h.routes.Lookup
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := lookup(ctx, address)
		lookup = h.routes.Refresh
		if err == nil && validTransactionRoute(route, address, ref) {
			count, set := writeSetForRoute(pending, route.Range, ref.KeyspaceId)
			request := &cluster.PrewriteRequest{
				Target: route.Target, Transaction: ref, WriteSet: set, Primary: manifest,
			}
			for _, replica := range routing.Candidates(route) {
				client, err := h.routes.Transactions(replica)
				if err != nil {
					continue
				}
				hop, cancel := context.WithTimeout(ctx, replicaDeadline)
				response, err := client.Prewrite(hop, connect.NewRequest(request))
				cancel()
				if err == nil {
					h.routes.ObserveLeader(route, replica.ReplicaId)
					if minCommit := response.Msg.GetPrepared().GetMinCommitTs(); minCommit > ref.StartTs {
						return preparation{count: count, minimum: minCommit}, nil
					}
					if condition := response.Msg.GetConditionFailed(); condition != nil && reportedCheck(set, condition.CheckIndex) {
						return preparation{condition: condition}, nil
					}
					break
				}
				if rejection := routeFailure(err); rejection != nil {
					h.routes.ObserveHint(rejection.RouteHint)
					if rejection.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
						continue
					}
					break
				}
				if effectFreeApplyError(err) {
					return preparation{}, err
				}
				// Repeating the same logical prewrite is safe after an
				// ambiguous attempt. A new route may split the write set.
			}
		}
		if pause(ctx, attempt) != nil {
			break
		}
	}
	return preparation{}, unavailable(ctx)
}

func validTransactionRoute(route *cluster.ShardRoute, address []byte, ref *cluster.TxnRef) bool {
	return route.GetRange() != nil && contains(route.Range, address) &&
		bytes.Equal(route.GetTarget().GetClusterIncarnation(), ref.ClusterIncarnation)
}

func writeSetForRoute(pending []transactionKey, bounds *cluster.PhysicalKeyRange, keyspace uint32) (int, *cluster.TxnWriteSet) {
	set := new(cluster.TxnWriteSet)
	for i, operation := range pending {
		if !contains(bounds, physical(keyspace, operation.logical)) {
			return i, set
		}
		if operation.check != nil {
			set.Checks = append(set.Checks, operation.check)
		}
		if operation.mutation != nil {
			set.Mutations = append(set.Mutations, operation.mutation)
		}
	}
	return len(pending), set
}

func reportedCheck(set *cluster.TxnWriteSet, index uint32) bool {
	for _, check := range set.Checks {
		if check.RequestIndex == index {
			return true
		}
	}
	return false
}

func (h *Handler) commitTimestamp(ctx context.Context, ref *cluster.TxnRef, minimum uint64) (_ uint64, err error) {
	start := time.Now()
	defer func() { h.recordPhase("allocate_commit_ts", start, "", err) }()
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		ts, err := h.routes.AllocateTimestamp(ctx, ref.ClusterIncarnation)
		if err == nil && ts > ref.StartTs && ts >= minimum {
			return ts, nil
		}
		if pause(ctx, attempt) != nil {
			break
		}
	}
	return 0, unavailable(ctx)
}

func (h *Handler) abortDistributed(ctx context.Context, input *pb.ApplyRequest, ref *cluster.TxnRef,
	condition *pb.ConditionFailed, failure error,
) (*pb.ApplyResponse, error) {
	decision := h.finishDistributed(ctx, ref, 0)
	if !terminal(decision) {
		decision = h.primaryStatus(ctx, ref)
	}
	return distributedResult(input, ref, decision, condition, failure)
}

func terminal(result *cluster.PrimaryStatus) bool {
	return result.GetCommitted() != nil || result.GetRolledBack() != nil
}

func distributedResult(input *pb.ApplyRequest, ref *cluster.TxnRef, result *cluster.PrimaryStatus,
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
			return nil, status(connect.CodeAborted, "distributed Apply was durably rolled back")
		}
	}
	return nil, detail(connect.CodeUnavailable, pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT, "Apply outcome is unknown")
}

func (h *Handler) finishDistributed(ctx context.Context, ref *cluster.TxnRef, commitTimestamp uint64) (result *cluster.PrimaryStatus) {
	start := time.Now()
	defer func() {
		phase := "commit_primary"
		if commitTimestamp == 0 {
			phase = "rollback_primary"
		}
		h.recordPhase(phase, start, phasePrimaryOutcome(result), nil)
	}()
	return h.contactPrimary(ctx, ref, func(ctx context.Context, client clusterv1connect.TransactionServiceClient, target *cluster.ShardTarget) (*cluster.PrimaryStatus, error) {
		request := &cluster.FinishPrimaryRequest{Target: target, Transaction: ref}
		if commitTimestamp == 0 {
			request.Decision = &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
				Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR,
			}}
		} else {
			request.Decision = &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTimestamp}}
		}
		response, err := client.FinishPrimary(ctx, connect.NewRequest(request))
		if err != nil {
			return nil, err
		}
		return response.Msg.GetStatus(), nil
	})
}

func (h *Handler) primaryStatus(ctx context.Context, ref *cluster.TxnRef) (result *cluster.PrimaryStatus) {
	start := time.Now()
	defer func() { h.recordPhase("primary_status", start, phasePrimaryOutcome(result), nil) }()
	return h.contactPrimary(ctx, ref, func(ctx context.Context, client clusterv1connect.TransactionServiceClient, target *cluster.ShardTarget) (*cluster.PrimaryStatus, error) {
		response, err := client.GetPrimaryStatus(ctx, connect.NewRequest(&cluster.GetPrimaryStatusRequest{Target: target, Transaction: ref}))
		if err != nil {
			return nil, err
		}
		return response.Msg.GetStatus(), nil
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

func (h *Handler) contactPrimary(ctx context.Context, ref *cluster.TxnRef, invoke func(
	context.Context, clusterv1connect.TransactionServiceClient, *cluster.ShardTarget,
) (*cluster.PrimaryStatus, error)) *cluster.PrimaryStatus {
	address := physical(ref.KeyspaceId, ref.PrimaryKey)
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := h.routes.Refresh(ctx, address)
		if err == nil && validTransactionRoute(route, address, ref) {
			for _, replica := range routing.Candidates(route) {
				client, err := h.routes.Transactions(replica)
				if err != nil {
					continue
				}
				hop, cancel := context.WithTimeout(ctx, replicaDeadline)
				result, err := invoke(hop, client, route.Target)
				cancel()
				if err == nil {
					h.routes.ObserveLeader(route, replica.ReplicaId)
					return result
				}
				if rejection := routeFailure(err); rejection != nil {
					h.routes.ObserveHint(rejection.RouteHint)
					if rejection.Reason != cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
						break
					}
				}
			}
		}
		if pause(ctx, attempt) != nil {
			break
		}
	}
	return nil
}
