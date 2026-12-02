package kv

import (
	"bytes"
	"context"
	"slices"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/routing"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func (h *Handler) Apply(ctx context.Context, req *connect.Request[pb.ApplyRequest]) (response *connect.Response[pb.ApplyResponse], err error) {
	mode := ""
	if h.observeApply != nil {
		start := time.Now()
		defer func() {
			var result *pb.ApplyResponse
			if response != nil {
				result = response.Msg
			}
			h.observeApply(mode, time.Since(start), result, err)
		}()
	}
	ctx, cancel := context.WithTimeout(ctx, callDeadline)
	defer cancel()
	input := req.Msg
	if err := validateRequest(input.GetKeyspaceId(), input); err != nil {
		return nil, err
	}
	keys, err := applyKeys(input)
	if err != nil {
		return nil, err
	}
	primaryPhysicalKey := physicalPosition(input.KeyspaceId, keys[0])
	lookup := h.routes.Lookup
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := lookup(ctx, primaryPhysicalKey)
		lookup = h.routes.Refresh
		if err != nil {
			if pause(ctx, attempt) != nil {
				break
			}
			continue
		}
		if !contains(route.Range, physicalPosition(input.KeyspaceId, keys[len(keys)-1])) {
			mode = "2pc"
			if h.applyTwoPhase == nil {
				return nil, status(connect.CodeUnavailable, "distributed transaction coordination is unavailable")
			}
			result, err := h.applyTwoPhase(ctx, input)
			if err != nil {
				return nil, err
			}
			return connect.NewResponse(result), nil
		}
		mode = "1pc"
		incarnation := route.Target.ClusterIncarnation
		start, commit, err := h.routes.AllocateOnePhaseTimestamps(ctx, incarnation)
		if err != nil {
			continue
		}
		ref := &cluster.TxnRef{
			KeyspaceId: input.KeyspaceId, StartTs: start, PrimaryKey: keys[0],
			ClusterIncarnation: incarnation, CoordinatorId: h.coordinatorID,
		}
		result, retryWithNewAttempt, err := h.applyOnePhase(ctx, route, keys, &cluster.ApplyRequest{
			Transaction: ref, Request: input, ProposedCommitTs: commit,
		})
		if retryWithNewAttempt {
			continue
		}
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(result), nil
	}
	return nil, unavailable(ctx)
}

// applyOnePhase keeps the transaction identity when it refreshes the shard route.
// A retry from this method means the transaction attempt cannot publish mutations.
func (h *Handler) applyOnePhase(ctx context.Context, route *cluster.ShardRoute, keys [][]byte, request *cluster.ApplyRequest) (*pb.ApplyResponse, bool, error) {
	ref := request.Transaction
	primaryPhysicalKey := physicalPosition(ref.KeyspaceId, keys[0])
	lastPhysicalKey := physicalPosition(ref.KeyspaceId, keys[len(keys)-1])
	for refresh := 0; refresh < maxAttempts && ctx.Err() == nil; refresh++ {
		if refresh != 0 {
			var err error
			route, err = h.routes.Refresh(ctx, primaryPhysicalKey)
			if err != nil {
				continue
			}
			if !bytes.Equal(route.Target.ClusterIncarnation, ref.ClusterIncarnation) || !contains(route.Range, lastPhysicalKey) {
				return nil, true, nil
			}
		}
		request.Target = route.Target
		for _, replica := range routing.CandidateReplicas(route) {
			client, err := h.routes.StoreKVClient(replica)
			if err != nil {
				continue
			}
			hop, cancel := context.WithTimeout(ctx, replicaDeadline)
			resp, err := client.Apply(hop, connect.NewRequest(request))
			cancel()
			if err == nil {
				h.routes.ObserveLeaderHint(route, replica.ReplicaId)
				if result := resp.Msg.GetResponse(); result != nil && result.Result != nil {
					return result, false, nil
				}
				if resp.Msg.GetRetry() != nil {
					return nil, true, nil
				}
				return h.resolveOnePhaseOutcome(ctx, primaryPhysicalKey, ref)
			}
			if failure := routeFailure(err); failure != nil {
				h.routes.ObserveRouteHint(failure.RouteHint)
				if failure.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
					continue
				}
				break
			}
			if effectFreeApplyError(err) {
				return nil, false, err
			}
			return h.resolveOnePhaseOutcome(ctx, primaryPhysicalKey, ref)
		}
		if pause(ctx, refresh) != nil {
			break
		}
	}
	return nil, false, unavailable(ctx)
}

func effectFreeApplyError(err error) bool {
	if !connect.IsWireError(err) {
		return false
	}
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument, connect.CodeResourceExhausted:
		return true
	case connect.CodeAborted:
		return publicReason(err) == pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT
	default:
		return false
	}
}

func (h *Handler) resolveOnePhaseOutcome(ctx context.Context, primaryPhysicalKey []byte, ref *cluster.TxnRef) (*pb.ApplyResponse, bool, error) {
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := h.routes.Refresh(ctx, primaryPhysicalKey)
		if err != nil {
			continue
		}
		if !bytes.Equal(route.Target.ClusterIncarnation, ref.ClusterIncarnation) {
			break
		}
		for _, replica := range routing.CandidateReplicas(route) {
			client, err := h.routes.TransactionClient(replica)
			if err != nil {
				continue
			}
			hop, cancel := context.WithTimeout(ctx, replicaDeadline)
			resp, err := client.GetPrimaryStatus(hop, connect.NewRequest(&cluster.GetPrimaryStatusRequest{
				Target: route.Target, Transaction: ref,
			}))
			cancel()
			if err != nil {
				continue
			}
			result := resp.Msg.GetStatus()
			if result.GetUnknown() != nil {
				hop, cancel = context.WithTimeout(ctx, replicaDeadline)
				rolledBack, err := client.FinishPrimary(hop, connect.NewRequest(&cluster.FinishPrimaryRequest{
					Target: route.Target, Transaction: ref,
					Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
						Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR,
					}},
				}))
				cancel()
				if err != nil {
					continue
				}
				result = rolledBack.Msg.GetStatus()
			}
			if reply := result.GetOnePhaseResult(); reply != nil && reply.Result != nil {
				return reply, false, nil
			}
			if result.GetRolledBack() != nil {
				return nil, true, nil
			}
		}
	}
	return nil, false, detail(connect.CodeUnavailable, pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT, "Apply outcome is unknown")
}

func applyKeys(request *pb.ApplyRequest) ([][]byte, error) {
	total := len(request.Checks) + len(request.Mutations)
	if total > maxOperations {
		return nil, status(connect.CodeResourceExhausted, "Apply check and mutation count exceeds 128")
	}
	if total == 0 {
		return nil, status(connect.CodeInvalidArgument, "Apply requires one to 128 checks and mutations")
	}
	keys := make([][]byte, 0, total)
	checks := make(map[string]bool, len(request.Checks))
	for _, check := range request.Checks {
		key := check.GetKey()
		if !validKey(key) || checks[string(key)] || !validCondition(check) {
			return nil, status(connect.CodeInvalidArgument, "invalid or duplicate Apply check")
		}
		checks[string(key)] = true
		keys = append(keys, key)
	}
	mutations := make(map[string]bool, len(request.Mutations))
	for _, mutation := range request.Mutations {
		key := mutation.GetKey()
		if !validKey(key) || mutations[string(key)] || !validMutation(mutation) {
			return nil, status(connect.CodeInvalidArgument, "invalid or duplicate Apply mutation")
		}
		mutations[string(key)] = true
		if !checks[string(key)] {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	return keys, nil
}

func validCondition(check *pb.Check) bool {
	switch condition := check.GetCondition().(type) {
	case *pb.Check_Existence:
		return condition.Existence == pb.Existence_EXISTENCE_ABSENT || condition.Existence == pb.Existence_EXISTENCE_PRESENT
	case *pb.Check_Revision:
		return len(condition.Revision) > 0
	default:
		return false
	}
}

func validMutation(mutation *pb.Mutation) bool {
	switch operation := mutation.GetOperation().(type) {
	case *pb.Mutation_PutValue:
		return len(operation.PutValue) <= maxValueBytes
	case *pb.Mutation_Delete:
		return operation.Delete != nil
	default:
		return false
	}
}
