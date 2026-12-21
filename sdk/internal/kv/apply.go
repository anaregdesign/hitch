package kv

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"slices"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

const (
	maxTwoPhaseConflictAttempts = 12
	minTwoPhaseRetryBudget      = 25 * time.Millisecond
)

func (h *Coordinator) Apply(ctx context.Context, input *pb.ApplyRequest) (response *pb.ApplyResponse, err error) {
	mode := ""
	if h.observeApply != nil {
		start := time.Now()
		defer func() {
			h.observeApply(mode, time.Since(start), response, err)
		}()
	}
	if err := validateRequest(input.GetKeyspace(), input); err != nil {
		return nil, err
	}
	keys, err := applyKeys(input)
	if err != nil {
		return nil, err
	}
	primaryPhysicalKey := physicalPosition(input.Keyspace, keys[0])
	var initialBudget time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		initialBudget = time.Until(deadline)
	}
	lookup := h.routes.Lookup
	var retry bool
	for attempt := 0; ctx.Err() == nil; attempt++ {
		route, err := lookup(ctx, primaryPhysicalKey)
		lookup = h.routes.Refresh
		if err != nil {
			if effectFreeApplyError(err) {
				return nil, err
			}
			if attempt+1 >= maxAttempts && !electionRetryAllowed(ctx, initialBudget, 200*time.Millisecond) {
				break
			}
			if pause(ctx, min(attempt, 2)) != nil {
				break
			}
			continue
		}
		if len(input.OperationId) > 0 {
			ref, err := h.operationRef(input, keys[0], route.Target.ClusterIncarnation)
			if err != nil {
				return nil, err
			}
			if ref.StartTs != 0 {
				mode = "2pc"
				// The original manifest and start timestamp remain authoritative
				// even across a split, merge or concurrent retry.
				decision := h.primaryStatus(ctx, ref)
				if terminalPrimaryDecision(decision) {
					// An earlier coordinator may have stopped after FinishPrimary.
					// The checked operation ID binds this exact participant set.
					h.resolveSecondaries(ctx, ref, decision, []prewriteBatch{{keys: transactionKeys(input, keys)[1:]}})
					return twoPhaseResult(input, ref, decision, nil, nil)
				}
				if decision.GetUnknown().GetExpired() {
					return nil, detail(CodeFailedPrecondition, pb.ErrorReason_ERROR_REASON_OPERATION_EXPIRED, "operation ID expired; outcome unavailable")
				}
				result, _, err := h.coordinateTwoPhaseAttempt(ctx, input, retry, false)
				return result, err
			}
		}
		if !contains(route.Range, physicalPosition(input.Keyspace, keys[len(keys)-1])) {
			if len(input.OperationId) > 0 {
				return h.LookupApply(ctx, input)
			}
			mode = "2pc"
			if h.applyTwoPhase == nil {
				return nil, status(CodeUnavailable, "distributed transaction coordination is unavailable")
			}
			result, err := h.applyTwoPhaseWithConflictRetry(ctx, input, retry)
			if err != nil {
				return nil, err
			}
			return result, nil
		}
		mode = "1pc"
		ref, err := h.operationRef(input, keys[0], route.Target.ClusterIncarnation)
		if err != nil {
			return nil, err
		}
		if ref.StartTs != 0 {
			return nil, status(CodeInvalidArgument, "two-phase ID on single-shard path")
		}
		result, retryWithNewAttempt, err := h.applyOnePhase(ctx, route, keys, &cluster.ApplyRequest{
			Transaction: ref, Request: input,
		}, retry)
		if retryWithNewAttempt {
			if len(input.OperationId) > 0 {
				return h.LookupApply(ctx, input)
			}
			if attempt+1 >= maxAttempts && !electionRetryAllowed(ctx, initialBudget, 200*time.Millisecond) {
				break
			}
			retry = true
			continue
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}
	return nil, unavailable(ctx)
}

// applyOnePhase keeps the transaction identity when it refreshes the shard route.
// A retry from this method means the transaction attempt cannot publish mutations.
func (h *Coordinator) applyOnePhase(ctx context.Context, route *cluster.ShardRoute, keys [][]byte, request *cluster.ApplyRequest, retry bool) (*pb.ApplyResponse, bool, error) {
	if retry && h.observeTransactionRetry != nil {
		h.observeTransactionRetry("1pc", "restart_1pc")
	}
	var calls StoreRPCSeries
	ref := request.Transaction
	checks := len(request.Request.GetChecks())
	primaryPhysicalKey := physicalPosition(ref.Keyspace, keys[0])
	lastPhysicalKey := physicalPosition(ref.Keyspace, keys[len(keys)-1])
	var initialBudget time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		initialBudget = time.Until(deadline)
	}
	lastValidRoute := route
	for refresh := 0; ctx.Err() == nil; refresh++ {
		sawTransient := false
		if refresh != 0 {
			refreshed, err := h.routes.Refresh(ctx, primaryPhysicalKey)
			if err != nil {
				if effectFreeApplyError(err) {
					return nil, false, err
				}
				sawTransient = true
				route = fallbackLeaderlessRoute(lastValidRoute)
			} else {
				if !bytes.Equal(refreshed.Target.ClusterIncarnation, ref.ClusterIncarnation) || !contains(refreshed.Range, lastPhysicalKey) {
					return nil, true, nil
				}
				route = refreshed
				lastValidRoute = refreshed
			}
		}
		request.Target = route.Target
		for _, replica := range candidateReplicas(route) {
			store, err := h.routes.Replica(replica)
			if err != nil {
				continue
			}
			hop, cancel := context.WithTimeout(ctx, replicaDeadline)
			resp, err := store.Apply(withWorkloadAttempt(calls.Next(hop), retry), request)
			cancel()
			if err == nil {
				h.routes.ObserveLeaderHint(route, replica.ReplicaId)
				if result := resp.GetResponse(); validApplyResult(result, checks) {
					return result, false, nil
				}
				if resp.GetRetry() != nil {
					return nil, true, nil
				}
				return h.resolveOnePhaseOutcome(ctx, primaryPhysicalKey, lastValidRoute, initialBudget, ref, checks)
			}
			if failure := routeFailure(err); failure != nil {
				h.routes.ObserveRouteHint(failure.RouteHint)
				sawTransient = true
				if failure.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
					continue
				}
				break
			}
			if failure := failureOf(err); failure != nil && failure.Reason == pb.ErrorReason_ERROR_REASON_OPERATION_EXPIRED {
				return nil, false, err
			}
			if failure := failureOf(err); failure != nil && failure.StoreReplied && failure.Code == CodeFailedPrecondition {
				break
			}
			if effectFreeApplyError(err) {
				return nil, false, err
			}
			return h.resolveOnePhaseOutcome(ctx, primaryPhysicalKey, lastValidRoute, initialBudget, ref, checks)
		}
		if refresh+1 >= maxAttempts && (!sawTransient || !electionRetryAllowed(ctx, initialBudget, 150*time.Millisecond)) {
			break
		}
		if pause(ctx, min(refresh, 2)) != nil {
			break
		}
	}
	return nil, false, unavailable(ctx)
}

func validApplyResult(result *pb.ApplyResponse, checks int) bool {
	if result.GetApplied() != nil {
		return true
	}
	failed := result.GetConditionFailed()
	return failed != nil && uint64(failed.CheckIndex) < uint64(checks)
}

func effectFreeApplyError(err error) bool {
	failure := failureOf(err)
	if failure == nil || !failure.StoreReplied {
		return false
	}
	switch failure.Code {
	case CodeInvalidArgument, CodeResourceExhausted, CodePermissionDenied:
		return true
	case CodeAborted:
		return failure.Reason == pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT
	default:
		return false
	}
}

func retryableTwoPhaseConflict(err error) bool {
	failure := failureOf(err)
	return failure != nil &&
		failure.StoreReplied &&
		failure.Code == CodeAborted &&
		failure.Reason == pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT
}

func twoPhaseConflictBackoff(conflictAttempt int) time.Duration {
	shift := min(max(conflictAttempt, 0), 4)
	base := (2 * time.Millisecond) << shift // 2ms, 4ms, 8ms, 16ms, 32ms
	jitterSpan := base + 2*time.Millisecond
	var buf [2]byte
	if _, err := rand.Read(buf[:]); err == nil {
		jitter := time.Duration(binary.LittleEndian.Uint16(buf[:])) * jitterSpan / 65536
		return base + jitter
	}
	return base + jitterSpan/2
}

func (h *Coordinator) applyTwoPhaseWithConflictRetry(
	ctx context.Context,
	input *pb.ApplyRequest,
	retry bool,
) (*pb.ApplyResponse, error) {
	deadline, hasDeadline := ctx.Deadline()
	var initialBudget time.Duration
	if hasDeadline {
		initialBudget = time.Until(deadline)
	}
	var lastErr error
	var lastAttemptDur, maxAttemptDur time.Duration
	var conflictAttempts, failoverAttempts int
	var lastWasFailoverRollback bool
	for attempt := range maxTwoPhaseConflictAttempts {
		if attempt > 0 {
			var delay time.Duration
			if lastWasFailoverRollback {
				delay = 15 * time.Millisecond
			} else {
				delay = max(twoPhaseConflictBackoff(conflictAttempts-1), min(lastAttemptDur/4, 25*time.Millisecond))
			}
			if hasDeadline {
				var reserve time.Duration
				if lastWasFailoverRollback && conflictAttempts == 0 && failoverAttempts <= 2 {
					reserve = max(minTwoPhaseRetryBudget, 220*time.Millisecond)
				} else {
					margin := min(250*time.Millisecond, initialBudget/4)
					floor := min(initialBudget*11/20, 1100*time.Millisecond)
					reserve = max(minTwoPhaseRetryBudget, 2*maxAttemptDur+margin, floor)
				}
				if time.Until(deadline) < delay+reserve {
					return nil, lastErr
				}
			}
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return nil, lastErr
			}
		}
		// Report starts, not an intention to retry that can be stopped by
		// the attempt cap, deadline budget or cancellation during backoff.
		if h.observeTransactionRetry != nil {
			switch {
			case attempt > 0 && lastWasFailoverRollback:
				h.observeTransactionRetry("2pc", "failover_rollback")
			case attempt > 0:
				h.observeTransactionRetry("2pc", "conflict")
			case retry:
				h.observeTransactionRetry("2pc", "restart_1pc")
			}
		}
		attemptStart := time.Now()
		var result *pb.ApplyResponse
		var preCommitRolledBack bool
		var err error
		if h.defaultTwoPhase {
			result, preCommitRolledBack, err = h.coordinateTwoPhaseAttempt(ctx, input, retry || attempt > 0, conflictAttempts > 0)
		} else {
			result, err = h.applyTwoPhase(ctx, input, retry || attempt > 0)
		}
		lastAttemptDur = time.Since(attemptStart)
		if !preCommitRolledBack {
			maxAttemptDur = max(maxAttemptDur, lastAttemptDur)
		}
		if err == nil {
			return result, nil
		}
		if preCommitRolledBack {
			failoverAttempts++
			lastWasFailoverRollback = true
			lastErr = err
			continue
		}
		if !retryableTwoPhaseConflict(err) {
			return nil, err
		}
		lastWasFailoverRollback = false
		conflictAttempts++
		lastErr = err
	}
	return nil, lastErr
}

func (h *Coordinator) resolveOnePhaseOutcome(
	ctx context.Context,
	primaryPhysicalKey []byte,
	initialRoute *cluster.ShardRoute,
	initialBudget time.Duration,
	ref *cluster.TxnRef,
	checks int,
) (*pb.ApplyResponse, bool, error) {
	lastValidRoute := initialRoute
	useCached := initialRoute != nil
	var statusCalls, rollbackCalls StoreRPCSeries
	for attempt := 0; ctx.Err() == nil; {
		sawTransient := false
		cached := useCached
		useCached = false
		var route *cluster.ShardRoute
		var err error
		if cached {
			route = initialRoute
		} else {
			route, err = h.routes.Refresh(ctx, primaryPhysicalKey)
		}
		chargeAttempt := !cached
		if err != nil {
			sawTransient = true
			if lastValidRoute != nil {
				route, err = fallbackLeaderlessRoute(lastValidRoute), nil
			}
		} else if route != nil {
			if !bytes.Equal(route.Target.ClusterIncarnation, ref.ClusterIncarnation) {
				if cached {
					continue
				}
				break
			}
			lastValidRoute = route
		}
		if err == nil && route != nil {
			for _, replica := range candidateReplicas(route) {
				store, err := h.routes.Replica(replica)
				if err != nil {
					continue
				}
				statusTimeout := replicaDeadline
				if deadline, ok := ctx.Deadline(); ok {
					if remaining := time.Until(deadline); remaining >= 850*time.Millisecond {
						statusTimeout = min(replicaDeadline, max(450*time.Millisecond, remaining/2))
					}
				}
				hop, cancel := context.WithTimeout(ctx, statusTimeout)
				resp, err := store.GetPrimaryStatus(statusCalls.Next(hop), &cluster.GetPrimaryStatusRequest{
					Target: route.Target, Transaction: ref,
				})
				cancel()
				if err != nil {
					if rejection := routeFailure(err); rejection != nil {
						h.routes.ObserveRouteHint(rejection.RouteHint)
						sawTransient = true
						if rejection.Reason != cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
							break
						}
					} else {
						sawTransient = true
						if cached {
							chargeAttempt = true
						}
					}
					continue
				}
				h.routes.ObserveLeaderHint(route, replica.ReplicaId)
				result := resp.GetStatus()
				if result.GetUnknown().GetExpired() {
					return nil, false, detail(CodeFailedPrecondition, pb.ErrorReason_ERROR_REASON_OPERATION_EXPIRED, "operation ID expired; outcome unavailable")
				}
				if result.GetUnknown() != nil {
					hop, cancel = context.WithTimeout(ctx, replicaDeadline)
					rolledBack, err := store.FinishPrimary(rollbackCalls.Next(hop), &cluster.FinishPrimaryRequest{
						Target: route.Target, Transaction: ref,
						Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
							Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR,
						}},
					})
					cancel()
					if err != nil {
						sawTransient = true
						if rejection := routeFailure(err); rejection != nil {
							h.routes.ObserveRouteHint(rejection.RouteHint)
							if rejection.Reason != cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
								break
							}
						}
						if cached {
							chargeAttempt = true
						}
						continue
					}
					h.routes.ObserveLeaderHint(route, replica.ReplicaId)
					result = rolledBack.GetStatus()
				}
				if reply := result.GetOnePhaseResult(); reply != nil {
					if validApplyResult(reply, checks) {
						return reply, false, nil
					}
					continue
				}
				if result.GetRolledBack() != nil {
					return nil, true, nil
				}
			}
		}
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
	return nil, false, detail(CodeUnavailable, pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT, "Apply outcome is unknown")
}

// ValidateAckEffects enforces the public Apply shape before the effects
// are cloned for an ACK. Their only operation identity is the ACK token.
func ValidateAckEffects(keyspace string, in *pb.ApplyRequest) error {
	if len(in.GetMutations()) == 0 || len(in.OperationId) != 0 || len(in.Publications) != 0 ||
		(in.Keyspace != "" && in.Keyspace != keyspace) {
		return status(CodeInvalidArgument, "ACK requires mutations in the same Keyspace without publications or operation ID")
	}
	if err := validateRequest(keyspace, in); err != nil {
		return err
	}
	_, err := applyKeys(in)
	return err
}

func applyKeys(request *pb.ApplyRequest) ([][]byte, error) {
	total := len(request.Checks) + len(request.Mutations)
	if total > maxOperations {
		return nil, status(CodeResourceExhausted, "Apply check and mutation count exceeds 128")
	}
	if total == 0 {
		return nil, status(CodeInvalidArgument, "Apply requires one to 128 checks and mutations")
	}
	keys := make([][]byte, 0, total)
	checks := make(map[string]bool, len(request.Checks))
	for _, check := range request.Checks {
		key := check.GetKey()
		if !validKey(key) || checks[string(key)] || !validCondition(check) {
			return nil, status(CodeInvalidArgument, "invalid or duplicate Apply check")
		}
		checks[string(key)] = true
		keys = append(keys, key)
	}
	mutations := make(map[string]bool, len(request.Mutations))
	for _, mutation := range request.Mutations {
		key := mutation.GetKey()
		if !validKey(key) || mutations[string(key)] || !validMutation(mutation) || len(mutation.Publications) > 0 ||
			(mutation.GetPublishOnly() != nil && (total != 1 || len(request.Publications) != 1)) {
			return nil, status(CodeInvalidArgument, "invalid or duplicate Apply mutation")
		}
		mutations[string(key)] = true
		if !checks[string(key)] {
			keys = append(keys, key)
		}
	}
	if len(request.Publications) > maxOperations {
		return nil, status(CodeResourceExhausted, "too many publications")
	}
	for _, pub := range request.Publications {
		if len(pub.GetPayload()) > maxValueBytes {
			return nil, status(CodeResourceExhausted, "publication payload exceeds 512 KiB")
		}
		if !mutations[string(pub.GetKey())] || pub.GetTopicId() == "" || len(pub.TopicId) > 64 || pub.Ordinal != 0 {
			return nil, status(CodeInvalidArgument, "invalid publication or missing mutation key")
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	return keys, nil
}

func validCondition(check *pb.Check) bool {
	if size := len(check.GetReadView()); size != 0 && size != 32 {
		return false
	}
	switch condition := check.GetCondition().(type) {
	case nil:
		return len(check.GetReadView()) == 32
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
	case *pb.Mutation_PublishOnly:
		return operation.PublishOnly != nil
	default:
		return false
	}
}
