package node

import (
	"bytes"
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func (n *Node) routeTarget(target *cluster.ShardTarget) (*raftReplica, error) {
	current, err := n.locateTarget(target)
	if err != nil {
		return nil, err
	}
	if n.isShuttingDown() || !current.raft.IsLeader() {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, current)
	}
	return current, nil
}

func (n *Node) locateTarget(target *cluster.ShardTarget) (*raftReplica, error) {
	if target == nil || target.ShardId <= catalogGroupID || target.RangeEpoch == 0 || target.MembershipVersion == 0 {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid shard target")
	}
	if !bytes.Equal(target.ClusterIncarnation, n.cfg.Incarnation) {
		return nil, rpcError(connect.CodeFailedPrecondition, "different cluster incarnation")
	}
	current := n.localReplica(target.ShardId)
	if current == nil {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD, nil)
	}
	if current.shardState.MergeFenced() || !proto.Equal(target, current.shardState.Target()) {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, current)
	}
	return current, nil
}

func routingError(reason cluster.RoutingFailureReason, current *raftReplica) error {
	data := &cluster.RoutingFailure{Reason: reason}
	if current != nil && (current.shardState == nil || !current.shardState.MergeFenced()) {
		data.RouteHint = routeFor(current)
		if reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER &&
			data.RouteHint != nil && data.RouteHint.LeaderReplicaId == current.replicaID {
			data.RouteHint.LeaderReplicaId = 0
		}
	}
	err := connect.NewError(connect.CodeFailedPrecondition, errors.New(reason.String()))
	detail, detailErr := connect.NewErrorDetail(data)
	if detailErr == nil {
		err.AddDetail(detail)
	}
	return err
}

func publicDetail(code connect.Code, reason kv.ErrorReason, message string) error {
	err := connect.NewError(code, errors.New(message))
	detail, detailErr := connect.NewErrorDetail(&kv.ErrorDetail{Reason: reason})
	if detailErr == nil {
		err.AddDetail(detail)
	}
	return err
}

func stateError(err error, current *raftReplica) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, mvcc.ErrInvalid):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, mvcc.ErrTooLarge):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, mvcc.ErrIncarnation):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, mvcc.ErrStaleTarget):
		return routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, current)
	case errors.Is(err, mvcc.ErrWrongShard):
		return routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD, nil)
	case errors.Is(err, mvcc.ErrOperationExpired):
		return publicDetail(connect.CodeFailedPrecondition, kv.ErrorReason_ERROR_REASON_OPERATION_EXPIRED, err.Error())
	case errors.Is(err, mvcc.ErrTxnConflict):
		return publicDetail(connect.CodeAborted, kv.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT, err.Error())
	case errors.Is(err, mvcc.ErrReadView):
		return publicDetail(connect.CodeAborted, kv.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED, err.Error())
	case errors.Is(err, mvcc.ErrReadTooOld), errors.Is(err, mvcc.ErrPhaseSealed):
		return connect.NewError(connect.CodeUnavailable, err)
	default:
		return proposalError(err)
	}
}

func (n *Node) readCurrentOrFenced(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, req proto.Message, operation string) (*mvcc.ReadPin, error) {
	if current.shardState.AppliedIntents() != 0 && mvcc.HasReadViewToken(req) {
		n.operations.recordReadFallback(operation, "applied_intents")
		return n.readWithFence(ctx, current, req, operation)
	}
	start := time.Now()
	pin, err := n.pinCurrentRead(ctx, current, target, req)
	outcome := rpcOutcome(nil, err)
	var fallback string
	switch {
	case errors.Is(err, mvcc.ErrReadIntentOverlap):
		outcome = "overlapping_intents"
		fallback = outcome
	case pin == nil && err == nil:
		outcome = "intents"
		fallback = "snapshot_intents"
	case pin != nil && pin.HasUnrelatedIntents():
		outcome = "ok_scoped"
	}
	if o := n.operations; o != nil {
		o.recordDuration(o.readBarrier, operation, outcome, time.Since(start))
	}
	if fallback == "" {
		return pin, err
	}
	if n.cfg.ResolveTerminalIntentsOnRead && !mvcc.HasReadViewToken(req) {
		var overlap *mvcc.ReadIntentOverlap
		if errors.As(err, &overlap) {
			pin, err := n.resolveCurrentRead(ctx, current, target, req, operation, overlap)
			if pin != nil || err != nil {
				return pin, err
			}
		}
		if err := n.validateExactReadReplica(current, target); err != nil {
			return nil, err
		}
	}
	n.operations.recordReadFallback(operation, fallback)
	return n.readWithFence(ctx, current, req, operation)
}

func (n *Node) pinCurrentRead(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, req proto.Message) (*mvcc.ReadPin, error) {
	if err := current.raft.QuorumReadBarrier(ctx); err != nil {
		return nil, proposalError(err)
	}
	validate := n.validateCurrentReadReplica
	capture := current.shardState.PinCurrentRead
	if n.cfg.ResolveTerminalIntentsOnRead && !mvcc.HasReadViewToken(req) {
		validate = n.validateExactReadReplica
		capture = current.shardState.PinCurrentReadWithIntents
	}
	if err := validate(current, target); err != nil {
		return nil, err
	}
	pin, err := capture(ctx, req)
	if errors.Is(err, mvcc.ErrReadIntentOverlap) {
		return nil, err
	}
	if pin == nil || err != nil {
		return nil, stateError(err, current)
	}
	// The scope check can do storage reads outside both locks. A replica
	// can retire while that check runs, so recheck the published owner.
	if err := validate(current, target); err != nil {
		pin.Close()
		return nil, err
	}
	return pin, nil
}

func (n *Node) validateCurrentReadReplica(current *raftReplica, target *cluster.ShardTarget) error {
	n.mu.RLock()
	registered := !n.closed && n.replicas[target.ShardId] == current
	n.mu.RUnlock()
	if !registered {
		return routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD, nil)
	}
	if !current.raft.IsLeader() {
		return routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, current)
	}
	return nil
}

func (n *Node) readWithFence(ctx context.Context, current *raftReplica, req proto.Message, operation string) (*mvcc.ReadPin, error) {
	for range 2 {
		pin, err := n.readFenceAttempt(ctx, current, req, operation)
		if !errors.Is(err, mvcc.ErrReadTooOld) {
			return pin, err
		}
		n.operations.recordReadFallback(operation, "history_floor")
		if err := ctx.Err(); err != nil {
			return nil, proposalError(err)
		}
	}
	return nil, stateError(mvcc.ErrReadTooOld, current)
}

func (n *Node) readFenceAttempt(ctx context.Context, current *raftReplica, req proto.Message, operation string) (_ *mvcc.ReadPin, err error) {
	start := time.Now()
	ts, err := n.allocate(ctx)
	if n.privateAppliedTrial != nil && n.privateAppliedTrial.observeRecovery != nil {
		n.traceRecovery("read_timestamp/"+operation, "", nil, start, 1, err)
	}
	if o := n.operations; o != nil {
		o.recordDuration(o.readTimestamp, operation, rpcOutcome(nil, err), time.Since(start))
	}
	if err != nil {
		return nil, err
	}
	if o := n.operations; o != nil {
		start := time.Now()
		defer func() { o.recordDuration(o.readFence, operation, rpcOutcome(nil, err), time.Since(start)) }()
	}
	command, err := mvcc.ReadFenceCommand(ts, req)
	if err != nil {
		return nil, stateError(err, current)
	}
	pin, err := current.shardState.PinFencedRead(ts)
	if err != nil {
		return nil, stateError(err, current)
	}
	result, err := current.raft.Propose(ctx, command)
	if err != nil {
		pin.Close()
		return nil, proposalError(err)
	}
	if err := mvcc.CheckOutcome(result); err != nil {
		pin.Close()
		return nil, stateError(err, current)
	}
	return pin, nil
}

func (n *Node) Get(ctx context.Context, req *connect.Request[cluster.GetRequest]) (*connect.Response[cluster.GetResponse], error) {
	if _, err := permit(ctx, identity.CoordinatorRole); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	if proto.Size(req.Msg.Request) > maxPublic {
		return nil, rpcError(connect.CodeResourceExhausted, "public request exceeds the encoded budget")
	}
	const operation = "get"
	observation := n.startSplitObservation(current, req.Msg.Target, req)
	pin, err := n.readCurrentOrFenced(ctx, current, req.Msg.Target, req.Msg, operation)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	start := time.Now()
	resp, err := pin.Get(n.withReadPrimaryResolver(ctx, operation, req.Msg), req.Msg)
	err = stateError(err, current)
	n.recordReadSnapshot(operation, start, err)
	if err != nil {
		return nil, err
	}
	observation.get(req.Msg.Request.Keyspace, req.Msg.Request.Key, len(resp.GetResponse().GetRecord().GetValue()))
	return connect.NewResponse(resp), nil
}

func (n *Node) BatchGet(ctx context.Context, req *connect.Request[cluster.BatchGetRequest]) (*connect.Response[cluster.BatchGetResponse], error) {
	if _, err := permit(ctx, identity.CoordinatorRole); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	if proto.Size(req.Msg.Request) > maxPublic {
		return nil, rpcError(connect.CodeResourceExhausted, "public request exceeds the encoded budget")
	}
	const operation = "batch_get"
	observation := n.startSplitObservation(current, req.Msg.Target, req)
	pin, err := n.readCurrentOrFenced(ctx, current, req.Msg.Target, req.Msg, operation)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	start := time.Now()
	resp, err := pin.BatchGet(n.withReadPrimaryResolver(ctx, operation, req.Msg), req.Msg)
	err = stateError(err, current)
	n.recordReadSnapshot(operation, start, err)
	if err != nil {
		return nil, err
	}
	if observation.sampler != nil {
		var span splitKeySpan
		size := 0
		prefixBytes := len(req.Msg.Request.Keyspace) + 1
		for i, key := range req.Msg.Request.Keys {
			span.add(key)
			size += prefixBytes + len(key) + len(resp.Response.Results[i].GetRecord().GetValue())
		}
		observation.keys(splitBatchGet, req.Msg.Request.Keyspace, span, len(req.Msg.Request.Keys), 0, size)
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) Scan(ctx context.Context, req *connect.Request[cluster.ScanRequest]) (*connect.Response[cluster.ScanResponse], error) {
	if _, err := permit(ctx, identity.CoordinatorRole); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	const operation = "scan"
	observation := n.startSplitObservation(current, req.Msg.Target, req)
	pin, err := n.readCurrentOrFenced(ctx, current, req.Msg.Target, req.Msg, operation)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	start := time.Now()
	var work *mvcc.ScanWork
	if observation.sampler != nil {
		work = new(mvcc.ScanWork)
	}
	resp, err := pin.ScanWithWork(n.withReadPrimaryResolver(ctx, operation, req.Msg), req.Msg, work)
	err = stateError(err, current)
	n.recordReadSnapshot(operation, start, err)
	if work != nil && (err == nil || work.Examined != 0) {
		if err != nil && observation.attempt == splitFirst {
			observation.attempt = splitUnknown
		}
		observation.scan(req.Msg, work)
	}
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) Apply(ctx context.Context, req *connect.Request[cluster.ApplyRequest]) (*connect.Response[cluster.ApplyResponse], error) {
	id, err := permit(ctx, identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	if err := requireCoordinator(req.Msg.Transaction, string(id.ID)); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	requestBytes := proto.Size(req.Msg.Request)
	if requestBytes > maxPublic {
		return nil, rpcError(connect.CodeResourceExhausted, "public request exceeds the encoded budget")
	}
	if err := n.cfg.Messaging.Validate(req.Msg.Transaction, req.Msg.Request.GetMutations(), req.Msg.Request.GetPublications(), false); err != nil {
		return nil, messageFailure(err)
	}
	if err := current.shardState.ValidateApply(req.Msg); err != nil {
		return nil, stateError(err, current)
	}
	finish, err := n.admitWrite(current.shardState, requestBytes)
	if err != nil {
		return nil, err
	}
	defer finish()
	observation := n.startSplitObservation(current, req.Msg.Target, req)
	var resp *cluster.ApplyResponse
	var shortCircuited bool
	if n.cfg.CheckBeforePropose && mvcc.CanPrecheckApply(req.Msg) {
		resp, err = n.precheckApply(ctx, current, req.Msg)
		if err != nil {
			return nil, err
		}
		shortCircuited = resp != nil
	}
	if !shortCircuited {
		const maxStaleTimestampRetries = 8
		for attempt := range maxStaleTimestampRetries {
			result, err := current.onePhase.submit(ctx, req.Msg)
			if err != nil {
				return nil, err
			}
			resp, err = mvcc.DecodeApply(result)
			if errors.Is(err, mvcc.ErrStaleOnePhaseCommitTs) || errors.Is(err, mvcc.ErrPhaseSealed) {
				if attempt+1 == maxStaleTimestampRetries {
					return nil, connect.NewError(connect.CodeUnavailable, err)
				}
				continue
			}
			if err != nil {
				return nil, stateError(err, current)
			}
			break
		}
	}
	if observation.sampler != nil {
		var span splitKeySpan
		for _, check := range req.Msg.Request.Checks {
			span.add(check.GetKey())
		}
		for _, mutation := range req.Msg.Request.Mutations {
			span.add(mutation.GetKey())
		}
		writes := 0
		reads := len(req.Msg.Request.Checks)
		if shortCircuited {
			if resp.GetResponse().GetApplied() != nil {
				reads += len(req.Msg.Request.Mutations)
			}
		} else if resp.GetResponse().GetApplied() != nil {
			writes = len(req.Msg.Request.Mutations)
		}
		if resp.GetRetry() != nil {
			observation.attempt = splitRetry
			reads = 0
		}
		observation.keys(splitOnePhase, req.Msg.Request.Keyspace, span, reads, writes, requestBytes)
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) precheckApply(ctx context.Context, current *raftReplica, req *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
	const operation = "apply_precheck"
	start := time.Now()
	err := current.raft.QuorumReadBarrier(ctx)
	if o := n.operations; o != nil {
		o.recordDuration(o.readBarrier, operation, rpcOutcome(nil, err), time.Since(start))
	}
	if err != nil {
		return nil, proposalError(err)
	}
	if err := n.validateExactReadReplica(current, req.Target); err != nil {
		return nil, err
	}
	res, err := current.shardState.PrecheckApply(ctx, req, n.cfg.ResolveTerminalIntentsOnRead)
	if n.cfg.ResolveTerminalIntentsOnRead {
		var overlap *mvcc.ReadIntentOverlap
		if errors.As(err, &overlap) {
			if resolveErr := n.resolveReadOverlaps(ctx, current, req.Target, operation, overlap); resolveErr != nil {
				if routeErr := n.validateExactReadReplica(current, req.Target); routeErr != nil {
					return nil, routeErr
				}
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, proposalError(ctxErr)
				}
				n.operations.recordApplyPrecheck(mvcc.ApplyPrecheckFallthroughIntent.String())
				return nil, nil
			}
			if routeErr := n.validateExactReadReplica(current, req.Target); routeErr != nil {
				return nil, routeErr
			}
			res, err = current.shardState.PrecheckApply(ctx, req, false)
		}
	}
	if err != nil {
		return nil, stateError(err, current)
	}
	if err := n.validateExactReadReplica(current, req.Target); err != nil {
		return nil, err
	}
	n.operations.recordApplyPrecheck(res.Outcome.String())
	return res.Response, nil
}

func (n *Node) Prewrite(ctx context.Context, req *connect.Request[cluster.PrewriteRequest]) (*connect.Response[cluster.PrewriteResponse], error) {
	id, err := permit(ctx, identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	if err := requireCoordinator(req.Msg.Transaction, string(id.ID)); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	observation := n.startSplitObservation(current, req.Msg.Target, req)
	if err := n.cfg.Messaging.Validate(req.Msg.Transaction, req.Msg.WriteSet.GetMutations(), nil, true); err != nil {
		return nil, messageFailure(err)
	}
	command, err := mvcc.PrewriteCommand(req.Msg)
	if err != nil {
		return nil, stateError(err, current)
	}
	finish, err := n.admitWrite(current.shardState, len(command))
	if err != nil {
		return nil, err
	}
	defer finish()
	resp, err := n.executeLatchedPrewrite(ctx, current, req.Msg, command)
	if err != nil {
		return nil, err
	}
	if resp.GetDecision().GetCommitted() != nil {
		n.txnRecovery.forget(current, req.Msg.Transaction)
		n.notifyRecovery(current, req.Msg.Transaction)
	}
	if observation.sampler != nil {
		var span splitKeySpan
		set := req.Msg.WriteSet
		for _, check := range set.Checks {
			span.add(check.GetCheck().GetKey())
		}
		for _, mutation := range set.Mutations {
			span.add(mutation.GetKey())
		}
		writes := 0
		if resp.GetPrepared() != nil || resp.GetDecision().GetCommitted() != nil {
			writes = len(set.Mutations)
		}
		observation.keys(splitParticipant, req.Msg.Transaction.Keyspace, span, len(set.Checks), writes, len(command))
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) FinishPrimary(ctx context.Context, req *connect.Request[cluster.FinishPrimaryRequest]) (*connect.Response[cluster.FinishPrimaryResponse], error) {
	if req.Msg.GetRollback().GetMode() == cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED {
		if _, err := permit(ctx, identity.StoreRole); err != nil {
			return nil, err
		}
		return n.finishExpiredPrimary(ctx, req.Msg)
	} else {
		id, err := permit(ctx, identity.CoordinatorRole)
		if err != nil {
			return nil, err
		}
		if err := requireCoordinator(req.Msg.Transaction, string(id.ID)); err != nil {
			return nil, err
		}
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	command, err := mvcc.FinishPrimaryCommand(req.Msg, false)
	if err != nil {
		return nil, stateError(err, current)
	}
	result, err := current.raft.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	resp, err := mvcc.DecodeFinishPrimary(result)
	if err != nil {
		return nil, stateError(err, current)
	}
	if req.Msg.Transaction.GetStartTs() != 0 {
		if resp.GetStatus().GetPending() == nil {
			n.txnRecovery.forget(current, req.Msg.Transaction)
		}
		if resp.GetStatus().GetCommitted() != nil || resp.GetStatus().GetRolledBack() != nil {
			n.notifyRecovery(current, req.Msg.Transaction)
		}
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) GetPrimaryStatus(ctx context.Context, req *connect.Request[cluster.GetPrimaryStatusRequest]) (*connect.Response[cluster.GetPrimaryStatusResponse], error) {
	id, err := permit(ctx, identity.CoordinatorRole, identity.StoreRole)
	if err != nil {
		return nil, err
	}
	if id.Role == identity.CoordinatorRole {
		if err := requireCoordinator(req.Msg.Transaction, id.ID); err != nil {
			return nil, err
		}
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	if id.Role == identity.StoreRole {
		// An applied terminal outcome for this exact transaction is immutable.
		// Pending and absent records still need a fresh, durable read fence.
		status, err := current.shardState.TerminalPrimary(ctx, req.Msg.Target, req.Msg.Transaction)
		if err != nil {
			return nil, stateError(err, current)
		}
		if status != nil {
			n.txnRecovery.statusTerminal.Add(1)
			return connect.NewResponse(&cluster.GetPrimaryStatusResponse{Status: status}), nil
		}
		n.txnRecovery.statusFenced.Add(1)
	}
	const operation = "get_primary_status"
	pin, err := n.readWithFence(ctx, current, req.Msg, operation)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	start := time.Now()
	resp, err := pin.PrimaryStatus(ctx, req.Msg)
	err = stateError(err, current)
	n.recordReadSnapshot(operation, start, err)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) recordReadSnapshot(operation string, start time.Time, err error) {
	if o := n.operations; o != nil {
		o.recordDuration(o.readSnapshot, operation, rpcOutcome(nil, err), time.Since(start))
	}
}

func requireCoordinator(txn *cluster.TxnRef, authenticatedID string) error {
	if txn == nil {
		return rpcError(connect.CodeInvalidArgument, "transaction reference is required")
	}
	if txn.CoordinatorId != authenticatedID {
		return rpcError(connect.CodePermissionDenied, "transaction coordinator does not match the authenticated identity")
	}
	return nil
}
