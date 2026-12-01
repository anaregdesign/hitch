package node

import (
	"bytes"
	"context"
	"errors"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func (n *Node) routeTarget(target *cluster.ShardTarget) (*shard, error) {
	if target == nil || target.ShardId <= catalogID || target.RangeEpoch == 0 || target.MembershipVersion == 0 {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid shard target")
	}
	if !bytes.Equal(target.ClusterIncarnation, n.cfg.Incarnation) {
		return nil, rpcError(connect.CodeFailedPrecondition, "different cluster incarnation")
	}
	current := n.Group(target.ShardId)
	if current == nil {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD, nil)
	}
	if !proto.Equal(target, current.data.Target()) {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, current)
	}
	if current.group.Leader() != current.replicaID {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, current)
	}
	return current, nil
}

func routingError(reason cluster.RoutingFailureReason, current *shard) error {
	data := &cluster.RoutingFailure{Reason: reason}
	if current != nil {
		data.RouteHint = routeFor(current)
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

func stateError(err error, current *shard) error {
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
	case errors.Is(err, mvcc.ErrTxnConflict):
		return publicDetail(connect.CodeAborted, kv.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT, err.Error())
	case errors.Is(err, mvcc.ErrReadView):
		return publicDetail(connect.CodeAborted, kv.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED, err.Error())
	default:
		return proposalError(err)
	}
}

func (n *Node) read(ctx context.Context, current *shard, req proto.Message) (*mvcc.ReadPin, error) {
	ts, err := n.allocate(ctx)
	if err != nil {
		return nil, err
	}
	command, err := mvcc.FenceCommand(ts, req)
	if err != nil {
		return nil, stateError(err, current)
	}
	pin, err := current.data.PinRead(ts)
	if err != nil {
		return nil, stateError(err, current)
	}
	result, err := current.group.Propose(ctx, command)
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
	if _, err := permit(ctx, "gateway"); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	if proto.Size(req.Msg.Request) > maxPublic {
		return nil, rpcError(connect.CodeResourceExhausted, "public request exceeds the encoded budget")
	}
	pin, err := n.read(ctx, current, req.Msg)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	resp, err := pin.Get(mvcc.WithPrimaryResolver(ctx, n.lookupPrimary), req.Msg)
	if err != nil {
		return nil, stateError(err, current)
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) BatchGet(ctx context.Context, req *connect.Request[cluster.BatchGetRequest]) (*connect.Response[cluster.BatchGetResponse], error) {
	if _, err := permit(ctx, "gateway"); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	if proto.Size(req.Msg.Request) > maxPublic {
		return nil, rpcError(connect.CodeResourceExhausted, "public request exceeds the encoded budget")
	}
	pin, err := n.read(ctx, current, req.Msg)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	resp, err := pin.BatchGet(mvcc.WithPrimaryResolver(ctx, n.lookupPrimary), req.Msg)
	if err != nil {
		return nil, stateError(err, current)
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) Scan(ctx context.Context, req *connect.Request[cluster.ScanRequest]) (*connect.Response[cluster.ScanResponse], error) {
	if _, err := permit(ctx, "gateway"); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	pin, err := n.read(ctx, current, req.Msg)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	resp, err := pin.Scan(mvcc.WithPrimaryResolver(ctx, n.lookupPrimary), req.Msg)
	if err != nil {
		return nil, stateError(err, current)
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) Apply(ctx context.Context, req *connect.Request[cluster.ApplyRequest]) (*connect.Response[cluster.ApplyResponse], error) {
	id, err := permit(ctx, "gateway")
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
	if proto.Size(req.Msg.Request) > maxPublic {
		return nil, rpcError(connect.CodeResourceExhausted, "public request exceeds the encoded budget")
	}
	command, err := mvcc.ApplyCommand(req.Msg)
	if err != nil {
		return nil, stateError(err, current)
	}
	result, err := current.group.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	resp, err := mvcc.DecodeApply(result)
	if err != nil {
		return nil, stateError(err, current)
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) Prewrite(ctx context.Context, req *connect.Request[cluster.PrewriteRequest]) (*connect.Response[cluster.PrewriteResponse], error) {
	id, err := permit(ctx, "gateway")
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
	command, err := mvcc.PrewriteCommand(req.Msg)
	if err != nil {
		return nil, stateError(err, current)
	}
	result, err := current.group.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	resp, err := mvcc.DecodePrewrite(result)
	if err != nil {
		return nil, stateError(err, current)
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) FinishPrimary(ctx context.Context, req *connect.Request[cluster.FinishPrimaryRequest]) (*connect.Response[cluster.FinishPrimaryResponse], error) {
	if req.Msg.GetRollback().GetMode() == cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED {
		if _, err := permit(ctx, "store"); err != nil {
			return nil, err
		}
		return n.finishExpiredPrimary(ctx, req.Msg)
	} else {
		id, err := permit(ctx, "gateway")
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
	result, err := current.group.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	resp, err := mvcc.DecodeFinishPrimary(result)
	if err != nil {
		return nil, stateError(err, current)
	}
	if resp.GetStatus().GetPending() == nil {
		n.txnRecovery.forget(current, req.Msg.Transaction)
	}
	return connect.NewResponse(resp), nil
}

func (n *Node) GetPrimaryStatus(ctx context.Context, req *connect.Request[cluster.GetPrimaryStatusRequest]) (*connect.Response[cluster.GetPrimaryStatusResponse], error) {
	if _, err := permit(ctx, "gateway", "store"); err != nil {
		return nil, err
	}
	current, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	pin, err := n.read(ctx, current, req.Msg)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	resp, err := pin.PrimaryStatus(ctx, req.Msg)
	if err != nil {
		return nil, stateError(err, current)
	}
	return connect.NewResponse(resp), nil
}

func requireCoordinator(txn *cluster.TxnRef, authenticatedID string) error {
	if txn == nil {
		return rpcError(connect.CodeInvalidArgument, "transaction reference is required")
	}
	if txn.CoordinatorId != authenticatedID {
		return rpcError(connect.CodePermissionDenied, "coordinator does not match the authenticated Gateway")
	}
	return nil
}
