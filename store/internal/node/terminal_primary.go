package node

import (
	"context"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

// A distinct internal procedure is required: an older Store would silently
// ignore a header on GetPrimaryStatus and propose a fence for a speculative probe.
const terminalPrimaryPath = "/internal/v1/transaction/GetTerminalPrimaryStatus"

func (n *Node) validateExactReadReplica(current *raftReplica, target *cluster.ShardTarget) error {
	if err := n.validateCurrentReadReplica(current, target); err != nil {
		return err
	}
	if !proto.Equal(target, current.shardState.Target()) {
		return routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, current)
	}
	return nil
}

func (n *Node) getTerminalPrimaryStatus(ctx context.Context, req *connect.Request[cluster.GetPrimaryStatusRequest]) (*connect.Response[cluster.GetPrimaryStatusResponse], error) {
	if _, err := permit(ctx, identity.StoreRole); err != nil {
		return nil, err
	}
	target, txn := req.Msg.GetTarget(), req.Msg.GetTransaction()
	current, err := n.locateTarget(target)
	if err != nil {
		return nil, err
	}
	status, err := current.shardState.TerminalPrimary(ctx, target, txn)
	if err != nil {
		return nil, stateError(err, current)
	}
	if status != nil {
		return connect.NewResponse(&cluster.GetPrimaryStatusResponse{Status: status}), nil
	}
	if !current.raft.IsLeader() {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, current)
	}
	// Absence on a follower is not authoritative. Let the current leader
	// catch up to its quorum-confirmed index without advancing a durable fence.
	if _, err := current.raft.QuorumLeaderTerm(ctx); err != nil {
		return nil, proposalError(err)
	}
	if err := n.validateExactReadReplica(current, target); err != nil {
		return nil, err
	}
	status, err = current.shardState.TerminalPrimary(ctx, target, txn)
	if err != nil {
		return nil, stateError(err, current)
	}
	return connect.NewResponse(&cluster.GetPrimaryStatusResponse{Status: status}), nil
}

func (n *Node) lookupTerminalPrimary(ctx context.Context, txn *cluster.TxnRef, group uint64, operation string) (status *cluster.PrimaryStatus, err error) {
	start := n.terminalTrialStart()
	source := "local"
	defer func() {
		outcome := "primary_terminal"
		if status == nil {
			outcome = "primary_nonterminal"
		}
		if err != nil {
			outcome = "primary_error"
		}
		n.traceTerminalRead(start, operation, outcome, source, group, txn, 1, err)
	}()
	if err := n.checkRecoveryRef(txn); err != nil {
		return nil, err
	}
	if n.catalog != nil {
		physical := mvcc.PhysicalPosition(txn.KeyspaceId, txn.PrimaryKey)
		if target := n.catalog.TryLookup(physical).GetTarget(); target != nil {
			if local := n.localReplica(target.ShardId); local != nil && local.shardState != nil {
				if status, err := local.shardState.TerminalPrimary(ctx, target, txn); err == nil && status != nil {
					return status, nil
				}
			}
		}
	}
	return callTxnOwner(ctx, n, txnPrimaryStatus, txn.KeyspaceId, txn.PrimaryKey, txnOwnerRoute{},
		func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*cluster.PrimaryStatus, error) {
			request := connect.NewRequest(&cluster.GetPrimaryStatusRequest{Target: route.Target, Transaction: txn})
			var result *connect.Response[cluster.GetPrimaryStatusResponse]
			var err error
			if remote == nil {
				source = "local"
				result, err = n.getTerminalPrimaryStatus(n.storeCaller(ctx), request)
			} else if remote.terminal != nil {
				source = "rpc"
				result, err = remote.terminal.CallUnary(ctx, request)
			} else {
				return nil, rpcError(connect.CodeUnimplemented, "terminal-only primary status is unavailable")
			}
			if err != nil {
				return nil, err
			}
			status := result.Msg.GetStatus()
			if status != nil && status.GetCommitted() == nil && status.GetRolledBack() == nil {
				return nil, rpcError(connect.CodeDataLoss, "terminal-only primary status returned a nonterminal decision")
			}
			return status, nil
		})
}
