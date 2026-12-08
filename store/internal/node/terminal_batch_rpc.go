package node

import (
	"context"
	"slices"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/terminalpb"
	"google.golang.org/protobuf/proto"
)

const (
	batchPrimaryPath      = "/internal/v1/transaction/BatchGetTerminalPrimaryStatus"
	batchResolvePath      = "/internal/v1/transaction/BatchResolveLocks"
	batchResolveOperation = "batch_resolve_locks"
)

func (n *Node) batchGetTerminalPrimaryStatus(ctx context.Context, req *connect.Request[terminalpb.PrimaryTransactions]) (_ *connect.Response[terminalpb.BatchTerminalPrimaryStatusResponse], err error) {
	if _, err := permit(ctx, identity.StoreRole); err != nil {
		return nil, err
	}
	start := n.terminalTrialStart()
	defer func() {
		n.traceTerminalRead(start, "batch_get_terminal_primary", "batch_primary_rpc", "rpc", req.Msg.GetTarget().GetShardId(), nil, len(req.Msg.GetTransactions()), err)
	}()
	reply, err := n.terminalPrimaryStatuses(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(reply), nil
}

func (n *Node) terminalPrimaryStatuses(ctx context.Context, req *terminalpb.PrimaryTransactions) (*terminalpb.BatchTerminalPrimaryStatusResponse, error) {
	if proto.Size(req) > mvcc.MaxCommandBytes {
		return nil, stateError(mvcc.ErrTooLarge, nil)
	}
	current, err := n.locateTarget(req.GetTarget())
	if err != nil {
		return nil, err
	}
	statuses, err := current.shardState.TerminalPrimaryBatch(ctx, req.Target, req.Transactions)
	if err != nil {
		return nil, stateError(err, current)
	}
	if slices.Contains(statuses, nil) {
		if !current.raft.IsLeader() {
			return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, current)
		}
		if _, err := current.raft.QuorumLeaderTerm(ctx); err != nil {
			return nil, proposalError(err)
		}
		if err := n.validateExactReadReplica(current, req.Target); err != nil {
			return nil, err
		}
		statuses, err = current.shardState.TerminalPrimaryBatch(ctx, req.Target, req.Transactions)
		if err != nil {
			return nil, stateError(err, current)
		}
	}
	if registered, err := n.locateTarget(req.Target); err != nil {
		return nil, err
	} else if registered != current {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD, nil)
	}
	results := make([]*terminalpb.TerminalPrimaryResult, len(statuses))
	for i, status := range statuses {
		results[i] = &terminalpb.TerminalPrimaryResult{Status: status}
	}
	return &terminalpb.BatchTerminalPrimaryStatusResponse{Results: results}, nil
}

type primaryStatusGroup struct {
	first txnOwnerRoute
	txn   []*cluster.TxnRef
	index []int
}

func (n *Node) lookupTerminalPrimaries(ctx context.Context, txns []*cluster.TxnRef, operation string, secondary uint64) ([]*cluster.PrimaryStatus, []error) {
	statuses := make([]*cluster.PrimaryStatus, len(txns))
	failures := make([]error, len(txns))
	var groups []primaryStatusGroup
next:
	for i, txn := range txns {
		if err := n.checkRecoveryRef(txn); err != nil {
			failures[i] = err
			continue
		}
		position := mvcc.PhysicalPosition(txn.KeyspaceId, txn.PrimaryKey)
		for j := range groups {
			group := &groups[j]
			if mvcc.Contains(group.first.route.Range, position) {
				group.txn = append(group.txn, txn)
				group.index = append(group.index, i)
				continue next
			}
		}
		route, peer := n.txnRouteHint(position)
		first := txnOwnerRoute{route: route, peer: peer}
		if route == nil {
			route, err := n.lookupTxnRoute(ctx, position)
			if err != nil {
				failures[i] = err
				continue
			}
			first = txnOwnerRoute{route: route, fromCatalog: true}
		}
		groups = append(groups, primaryStatusGroup{first, []*cluster.TxnRef{txn}, []int{i}})
	}
	for _, group := range groups {
		target := group.first.route.Target
		txns, indexes := group.txn, group.index
		if local := n.localReplica(target.ShardId); local != nil && local.shardState != nil &&
			proto.Equal(target, local.shardState.Target()) && !(group.first.peer == nil && local.raft.IsLeader()) {
			if found, err := local.shardState.TerminalPrimaryBatch(ctx, target, txns); err == nil {
				var missing []*cluster.TxnRef
				var positions []int
				for i, status := range found {
					if status == nil {
						missing, positions = append(missing, txns[i]), append(positions, indexes[i])
					} else if configured, err := n.locateTarget(target); err == nil && configured == local {
						statuses[indexes[i]] = status
					} else {
						missing, positions = append(missing, txns[i]), append(positions, indexes[i])
					}
				}
				txns, indexes = missing, positions
			}
		}
		if len(txns) == 0 {
			continue
		}
		start := n.terminalTrialStart()
		found, err := n.queryTerminalPrimaryGroup(ctx, group.first, txns)
		n.traceTerminalRead(start, operation, "batch_primary_query", "", secondary, txns[0], len(txns), err)
		for i, txn := range txns {
			if err == nil {
				statuses[indexes[i]] = found[i].GetStatus()
			} else {
				// A split or an unavailable peer may affect only one item.
				statuses[indexes[i]], failures[indexes[i]] = n.lookupTerminalPrimary(ctx, txn, secondary, operation)
			}
		}
	}
	return statuses, failures
}

func (n *Node) queryTerminalPrimaryGroup(ctx context.Context, first txnOwnerRoute, txns []*cluster.TxnRef) ([]*terminalpb.TerminalPrimaryResult, error) {
	leader := txns[0]
	return callTxnOwner(ctx, n, txnPrimaryStatus, leader.KeyspaceId, leader.PrimaryKey, first,
		func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) ([]*terminalpb.TerminalPrimaryResult, error) {
			for _, txn := range txns {
				if !mvcc.Contains(route.Range, mvcc.PhysicalPosition(txn.KeyspaceId, txn.PrimaryKey)) {
					return nil, rpcError(connect.CodeAborted, "primary owners no longer share a shard")
				}
			}
			req := &terminalpb.PrimaryTransactions{Target: route.Target, Transactions: txns}
			var msg *terminalpb.BatchTerminalPrimaryStatusResponse
			var err error
			if remote == nil {
				msg, err = n.terminalPrimaryStatuses(ctx, req)
			} else if remote.batchPrimary != nil {
				var resp *connect.Response[terminalpb.BatchTerminalPrimaryStatusResponse]
				resp, err = remote.batchPrimary.CallUnary(ctx, connect.NewRequest(req))
				if err == nil {
					msg = resp.Msg
				}
			} else {
				return nil, rpcError(connect.CodeUnimplemented, "batched terminal primary status is unavailable")
			}
			if err != nil {
				return nil, err
			}
			if len(msg.GetResults()) != len(txns) {
				return nil, rpcError(connect.CodeDataLoss, "invalid batched primary result count")
			}
			for i, r := range msg.Results {
				status := r.GetStatus()
				if status != nil && status.GetRolledBack() == nil &&
					status.GetCommitted().GetCommitTs() <= txns[i].StartTs {
					return nil, rpcError(connect.CodeDataLoss, "invalid terminal primary outcome")
				}
			}
			return msg.Results, nil
		})
}

func (n *Node) batchResolveLocks(ctx context.Context, req *connect.Request[terminalpb.BatchResolveLocksRequest]) (_ *connect.Response[terminalpb.BatchResolveLocksResponse], err error) {
	if _, err := permit(ctx, identity.StoreRole); err != nil {
		return nil, err
	}
	start := n.terminalTrialStart()
	defer func() {
		source := "local"
		if req.Peer().Addr != "" {
			source = "rpc"
		}
		n.traceTerminalRead(start, batchResolveOperation, "batch_resolve_rpc", source, req.Msg.GetTarget().GetShardId(), nil, len(req.Msg.GetItems()), err)
	}()
	ctx, cancel := context.WithTimeout(ctx, transactionRPCBudget)
	defer cancel()
	current, err := n.routeTarget(req.Msg.GetTarget())
	if err != nil {
		return nil, err
	}
	if err := current.shardState.CheckBatchResolution(req.Msg); err != nil {
		return nil, stateError(err, current)
	}
	if err := n.resolveTerminalItems(ctx, current, req.Msg.Target, req.Msg.Items, batchResolveOperation, false); err != nil {
		return nil, err
	}
	return connect.NewResponse(new(terminalpb.BatchResolveLocksResponse)), nil
}
