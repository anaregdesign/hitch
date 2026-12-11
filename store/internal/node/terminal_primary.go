package node

import (
	"context"
	"slices"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const batchResolveOperation = "batch_resolve_locks"

func (n *Node) validateExactReadReplica(current *raftReplica, target *cluster.ShardTarget) error {
	if err := n.validateCurrentReadReplica(current, target); err != nil {
		return err
	}
	if !proto.Equal(target, current.shardState.Target()) {
		return routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, current)
	}
	return nil
}

func (n *Node) GetTerminalPrimaryStatus(ctx context.Context, req *connect.Request[cluster.GetTerminalPrimaryStatusRequest]) (_ *connect.Response[cluster.GetTerminalPrimaryStatusResponse], err error) {
	if !n.cfg.ResolveTerminalIntentsOnRead && !n.cfg.BatchTerminalResolution {
		return nil, rpcError(connect.CodeUnimplemented, "terminal-only primary status is unavailable")
	}
	if _, err := permit(ctx, identity.StoreRole); err != nil {
		return nil, err
	}
	start := n.terminalTrialStart()
	defer func() {
		source := "local"
		if req.Peer().Addr != "" {
			source = "rpc"
		}
		n.traceTerminalRead(start, "batch_get_terminal_primary", "batch_primary_rpc", source, req.Msg.GetTarget().GetShardId(), nil, len(req.Msg.GetTransactions()), err)
	}()
	reply, err := n.terminalPrimaryStatuses(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(reply), nil
}

func (n *Node) terminalPrimaryStatuses(ctx context.Context, req *cluster.GetTerminalPrimaryStatusRequest) (*cluster.GetTerminalPrimaryStatusResponse, error) {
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
		// Absence on a follower is not authoritative. Let the current leader
		// catch up to its quorum-confirmed index without advancing a durable fence.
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
	results := make([]*cluster.TerminalPrimaryResult, len(statuses))
	for i, status := range statuses {
		results[i] = &cluster.TerminalPrimaryResult{Status: status}
	}
	return &cluster.GetTerminalPrimaryStatusResponse{Results: results}, nil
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
		position := mvcc.PhysicalPosition(txn.Keyspace, txn.PrimaryKey)
		for j := range groups {
			group := &groups[j]
			if len(group.txn) < mvcc.MaxTerminalBatch && mvcc.Contains(group.first.route.Range, position) {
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

func (n *Node) queryTerminalPrimaryGroup(ctx context.Context, first txnOwnerRoute, txns []*cluster.TxnRef) ([]*cluster.TerminalPrimaryResult, error) {
	leader := txns[0]
	return callTxnOwner(ctx, n, txnPrimaryStatus, leader.Keyspace, leader.PrimaryKey, first,
		func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) ([]*cluster.TerminalPrimaryResult, error) {
			for _, txn := range txns {
				if !mvcc.Contains(route.Range, mvcc.PhysicalPosition(txn.Keyspace, txn.PrimaryKey)) {
					return nil, rpcError(connect.CodeAborted, "primary owners no longer share a shard")
				}
			}
			req := &cluster.GetTerminalPrimaryStatusRequest{Target: route.Target, Transactions: txns}
			var msg *cluster.GetTerminalPrimaryStatusResponse
			var err error
			if remote == nil {
				if !n.cfg.ResolveTerminalIntentsOnRead && !n.cfg.BatchTerminalResolution {
					return nil, rpcError(connect.CodeUnimplemented, "terminal-only primary status is unavailable")
				}
				msg, err = n.terminalPrimaryStatuses(ctx, req)
			} else {
				var resp *connect.Response[cluster.GetTerminalPrimaryStatusResponse]
				resp, err = remote.txn.GetTerminalPrimaryStatus(ctx, connect.NewRequest(req))
				if err == nil {
					msg = resp.Msg
				}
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
		physical := mvcc.PhysicalPosition(txn.Keyspace, txn.PrimaryKey)
		if target := n.catalog.TryLookup(physical).GetTarget(); target != nil {
			if local := n.localReplica(target.ShardId); local != nil && local.shardState != nil {
				if status, err := local.shardState.TerminalPrimary(ctx, target, txn); err == nil && status != nil {
					return status, nil
				}
			}
		}
	}
	return callTxnOwner(ctx, n, txnPrimaryStatus, txn.Keyspace, txn.PrimaryKey, txnOwnerRoute{},
		func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*cluster.PrimaryStatus, error) {
			request := connect.NewRequest(&cluster.GetTerminalPrimaryStatusRequest{
				Target:       route.Target,
				Transactions: []*cluster.TxnRef{txn},
			})
			var result *connect.Response[cluster.GetTerminalPrimaryStatusResponse]
			var err error
			if remote == nil {
				source = "local"
				result, err = n.GetTerminalPrimaryStatus(n.storeCaller(ctx), request)
			} else {
				source = "rpc"
				result, err = remote.txn.GetTerminalPrimaryStatus(ctx, request)
			}
			if err != nil {
				return nil, err
			}
			if len(result.Msg.GetResults()) != 1 {
				return nil, rpcError(connect.CodeDataLoss, "terminal-only primary status returned an invalid result count")
			}
			status := result.Msg.Results[0].GetStatus()
			if status != nil && status.GetCommitted() == nil && status.GetRolledBack() == nil {
				return nil, rpcError(connect.CodeDataLoss, "terminal-only primary status returned a nonterminal decision")
			}
			return status, nil
		})
}
