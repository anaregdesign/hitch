package node

import (
	"bytes"
	"context"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const transactionRPCBudget = 3 * time.Second

type txnRouteOperation int

const (
	txnPrimaryStatus txnRouteOperation = iota
	txnResolveLocks
	txnMessaging
	txnRouteOperations
)

type txnRouteOutcome int

const (
	txnHintSuccess txnRouteOutcome = iota
	txnHintFailed
	txnCatalogFallback
	txnRouteOutcomes
)

var txnRouteHintBudgets = [txnRouteOperations]time.Duration{
	txnPrimaryStatus: 100 * time.Millisecond,
	txnMessaging:     500 * time.Millisecond,
	txnResolveLocks:  200 * time.Millisecond, // Resolution also checks primary status.
}

func (n *Node) storeCaller(ctx context.Context) context.Context {
	return context.WithValue(ctx, callerIdentityKey{}, identity.Store(n.cfg.StoreID))
}

func (n *Node) lookupPrimary(ctx context.Context, txn *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
	if err := n.checkRecoveryRef(txn); err != nil {
		return nil, err
	}
	return callTxnOwner(ctx, n, txnPrimaryStatus, txn.Keyspace, txn.PrimaryKey, txnOwnerRoute{},
		func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*cluster.PrimaryStatus, error) {
			request := connect.NewRequest(&cluster.GetPrimaryStatusRequest{Target: route.Target, Transaction: txn})
			var response *connect.Response[cluster.GetPrimaryStatusResponse]
			var err error
			if remote == nil {
				response, err = n.GetPrimaryStatus(n.storeCaller(ctx), request)
			} else {
				response, err = remote.txn.GetPrimaryStatus(ctx, request)
			}
			if err != nil {
				return nil, err
			}
			if status := response.Msg.GetStatus(); status.GetState() != nil {
				return status, nil
			}
			return nil, rpcError(connect.CodeDataLoss, "primary owner returned no transaction status")
		})
}

func (n *Node) ResolveLocks(ctx context.Context, req *connect.Request[cluster.ResolveLocksRequest]) (_ *connect.Response[cluster.ResolveLocksResponse], err error) {
	id, err := permit(ctx, identity.CoordinatorRole, identity.StoreRole)
	if err != nil {
		return nil, err
	}
	entries := req.Msg.GetEntries()
	if len(entries) == 0 {
		return nil, rpcError(connect.CodeInvalidArgument, "missing resolution entries")
	}
	if len(entries) > mvcc.MaxTerminalBatch {
		return nil, stateError(mvcc.ErrTooLarge, nil)
	}
	for _, entry := range entries {
		if entry == nil {
			return nil, rpcError(connect.CodeInvalidArgument, "nil resolution entry")
		}
		txn := entry.GetTransaction()
		if id.Role == identity.CoordinatorRole {
			if err := requireCoordinator(txn, id.ID); err != nil {
				return nil, err
			}
		}
		if pushed := entry.GetPushedPrimaryStatus(); pushed.GetCommitted() != nil &&
			pushed.GetCommitted().GetCommitTs() <= txn.GetStartTs() {
			return nil, rpcError(connect.CodeInvalidArgument, "invalid pushed commit timestamp")
		}
	}
	if len(entries) > 1 {
		start := n.terminalTrialStart()
		defer func() {
			source := "local"
			if req.Peer().Addr != "" {
				source = "rpc"
			}
			n.traceTerminalRead(start, batchResolveOperation, "batch_resolve_rpc", source, req.Msg.GetTarget().GetShardId(), nil, len(entries), err)
		}()
	}
	ctx, cancel := context.WithTimeout(ctx, transactionRPCBudget)
	defer cancel()
	current, err := n.routeTarget(req.Msg.GetTarget())
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if err := n.checkRecoveryRef(entry.GetTransaction()); err != nil {
			return nil, err
		}
		keys := entry.GetKeys()
		if len(keys) == 0 || len(keys) > mvcc.MaxOperations {
			return nil, rpcError(connect.CodeInvalidArgument, "invalid resolution key count")
		}
	}
	if n.cfg.BatchTerminalResolution || len(entries) > 1 {
		if err := current.shardState.CheckBatchResolution(req.Msg); err != nil {
			return nil, stateError(err, current)
		}
	}
	if n.cfg.BatchTerminalResolution {
		op := resolveLocksOperation
		if len(entries) > 1 {
			op = batchResolveOperation
		}
		if err := n.resolveTerminalItems(ctx, current, req.Msg.Target, entries, op, false); err != nil {
			return nil, err
		}
		return connect.NewResponse(new(cluster.ResolveLocksResponse)), nil
	}
	if n.cfg.ResolveTerminalIntentsOnRead {
		for _, entry := range entries {
			single := &cluster.ResolveLocksRequest{Target: req.Msg.Target, Entries: []*cluster.ResolveLocksEntry{entry}}
			if err := n.resolveTerminalBatch(ctx, current, single, resolveLocksOperation); err != nil {
				return nil, err
			}
		}
		return connect.NewResponse(new(cluster.ResolveLocksResponse)), nil
	}
	var last *cluster.ResolveLocksResponse
	for _, entry := range entries {
		txn := entry.GetTransaction()
		var status *cluster.PrimaryStatus
		if _, ok := mvcc.TerminalDecisionCommitTs(txn, entry.GetPushedPrimaryStatus()); ok {
			status = entry.GetPushedPrimaryStatus()
		} else {
			status, err = n.lookupPrimary(ctx, txn)
			if err != nil {
				return nil, err
			}
			if status.GetCommitted() == nil && status.GetRolledBack() == nil {
				return nil, rpcError(connect.CodeUnavailable, "primary has no durable terminal decision")
			}
		}
		last, err = n.proposeResolution(ctx, current, mvcc.SingleResolveRequest(req.Msg.Target, txn, entry.Keys), status)
		if err != nil {
			return nil, err
		}
	}
	return connect.NewResponse(last), nil
}

func (n *Node) proposeResolution(ctx context.Context, current *raftReplica, request *cluster.ResolveLocksRequest, status *cluster.PrimaryStatus) (*cluster.ResolveLocksResponse, error) {
	command, err := mvcc.ResolveCommand(request, status)
	if err != nil {
		return nil, stateError(err, current)
	}
	result, err := current.raft.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	response, err := mvcc.DecodeResolve(result)
	if err != nil {
		return nil, stateError(err, current)
	}
	return response, nil
}

// resolveSecondaryBatch advances one participant range. Each retry locates
// the first unresolved key again, so split ranges can reduce the batch.
func (n *Node) resolveSecondaryBatch(ctx context.Context, txn *cluster.TxnRef, keys [][]byte) (int, error) {
	return n.resolveSecondaryBatchVia(ctx, txn, keys, nil, txnOwnerRoute{})
}

func (n *Node) resolveSecondaryBatchVia(ctx context.Context, txn *cluster.TxnRef, keys [][]byte, status *cluster.PrimaryStatus, first txnOwnerRoute) (int, error) {
	return callTxnOwner(ctx, n, txnResolveLocks, txn.Keyspace, keys[0], first,
		func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (int, error) {
			batch, _ := recoveryRangeKeys(txn.Keyspace, route.Range, keys)
			request := connect.NewRequest(&cluster.ResolveLocksRequest{
				Target: route.Target,
				Entries: []*cluster.ResolveLocksEntry{{
					Transaction:         txn,
					Keys:                batch,
					PushedPrimaryStatus: status,
				}},
			})
			var err error
			if remote == nil {
				_, err = n.ResolveLocks(n.storeCaller(ctx), request)
			} else {
				_, err = remote.txn.ResolveLocks(ctx, request)
			}
			return len(batch), err
		})
}

func recoveryRangeKeys(keyspace string, bounds *cluster.PhysicalKeyRange, keys [][]byte) (owned, remaining [][]byte) {
	// Manifests are stored in key order. A contiguous prefix permits recovery
	// to retain only an offset between activations rather than a copy of keys.
	for i, key := range keys {
		if !mvcc.Contains(bounds, mvcc.PhysicalPosition(keyspace, key)) {
			return keys[:i], keys[i:]
		}
	}
	return keys, nil
}

func (n *Node) checkRecoveryRef(txn *cluster.TxnRef) error {
	if txn.GetStartTs() == 0 || !mvcc.ValidKeyspace(txn.GetKeyspace()) || len(txn.GetPrimaryKey()) == 0 ||
		len(txn.GetPrimaryKey()) > mvcc.MaxKeyBytes || len(txn.GetCoordinatorId()) == 0 || len(txn.GetCoordinatorId()) > 256 {
		return rpcError(connect.CodeInvalidArgument, "invalid transaction reference")
	}
	if !bytes.Equal(txn.ClusterIncarnation, n.cfg.Incarnation) {
		return rpcError(connect.CodeFailedPrecondition, "different cluster incarnation")
	}
	return nil
}

type txnOwnerRoute struct {
	route       *cluster.ShardRoute
	peer        *storePeer
	fromCatalog bool
}

func callTxnOwner[T any](ctx context.Context, n *Node, operation txnRouteOperation, keyspace string, key []byte, first txnOwnerRoute,
	invoke func(context.Context, *cluster.ShardRoute, *storePeer) (T, error),
) (T, error) {
	var result T
	var failure error
	ctx, cancel := context.WithTimeout(ctx, transactionRPCBudget)
	defer cancel()
	if !mvcc.ValidKeyspace(keyspace) || len(key) == 0 {
		return result, rpcError(connect.CodeInvalidArgument, "invalid transaction key")
	}
	physicalKey := mvcc.PhysicalPosition(keyspace, key)
	if !mvcc.ValidPhysicalPosition(physicalKey) {
		return result, rpcError(connect.CodeInvalidArgument, "invalid transaction key")
	}
	if first.route == nil && ctx.Err() == nil {
		first.route, first.peer = n.txnRouteHint(physicalKey)
	}
	if !first.fromCatalog && first.route != nil && ctx.Err() == nil {
		hop, cancel := context.WithTimeout(ctx, txnRouteHintBudgets[operation])
		got, err := invoke(hop, first.route, first.peer)
		cancel()
		if err == nil {
			n.txnRecovery.routes[operation][txnHintSuccess].Add(1)
			return got, nil
		}
		n.txnRecovery.routes[operation][txnHintFailed].Add(1)
		// The receiver verifies ownership before applying any changes.
		// If its response is lost, resolution can be safely repeated.
	}
	if ctx.Err() == nil {
		n.txnRecovery.routes[operation][txnCatalogFallback].Add(1)
	}
	const routeTries = 3
	for attempt := 0; attempt < routeTries && ctx.Err() == nil; attempt++ {
		route := first.route
		var err error
		if attempt != 0 || !first.fromCatalog {
			route, err = n.lookupTxnRoute(ctx, physicalKey)
			if err != nil {
				failure = err
				continue
			}
		}
		for _, replica := range n.txnReplicas(route) {
			if ctx.Err() != nil {
				break
			}
			remote, available := n.txnPeer(replica)
			if !available {
				continue
			}
			hop, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
			result, err = invoke(hop, route, remote)
			cancel()
			if err == nil {
				return result, nil
			}
			switch connect.CodeOf(err) {
			case connect.CodePermissionDenied, connect.CodeInvalidArgument, connect.CodeResourceExhausted,
				connect.CodeDataLoss, connect.CodeAborted:
				return result, err
			}
			failure = err
		}
		if attempt+1 < routeTries {
			delay := time.NewTimer(15 * time.Millisecond)
			select {
			case <-delay.C:
			case <-ctx.Done():
				delay.Stop()
			}
		}
	}
	if ctx.Err() != nil {
		return result, proposalError(ctx.Err())
	}
	if failure != nil {
		return result, failure
	}
	return result, rpcError(connect.CodeUnavailable, "transaction shard leader is unavailable")
}

func (n *Node) txnRouteHint(physicalKey []byte) (*cluster.ShardRoute, *storePeer) {
	if n.catalog == nil {
		return nil, nil
	}
	route := n.catalog.TryLookup(physicalKey)
	if route.GetTarget().GetShardId() <= catalogGroupID || route.GetRange() == nil ||
		!bytes.Equal(route.Target.ClusterIncarnation, n.cfg.Incarnation) || !mvcc.Contains(route.Range, physicalKey) {
		return nil, nil
	}
	// An applied route may be stale during a move or split. Use only known
	// peers and a single candidate. The receiver verifies the current target.
	for _, replica := range n.txnReplicas(route) {
		if remote, available := n.txnPeer(replica); available {
			return route, remote
		}
	}
	return nil, nil
}

func (n *Node) txnPeer(replica *cluster.ShardReplica) (*storePeer, bool) {
	id := replica.Store.StoreId
	if id == n.cfg.StoreID {
		return nil, true
	}
	remote := n.storePeer(id)
	return remote, remote != nil
}

func (n *Node) lookupTxnRoute(ctx context.Context, physicalKey []byte) (*cluster.ShardRoute, error) {
	request := &cluster.LookupShardRequest{PhysicalKey: physicalKey}
	if current := n.localReplica(catalogGroupID); current != nil && current.raft.IsLeader() {
		query, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		response, err := n.LookupShard(n.storeCaller(query), connect.NewRequest(request))
		cancel()
		if err == nil {
			return n.acceptTxnRoute(physicalKey, response.Msg.GetRoute())
		}
	}
	for _, current := range n.catalogSeedStores() {
		if ctx.Err() != nil {
			break
		}
		query, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		response, err := current.placement.LookupShard(query, connect.NewRequest(request))
		cancel()
		if err == nil {
			return n.acceptTxnRoute(physicalKey, response.Msg.GetRoute())
		}
	}
	return nil, rpcError(connect.CodeUnavailable, "catalog is unavailable for transaction recovery")
}

func (n *Node) acceptTxnRoute(physicalKey []byte, route *cluster.ShardRoute) (*cluster.ShardRoute, error) {
	bounds := route.GetRange()
	if route.GetTarget().GetShardId() <= catalogGroupID || bounds == nil || !mvcc.Contains(bounds, physicalKey) {
		return nil, rpcError(connect.CodeDataLoss, "catalog returned an invalid transaction route")
	}
	if err := n.updateRoutePeers(route); err != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	}
	return route, nil
}

func (n *Node) txnReplicas(route *cluster.ShardRoute) []*cluster.ShardReplica {
	preferred := route.LeaderReplicaId
	if local := n.localReplica(route.GetTarget().GetShardId()); local != nil && local.raft.Leader() != 0 {
		preferred = local.raft.Leader()
	}
	replicas := make([]*cluster.ShardReplica, 0, len(route.Replicas))
	for _, replica := range route.Replicas {
		if replica.ReplicaId == preferred && !replica.Learner {
			replicas = append(replicas, replica)
			break
		}
	}
	for _, replica := range route.Replicas {
		if replica.ReplicaId != preferred && !replica.Learner {
			replicas = append(replicas, replica)
		}
	}
	return replicas
}

func (n *Node) finishExpiredPrimary(ctx context.Context, request *cluster.FinishPrimaryRequest) (*connect.Response[cluster.FinishPrimaryResponse], error) {
	ctx, cancel := context.WithTimeout(ctx, transactionRPCBudget)
	defer cancel()
	if err := n.checkRecoveryRef(request.GetTransaction()); err != nil {
		return nil, err
	}
	// A terminal lookup may answer without proposing a command.
	if err := mvcc.ValidateFinishPrimary(request); err != nil {
		return nil, stateError(err, nil)
	}
	current, err := n.routeTarget(request.GetTarget())
	if err != nil {
		return nil, err
	}
	state, err := current.raft.Status(ctx)
	if err != nil {
		return nil, proposalError(err)
	}
	if state.Lead != current.replicaID {
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, current)
	}
	terminal, err := current.shardState.TerminalPrimary(ctx, request.Target, request.Transaction)
	if err != nil {
		return nil, stateError(err, current)
	}
	if terminal != nil {
		n.txnRecovery.forget(current, request.Transaction)
		return connect.NewResponse(&cluster.FinishPrimaryResponse{Status: terminal}), nil
	}
	response, err := n.expirePending(ctx, current, request, state.GetTerm())
	if err != nil {
		return nil, err
	}
	if response.GetStatus().GetRolledBack() != nil || response.GetStatus().GetCommitted() != nil {
		n.notifyRecovery(current, request.Transaction)
	}
	return connect.NewResponse(response), nil
}

func (n *Node) expireRemotePrimary(ctx context.Context, txn *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
	if err := n.checkRecoveryRef(txn); err != nil {
		return nil, err
	}
	return callTxnOwner(ctx, n, txnPrimaryStatus, txn.Keyspace, txn.PrimaryKey, txnOwnerRoute{},
		func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*cluster.PrimaryStatus, error) {
			request := connect.NewRequest(&cluster.FinishPrimaryRequest{
				Target:      route.Target,
				Transaction: txn,
				Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
					Mode: cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED,
				}},
			})
			var response *connect.Response[cluster.FinishPrimaryResponse]
			var err error
			if remote == nil {
				response, err = n.FinishPrimary(n.storeCaller(ctx), request)
			} else {
				response, err = remote.txn.FinishPrimary(ctx, request)
			}
			if err != nil {
				return nil, err
			}
			if status := response.Msg.GetStatus(); status.GetState() != nil {
				return status, nil
			}
			return nil, rpcError(connect.CodeDataLoss, "primary owner returned no transaction status")
		})
}

func (n *Node) expirePending(ctx context.Context, current *raftReplica, request *cluster.FinishPrimaryRequest, term uint64) (*cluster.FinishPrimaryResponse, error) {
	if !n.txnRecovery.expired(current, request.Target, request.Transaction, term) {
		return &cluster.FinishPrimaryResponse{Status: &cluster.PrimaryStatus{
			State: &cluster.PrimaryStatus_Pending{Pending: new(cluster.Pending)},
		}}, nil
	}
	command, err := mvcc.FinishPrimaryCommand(request, true)
	if err != nil {
		return nil, stateError(err, current)
	}
	result, err := current.raft.ProposeIfTerm(ctx, term, command)
	if err != nil {
		return nil, proposalError(err)
	}
	response, err := mvcc.DecodeFinishPrimary(result)
	if err != nil {
		return nil, stateError(err, current)
	}
	if response.GetStatus().GetPending() == nil {
		n.txnRecovery.forget(current, request.Transaction)
		n.txnRecovery.expiryResolved.Add(1)
	}
	return response, nil
}
