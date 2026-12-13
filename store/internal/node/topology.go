package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func topologyError(err error) error {
	switch {
	case errors.Is(err, catalog.ErrInvalid):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, catalog.ErrAlreadyExists):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, catalog.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, catalog.ErrStoreNotRegistered), errors.Is(err, catalog.ErrUnauthorized):
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, catalog.ErrIncarnation), errors.Is(err, catalog.ErrBusy), errors.Is(err, catalog.ErrStale),
		errors.Is(err, catalog.ErrProtocolUnsupported), errors.Is(err, catalog.ErrProtocolDowngrade),
		errors.Is(err, catalog.ErrBackupPinExpired):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, catalog.ErrAutomaticBudget):
		return connect.NewError(connect.CodeResourceExhausted, err)
	default:
		return proposalError(err)
	}
}

func (n *Node) LookupShard(ctx context.Context, req *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
	if _, err := permit(ctx, identity.CoordinatorRole, identity.StoreRole, identity.OperatorRole); err != nil {
		return nil, err
	}
	if !mvcc.ValidPhysicalPosition(req.Msg.PhysicalKey) {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid physical position")
	}
	if err := n.catalogBarrier(ctx); err != nil {
		return nil, err
	}
	route := n.catalog.Lookup(req.Msg.PhysicalKey)
	if route == nil {
		return nil, rpcError(connect.CodeUnavailable, "catalog route unavailable")
	}
	if local := n.localReplica(route.Target.ShardId); local != nil {
		route.LeaderReplicaId = local.raft.Leader()
	}
	activeVer := n.catalog.ActiveProtocolVersion()
	n.observeActiveProtocol(activeVer)
	return connect.NewResponse(&cluster.LookupShardResponse{
		Route:                 route,
		ActiveProtocolVersion: activeVer,
	}), nil
}

func (n *Node) catalogBarrier(ctx context.Context) error {
	local := n.localReplica(catalogGroupID)
	if n.isShuttingDown() || local == nil || !local.raft.IsLeader() {
		return rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	if err := local.raft.QuorumReadBarrier(ctx); err != nil {
		return proposalError(err)
	}
	return nil
}

func (n *Node) SubmitTopologyChange(ctx context.Context, req *connect.Request[cluster.SubmitTopologyChangeRequest]) (*connect.Response[cluster.SubmitTopologyChangeResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	local := n.localReplica(catalogGroupID)
	if local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	command, err := catalog.SubmitCommand(req.Msg)
	if err != nil {
		return nil, topologyError(err)
	}
	if endpoint := req.Msg.GetRegisterStore(); endpoint != nil && n.catalog.Store(endpoint.StoreId) == nil {
		if err := n.verifyStore(ctx, endpoint); err != nil {
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		}
	}
	applied, err := local.raft.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	output, err := catalog.DecodeSubmit(applied)
	if err != nil {
		return nil, topologyError(err)
	}
	return connect.NewResponse(output), nil
}

func (n *Node) verifyStore(ctx context.Context, endpoint *cluster.StoreEndpoint) error {
	origin, err := url.Parse(endpoint.Origin)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
		origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" || endpoint.StoreId == 0 {
		return errors.New("invalid HTTPS Store endpoint")
	}
	port := origin.Port()
	if port == "" {
		port = "443"
	}
	dialer := tls.Dialer{
		NetDialer: &net.Dialer{Timeout: 2 * time.Second},
		Config:    n.credentials.ClientTLS(identity.Store(endpoint.StoreId)),
	}
	connection, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(origin.Hostname(), port))
	if err != nil {
		return fmt.Errorf("verify registered Store identity: %w", err)
	}
	return connection.Close()
}

func (n *Node) GetTopologyChange(ctx context.Context, req *connect.Request[cluster.GetTopologyChangeRequest]) (*connect.Response[cluster.GetTopologyChangeResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	if err := n.catalogBarrier(ctx); err != nil {
		return nil, err
	}
	state, err := n.catalog.Operation(req.Msg.Id)
	if err != nil {
		return nil, topologyError(err)
	}
	return connect.NewResponse(&cluster.GetTopologyChangeResponse{Operation: state}), nil
}

func (n *Node) ReconcileStore(ctx context.Context, req *connect.Request[cluster.ReconcileStoreRequest]) (*connect.Response[cluster.ReconcileStoreResponse], error) {
	id, err := permit(ctx, identity.StoreRole)
	if err != nil {
		return nil, err
	}
	if id != identity.Store(req.Msg.StoreId) {
		return nil, rpcError(connect.CodePermissionDenied, "reconciliation Store identity does not match the caller")
	}
	if !bytes.Equal(req.Msg.ClusterIncarnation, n.cfg.Incarnation) {
		return nil, rpcError(connect.CodeFailedPrecondition, "different cluster incarnation")
	}
	// Refuse incompatible replicas before recording contact or assigning work.
	caps := req.Msg.Capabilities
	if caps.GetMinStorageFormat() != storeCompatibility || caps.GetMaxStorageFormat() != storeCompatibility {
		return nil, rpcError(connect.CodeFailedPrecondition, "incompatible Store storage format")
	}
	local := n.localReplica(catalogGroupID)
	if local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	nowUnixMs := uint64(time.Now().UnixMilli())
	if req.Msg.Completed == nil {
		if err := n.catalogBarrier(ctx); err != nil {
			return nil, err
		}
		if n.catalog.HasExpiredBackupPins(nowUnixMs) {
			if reclaimCmd, cmdErr := catalog.ReclaimExpiredBackupsCommand(n.cfg.Incarnation, nowUnixMs); cmdErr == nil {
				if applied, propErr := local.raft.Propose(ctx, reclaimCmd); propErr == nil {
					_ = catalog.DecodeReclaimExpiredBackups(applied)
				}
			}
		}
		step, activeVer, needsPersist, err := n.catalog.ReconcileState(req.Msg.StoreId, req.Msg.Capabilities)
		if err != nil {
			return nil, topologyError(err)
		}
		needsPersist = needsPersist || n.catalog.AppliedBackupHoldChanged(req.Msg.StoreId, req.Msg.AppliedBackupHoldTs)
		if !needsPersist {
			minBackupTs := n.catalog.MinActiveBackupTs(nowUnixMs)
			n.recordStoreContact(req.Msg.StoreId, time.Now())
			n.observeActiveProtocol(activeVer)
			return connect.NewResponse(&cluster.ReconcileStoreResponse{
				Step:                  step,
				ActiveProtocolVersion: activeVer,
				MinActiveBackupTs:     minBackupTs,
			}), nil
		}
	} else if n.catalog.HasExpiredBackupPins(nowUnixMs) {
		if reclaimCmd, cmdErr := catalog.ReclaimExpiredBackupsCommand(n.cfg.Incarnation, nowUnixMs); cmdErr == nil {
			if applied, propErr := local.raft.Propose(ctx, reclaimCmd); propErr == nil {
				_ = catalog.DecodeReclaimExpiredBackups(applied)
			}
		}
	}
	command, err := catalog.ReconcileCommand(req.Msg)
	if err != nil {
		return nil, topologyError(err)
	}
	applied, err := local.raft.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	output, err := catalog.DecodeReconcile(applied)
	if err != nil {
		return nil, topologyError(err)
	}
	n.recordStoreContact(req.Msg.StoreId, time.Now())
	n.observeActiveProtocol(output.ActiveProtocolVersion)
	return connect.NewResponse(output), nil
}

func (n *Node) startTopology() {
	n.worker.Go(func() {
		timer := time.NewTicker(150 * time.Millisecond)
		defer timer.Stop()
		var completed *cluster.TopologyStepId
		var retry *cluster.TopologyStepId
		var retryAt time.Time
		var refreshed time.Time
		for {
			select {
			case <-n.ctx.Done():
				return
			case <-timer.C:
			}
			ctx, cancel := context.WithTimeout(n.ctx, 4*time.Second)
			step, err := n.pollTopology(ctx, completed)
			if err == nil {
				completed = nil
				if step != nil && (!proto.Equal(retry, step.Id) || !time.Now().Before(retryAt)) {
					completed = n.executeTopology(ctx, step)
					if catalog.IsSplitDeferral(completed.GetKind()) {
						retry, retryAt = step.Id, time.Now().Add(splitRetryDelay)
					} else if catalog.IsMergeDeferral(completed.GetKind()) {
						retry, retryAt = step.Id, time.Now().Add(mergeQuiesceRetryDelay)
					}
				}
			} else if connect.CodeOf(err) == connect.CodeFailedPrecondition ||
				connect.CodeOf(err) == connect.CodeNotFound {
				completed = nil
			}
			if time.Since(refreshed) >= time.Second && ctx.Err() == nil {
				n.refreshObservedRoutes(ctx)
				refreshed = time.Now()
			}
			cancel()
		}
	})
}

func (n *Node) pollTopology(ctx context.Context, completed *cluster.TopologyStepId) (*cluster.TopologyStep, error) {
	resp, err := n.reconcileWithCatalog(ctx, completed)
	if err != nil {
		return nil, err
	}
	return resp.GetStep(), nil
}

func (n *Node) refreshBackupHold(ctx context.Context) (uint64, error) {
	resp, err := n.reconcileWithCatalog(ctx, nil)
	if err != nil {
		return 0, err
	}
	return resp.GetMinActiveBackupTs(), nil
}

func (n *Node) reconcileWithCatalog(ctx context.Context, completed *cluster.TopologyStepId) (*cluster.ReconcileStoreResponse, error) {
	request := &cluster.ReconcileStoreRequest{
		StoreId:             n.cfg.StoreID,
		ClusterIncarnation:  n.cfg.Incarnation,
		Completed:           completed,
		Capabilities:        n.storeCapabilities(),
		AppliedBackupHoldTs: n.appliedBackupHoldTs.Load(),
	}
	if local := n.localReplica(catalogGroupID); local != nil && local.raft.IsLeader() {
		response, err := n.ReconcileStore(context.WithValue(ctx, callerIdentityKey{}, identity.Store(n.cfg.StoreID)), connect.NewRequest(request))
		if err != nil {
			return nil, err
		}
		n.observeActiveProtocol(response.Msg.GetActiveProtocolVersion())
		n.appliedBackupHoldTs.Store(response.Msg.GetMinActiveBackupTs())
		return response.Msg, nil
	}
	var failure error
	for _, peer := range n.catalogSeedStores() {
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		response, err := peer.placement.ReconcileStore(hop, connect.NewRequest(request))
		cancel()
		if err == nil {
			n.observeActiveProtocol(response.Msg.GetActiveProtocolVersion())
			n.appliedBackupHoldTs.Store(response.Msg.GetMinActiveBackupTs())
			return response.Msg, nil
		}
		failure = errors.Join(failure, err)
	}
	return nil, proposalError(failure)
}

func (n *Node) executeTopology(ctx context.Context, step *cluster.TopologyStep) *cluster.TopologyStepId {
	if step.GetId() == nil || step.GetSource().GetTarget() == nil {
		return nil
	}
	if step.Id.Kind == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_RETIRE_MERGE_SOURCE {
		return n.retireMergeSource(step)
	}
	if err := n.ObserveRoute(step.Source); err != nil {
		return nil
	}
	parent := n.localReplica(step.Source.Target.ShardId)
	switch step.Id.Kind {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT:
		if parent == nil || !parent.raft.IsLeader() {
			return nil
		}
		return n.splitFence(parent, step)
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_BOOTSTRAP_CHILD:
		childRoute := step.GetChild()
		if parent == nil || childRoute == nil {
			return nil
		}
		child := n.localReplica(childRoute.Target.ShardId)
		if child == nil {
			var err error
			child, err = n.installSplitSeed(parent, childRoute)
			if err != nil {
				report := proto.CloneOf(step.Id)
				report.Kind = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_BOOTSTRAP
				return report
			}
		}
		call, cancel := context.WithTimeout(n.ctx, 4*time.Second)
		err := child.raft.QuorumReadBarrier(call)
		cancel()
		if err == nil {
			return step.Id
		}
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE:
		if parent == nil || !parent.raft.IsLeader() {
			return nil
		}
		return n.mergeFence(parent, step)
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE:
		if parent == nil || !parent.raft.IsLeader() {
			return nil
		}
		return n.absorbMergeSource(ctx, parent, step)
	default:
		if n.moveReplica(ctx, step, parent) {
			return step.Id
		}
	}
	return nil
}

func (n *Node) installSplitSeed(parent *raftReplica, route *cluster.ShardRoute) (_ *raftReplica, err error) {
	select {
	case n.captureSlots <- struct{}{}:
		defer func() { <-n.captureSlots }()
	default:
		return nil, consensus.ErrCheckpointBusy
	}
	started := time.Now()
	defer func() {
		n.raftCheckpoint.observer(raftShard)(consensus.CheckpointSeed, time.Since(started), err == nil)
		if err != nil && n.ctx.Err() == nil {
			log.Printf("Store %d could not stage split seed: %v", n.cfg.StoreID, err)
		}
	}()
	if err := n.checkSplitSpace(0); err != nil {
		return nil, err
	}
	// Co-located child bootstrap seeks directly inside the local fenced parent's
	// Tarp storage range without flat-file staging or loopback RPC transfer.
	child, seedBytes, err := n.assignShardReplicaSeeded(parent, route)
	if err != nil {
		return nil, err
	}
	if seedBytes > 0 {
		n.raftCheckpoint.size(raftShard, consensus.CheckpointSeed, seedBytes)
	}
	return child, nil
}

func proposeTopology(ctx context.Context, replica *raftReplica, command []byte) bool {
	result, err := replica.raft.Propose(ctx, command)
	return err == nil && mvcc.CheckOutcome(result) == nil
}
