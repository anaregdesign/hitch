package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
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
	case errors.Is(err, catalog.ErrIncarnation), errors.Is(err, catalog.ErrBusy), errors.Is(err, catalog.ErrStale):
		return connect.NewError(connect.CodeFailedPrecondition, err)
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
	return connect.NewResponse(&cluster.LookupShardResponse{Route: route}), nil
}

func (n *Node) catalogBarrier(ctx context.Context) error {
	local := n.localReplica(catalogGroupID)
	if local == nil || !local.raft.IsLeader() {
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
	local := n.localReplica(catalogGroupID)
	if local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	if req.Msg.Completed == nil {
		if err := n.catalogBarrier(ctx); err != nil {
			return nil, err
		}
		step, err := n.catalog.Assigned(req.Msg.StoreId)
		if err != nil {
			return nil, topologyError(err)
		}
		return connect.NewResponse(&cluster.ReconcileStoreResponse{Step: step}), nil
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
	return connect.NewResponse(output), nil
}

func (n *Node) startTopology() {
	n.worker.Go(func() {
		timer := time.NewTicker(150 * time.Millisecond)
		defer timer.Stop()
		var completed *cluster.TopologyStepId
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
				if step != nil {
					completed = n.executeTopology(ctx, step)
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
	request := &cluster.ReconcileStoreRequest{
		StoreId: n.cfg.StoreID, ClusterIncarnation: n.cfg.Incarnation, Completed: completed,
	}
	if local := n.localReplica(catalogGroupID); local != nil && local.raft.IsLeader() {
		response, err := n.ReconcileStore(context.WithValue(ctx, callerIdentityKey{}, identity.Store(n.cfg.StoreID)), connect.NewRequest(request))
		if err != nil {
			return nil, err
		}
		return response.Msg.Step, nil
	}
	var failure error
	for _, peer := range n.catalogSeedStores() {
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		response, err := peer.placement.ReconcileStore(hop, connect.NewRequest(request))
		cancel()
		if err == nil {
			return response.Msg.Step, nil
		}
		failure = errors.Join(failure, err)
	}
	return nil, proposalError(failure)
}

func (n *Node) executeTopology(ctx context.Context, step *cluster.TopologyStep) *cluster.TopologyStepId {
	if step.GetId() == nil || step.GetSource().GetTarget() == nil {
		return nil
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
		// Sizing can outlast the poll deadline, but must stop on Store shutdown.
		select {
		case n.captureSlots <- struct{}{}:
		default:
			return nil
		}
		command, err := parent.shardState.FenceSplitCommand(n.ctx, step)
		<-n.captureSlots
		if err == nil {
			proposal, cancel := context.WithTimeout(n.ctx, 4*time.Second)
			outcome, proposalErr := parent.raft.Propose(proposal, command)
			cancel()
			err = proposalErr
			if err == nil {
				err = mvcc.CheckOutcome(outcome)
			}
		}
		if n.operations != nil {
			n.operations.recordSplitPreflight(err)
		}
		if errors.Is(err, mvcc.ErrSplitSeedTooLarge) {
			report := proto.CloneOf(step.Id)
			report.Kind = catalog.RejectSplitSeedReport
			return report
		}
		if err == nil {
			return step.Id
		}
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
				return nil
			}
		}
		if child.raft.QuorumReadBarrier(ctx) == nil {
			return step.Id
		}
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
	// Export can outlast a topology poll, but not the owning Store.
	seed, err := checkpoint.Stage(n.ctx, n.snapshotStaging, mvcc.MaxSplitSeedBytes, func(w io.Writer) error {
		return parent.shardState.WriteSplitSeed(n.ctx, route, w)
	})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, seed.Close()) }()
	if err := checkpoint.CheckSpace(n.snapshotStaging, seed.Size); err != nil {
		return nil, err
	}
	n.raftCheckpoint.size(raftShard, consensus.CheckpointSeed, seed.Size)
	return n.assignShardReplica(route, seed, false)
}

func proposeTopology(ctx context.Context, replica *raftReplica, command []byte) bool {
	result, err := replica.raft.Propose(ctx, command)
	return err == nil && mvcc.CheckOutcome(result) == nil
}
