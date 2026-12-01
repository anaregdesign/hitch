package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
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
	if _, err := permit(ctx, "gateway", "store", "operator"); err != nil {
		return nil, err
	}
	if !validAddress(req.Msg.PhysicalKey) {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid physical key")
	}
	if err := n.catalogBarrier(ctx); err != nil {
		return nil, err
	}
	route := n.clock.Lookup(req.Msg.PhysicalKey)
	if route == nil {
		return nil, rpcError(connect.CodeUnavailable, "catalog route unavailable")
	}
	if local := n.Group(route.Target.ShardId); local != nil {
		route.LeaderReplicaId = local.group.Leader()
	}
	return connect.NewResponse(&cluster.LookupShardResponse{Route: route}), nil
}

func (n *Node) catalogBarrier(ctx context.Context) error {
	local := n.Group(catalogID)
	if local == nil || !local.group.IsLeader() {
		return rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	if err := local.group.ReadBarrier(ctx); err != nil {
		return proposalError(err)
	}
	return nil
}

func (n *Node) SubmitTopologyChange(ctx context.Context, req *connect.Request[cluster.SubmitTopologyChangeRequest]) (*connect.Response[cluster.SubmitTopologyChangeResponse], error) {
	if _, err := permit(ctx, "operator"); err != nil {
		return nil, err
	}
	local := n.Group(catalogID)
	if local == nil || !local.group.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	command, err := catalog.SubmitCommand(req.Msg)
	if err != nil {
		return nil, topologyError(err)
	}
	if endpoint := req.Msg.GetRegisterStore(); endpoint != nil && n.clock.Store(endpoint.StoreId) == nil {
		if err := n.verifyStore(ctx, endpoint); err != nil {
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		}
	}
	applied, err := local.group.Propose(ctx, command)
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
	if _, err := permit(ctx, "operator"); err != nil {
		return nil, err
	}
	if err := n.catalogBarrier(ctx); err != nil {
		return nil, err
	}
	state, err := n.clock.Operation(req.Msg.Id)
	if err != nil {
		return nil, topologyError(err)
	}
	return connect.NewResponse(&cluster.GetTopologyChangeResponse{Operation: state}), nil
}

func (n *Node) ReconcileStore(ctx context.Context, req *connect.Request[cluster.ReconcileStoreRequest]) (*connect.Response[cluster.ReconcileStoreResponse], error) {
	id, err := permit(ctx, "store")
	if err != nil {
		return nil, err
	}
	if id != identity.Store(req.Msg.StoreId) {
		return nil, rpcError(connect.CodePermissionDenied, "reconciliation Store identity does not match the caller")
	}
	if !bytes.Equal(req.Msg.ClusterIncarnation, n.cfg.Incarnation) {
		return nil, rpcError(connect.CodeFailedPrecondition, "different cluster incarnation")
	}
	local := n.Group(catalogID)
	if local == nil || !local.group.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	if req.Msg.Completed == nil {
		if err := n.catalogBarrier(ctx); err != nil {
			return nil, err
		}
		step, err := n.clock.Assigned(req.Msg.StoreId)
		if err != nil {
			return nil, topologyError(err)
		}
		return connect.NewResponse(&cluster.ReconcileStoreResponse{Step: step}), nil
	}
	command, err := catalog.ReconcileCommand(req.Msg)
	if err != nil {
		return nil, topologyError(err)
	}
	applied, err := local.group.Propose(ctx, command)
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
				if step != nil && n.executeTopology(ctx, step) {
					completed = step.Id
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
	if local := n.Group(catalogID); local != nil && local.group.IsLeader() {
		response, err := n.ReconcileStore(context.WithValue(ctx, peerKey{}, identity.Store(n.cfg.StoreID)), connect.NewRequest(request))
		if err != nil {
			return nil, err
		}
		return response.Msg.Step, nil
	}
	var failure error
	for _, peer := range n.CatalogPeers() {
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		response, err := peer.catalog.ReconcileStore(hop, connect.NewRequest(request))
		cancel()
		if err == nil {
			return response.Msg.Step, nil
		}
		failure = errors.Join(failure, err)
	}
	return nil, proposalError(failure)
}

func (n *Node) executeTopology(ctx context.Context, step *cluster.TopologyStep) bool {
	if step.GetId() == nil || step.GetSource().GetTarget() == nil {
		return false
	}
	if err := n.ObserveRoute(step.Source); err != nil {
		return false
	}
	parent := n.Group(step.Source.Target.ShardId)
	switch step.Id.Kind {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT:
		if parent == nil || !parent.group.IsLeader() {
			return false
		}
		command, err := mvcc.FenceSplitCommand(step)
		return err == nil && proposeTopology(ctx, parent, command)
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_BOOTSTRAP_CHILD:
		childRoute := step.GetChild()
		if parent == nil || childRoute == nil {
			return false
		}
		child := n.Group(childRoute.Target.ShardId)
		if child == nil {
			// Export runs locally and can outlast a catalog poll's deadline.
			seed, err := parent.data.SplitSeed(n.ctx, childRoute)
			if err != nil || n.ctx.Err() != nil {
				return false
			}
			child, err = n.OpenDataReplica(childRoute, seed, false)
			if err != nil {
				return false
			}
		}
		return child.group.ReadBarrier(ctx) == nil
	default:
		return n.moveReplica(ctx, step, parent)
	}
}

func proposeTopology(ctx context.Context, replica *shard, command []byte) bool {
	result, err := replica.group.Propose(ctx, command)
	return err == nil && mvcc.CheckOutcome(result) == nil
}
