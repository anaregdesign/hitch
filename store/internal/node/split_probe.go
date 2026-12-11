package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	splitProbePath   = "/internal/topology/split-probe"
	splitProbeBudget = 500 * time.Millisecond
	splitMaxBody     = 64 << 10
)

type splitProbeInput struct {
	Target      *cluster.ShardTarget `json:"target"`
	Catalog     bool                 `json:"catalog"`
	MaxLag      uint64               `json:"max_lag"`
	NeedBytes   uint64               `json:"need_bytes"`
	Destination bool                 `json:"destination,omitempty"`
	LeaderRoute *cluster.ShardRoute  `json:"leader_route,omitempty"`
	Transfer    bool                 `json:"transfer,omitempty"`
}

type splitProbeResult struct {
	Reason splitReason         `json:"reason"`
	Route  *cluster.ShardRoute `json:"route,omitempty"`
}

func readSplitInspection(w http.ResponseWriter, r *http.Request, input any) bool {
	if err := http.NewResponseController(w).SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "could not bound split inspection request", http.StatusServiceUnavailable)
		return false
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, splitMaxBody))
	decoder.DisallowUnknownFields()
	if decoder.Decode(input) != nil || !errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
		http.Error(w, "invalid split inspection request", http.StatusBadRequest)
		return false
	}
	return true
}

func validSplitProbeTarget(target *cluster.ShardTarget) bool {
	return target.GetShardId() > catalogGroupID && target.GetMembershipVersion() > 0 &&
		target.GetRangeEpoch() > 0 && len(target.GetClusterIncarnation()) == 16
}

func (n *Node) inspectSplitProbe(w http.ResponseWriter, r *http.Request) {
	if _, err := permit(r.Context(), identity.StoreRole); err != nil {
		http.Error(w, "Store role required", http.StatusForbidden)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if n.splitSampler == nil {
		writeInspection(w, splitProbeResult{Reason: splitUnavailable})
		return
	}
	var input splitProbeInput
	if !readSplitInspection(w, r, &input) {
		return
	}
	if !input.valid() {
		http.Error(w, "invalid split probe target or size", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), input.budget())
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()
	if input.Catalog {
		writeInspection(w, n.splitCatalogProbe(ctx, input))
		return
	}
	if !n.splitProbeBusy.CompareAndSwap(false, true) {
		writeInspection(w, splitProbeResult{Reason: splitUnavailable})
		return
	}
	defer n.splitProbeBusy.Store(false)
	reason := n.splitStoreProbeContext(ctx, input)
	n.splitProbeBusy.Store(false)
	writeInspection(w, splitProbeResult{Reason: reason})
}

func (input splitProbeInput) valid() bool {
	if input.Destination {
		return input.Target == nil && input.LeaderRoute == nil && !input.Catalog && !input.Transfer && input.NeedBytes == moveStagingBytes
	}
	if !validSplitProbeTarget(input.Target) {
		return false
	}
	if input.Catalog {
		return input.NeedBytes == 0 && input.LeaderRoute == nil && !input.Transfer
	}
	if input.LeaderRoute != nil {
		return input.NeedBytes == 0 && proto.Equal(input.LeaderRoute.Target, input.Target) &&
			len(input.LeaderRoute.Replicas) >= 3 && len(input.LeaderRoute.Replicas) <= maxSplitStoreCount
	}
	return !input.Transfer && input.NeedBytes > 0 && input.NeedBytes <= 2*checkpoint.MaxBytes
}

func (input splitProbeInput) budget() time.Duration {
	if input.Transfer {
		return splitAssessmentTimeout
	}
	return splitProbeBudget
}

func (n *Node) splitMaintenanceActive() bool {
	return n.cfg.RestoreBackupDir != "" || n.inspection.Load() ||
		(n.operations != nil && n.operations.sorting.Load())
}

func (n *Node) splitCatalogProbe(ctx context.Context, input splitProbeInput) splitProbeResult {
	r := n.localReplica(catalogGroupID)
	if r == nil || !r.raft.IsLeader() || n.catalog == nil {
		return splitProbeResult{Reason: splitUnavailable}
	}
	if n.splitMaintenanceActive() {
		return splitProbeResult{Reason: splitMaintenance}
	}
	if !splitLeaderHealthy(ctx, r, input.MaxLag, nil) {
		return splitProbeResult{Reason: splitUnhealthy}
	}
	route, err := n.catalog.SplitInspectionRoute(ctx, input.Target)
	switch {
	case errors.Is(err, catalog.ErrBusy):
		return splitProbeResult{Reason: splitTopologyBusy}
	case errors.Is(err, catalog.ErrInvalid), errors.Is(err, catalog.ErrIncarnation), errors.Is(err, catalog.ErrStale):
		return splitProbeResult{Reason: splitStaleTarget}
	case err != nil || !r.raft.IsLeader():
		return splitProbeResult{Reason: splitUnavailable}
	}
	return splitProbeResult{Reason: splitRecommended, Route: route}
}

func (n *Node) splitStoreProbeContext(ctx context.Context, input splitProbeInput) splitReason {
	if n.splitMaintenanceActive() || len(n.snapSlots) >= cap(n.snapSlots) ||
		(cap(n.snapSendSlots) > 0 && len(n.snapSendSlots) >= cap(n.snapSendSlots)) ||
		len(n.captureSlots) >= cap(n.captureSlots) {
		return splitMaintenance
	}
	if input.Destination {
		for _, local := range n.localReplicas() {
			stats := local.raft.OperationalState()
			if local.raft.Err() != nil || stats.Leader == 0 || stats.SnapshotInProgress ||
				!withinSplitLag(stats.Committed, stats.Applied, input.MaxLag) {
				return splitUnhealthy
			}
		}
		return n.splitSpaceReason(input.NeedBytes)
	}
	local := n.localReplica(input.Target.ShardId)
	if local == nil || !proto.Equal(local.shardState.Target(), input.Target) {
		return splitStaleTarget
	}
	stats := local.raft.OperationalState()
	if local.raft.Err() != nil || stats.Leader == 0 || stats.SnapshotInProgress ||
		!withinSplitLag(stats.Committed, stats.Applied, input.MaxLag) {
		return splitUnhealthy
	}
	if input.LeaderRoute != nil {
		epoch, serving := localSplitEpoch(local, input.Target)
		if !serving {
			return splitNotLeader
		}
		if !proto.Equal(local.shardState.Bounds(), input.LeaderRoute.Range) ||
			!splitLeaderHealthy(ctx, local, input.MaxLag, input.LeaderRoute) {
			return splitUnhealthy
		}
		if input.Transfer {
			select {
			case n.captureSlots <- struct{}{}:
				defer func() { <-n.captureSlots }()
			default:
				return splitMaintenance
			}
			if err := local.shardState.CheckpointFits(ctx); err != nil {
				if errors.Is(err, mvcc.ErrSplitSeedTooLarge) {
					return splitSeedSize
				}
				return splitUnavailable
			}
			if current, serving := localSplitEpoch(local, input.Target); !serving || current != epoch ||
				!proto.Equal(local.shardState.Target(), input.Target) || n.splitMaintenanceActive() {
				return splitStaleTarget
			}
			if !splitLeaderHealthy(ctx, local, input.MaxLag, input.LeaderRoute) {
				return splitUnhealthy
			}
		}
		return splitRecommended
	}
	return n.splitSpaceReason(input.NeedBytes)
}

func (n *Node) splitSpaceReason(required uint64) splitReason {
	if err := n.checkSplitSpace(required); err != nil {
		if errors.Is(err, checkpoint.ErrSpace) {
			return splitHeadroom
		}
		return splitUnavailable
	}
	return splitRecommended
}

func withinSplitLag(commit, index, allowed uint64) bool {
	return commit <= index || commit-index <= allowed
}

func splitLeaderHealthy(ctx context.Context, local *raftReplica, maxLag uint64, route *cluster.ShardRoute) bool {
	if local == nil || !local.raft.IsLeader() || local.raft.Err() != nil || local.raft.OperationalState().SnapshotInProgress ||
		inspectionBarrier(ctx, local) != nil {
		return false
	}
	for attempt := range 5 {
		status, err := local.raft.Status(ctx)
		if err != nil || status.Lead != local.replicaID || status.LeadTransferee != 0 ||
			len(status.Progress) < 3 || len(status.Progress) > maxSplitStoreCount ||
			!withinSplitLag(status.GetCommit(), status.Applied, maxLag) {
			return false
		}
		if route != nil {
			if len(route.Replicas) != len(status.Progress) {
				return false
			}
			for _, replica := range route.Replicas {
				if _, ok := status.Progress[replica.ReplicaId]; !ok || replica.Learner {
					return false
				}
			}
		}
		inactive := false
		for id, progress := range status.Progress {
			if progress.IsLearner || !withinSplitLag(status.GetCommit(), progress.Match, maxLag) {
				return false
			}
			if id != local.replicaID && !progress.RecentActive {
				inactive = true
			}
		}
		if !inactive {
			return true
		}
		if attempt == 4 {
			return false
		}
		// QuorumReadBarrier returns once one follower replies; after a periodic
		// CheckQuorum reset, let the remaining caught-up voter's in-flight
		// heartbeat reply land before declaring the group unhealthy.
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
	return false
}

func (n *Node) splitPublishedRoute(ctx context.Context, target *cluster.ShardTarget, lag uint64) (*cluster.ShardRoute, splitReason) {
	input := splitProbeInput{Target: target, Catalog: true, MaxLag: lag}
	if result := n.splitCatalogProbe(ctx, input); result.Reason != splitUnavailable {
		return result.Route, result.Reason
	}
	for _, peer := range n.catalogSeedStores() {
		result := peer.splitProbe(ctx, input)
		if result.Reason == splitRecommended && !proto.Equal(result.Route.GetTarget(), target) {
			return nil, splitStaleTarget
		}
		if result.Reason != splitUnavailable {
			return result.Route, result.Reason
		}
	}
	return nil, splitUnavailable
}

func (n *Node) splitPlacementHeadroom(ctx context.Context, route *cluster.ShardRoute, required, lag uint64) splitReason {
	input := splitProbeInput{Target: route.Target, MaxLag: lag, NeedBytes: required}
	results := make([]splitReason, len(route.Replicas))
	var probes sync.WaitGroup
	for i, replica := range route.Replicas {
		probes.Go(func() { results[i] = n.probeSplitStore(ctx, replica.GetStore().GetStoreId(), input) })
	}
	probes.Wait()
	for _, reason := range results {
		if reason != splitRecommended {
			return reason
		}
	}
	return splitRecommended
}

func (n *Node) probeSplitStore(ctx context.Context, id uint64, input splitProbeInput) splitReason {
	if id == n.cfg.StoreID {
		return n.splitStoreProbeContext(ctx, input)
	}
	if peer := n.storePeer(id); peer != nil {
		return peer.splitProbe(ctx, input).Reason
	}
	return splitUnavailable
}

func (peer *storePeer) splitProbe(ctx context.Context, input splitProbeInput) splitProbeResult {
	ctx, cancel := context.WithTimeout(ctx, input.budget())
	defer cancel()
	unavailable := splitProbeResult{Reason: splitUnavailable}
	body, err := json.Marshal(input)
	if err != nil {
		return unavailable
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, peer.origin+splitProbePath, bytes.NewReader(body))
	if err != nil {
		return unavailable
	}
	req.Header.Set("Content-Type", "application/json")
	reply, err := peer.transport.RoundTrip(req)
	if err != nil {
		return unavailable
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		return unavailable
	}
	data, err := io.ReadAll(io.LimitReader(reply.Body, splitMaxBody+1))
	if err != nil || len(data) > splitMaxBody {
		return unavailable
	}
	var result splitProbeResult
	if json.Unmarshal(data, &result) != nil || result.Reason == splitUnset || result.Reason >= splitReasons ||
		(input.Catalog && result.Reason == splitRecommended && result.Route.GetRange() == nil) {
		return unavailable
	}
	return result
}
