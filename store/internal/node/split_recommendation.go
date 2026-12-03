package node

import (
	"context"
	"errors"
	"net/http"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	splitRecommendationPath = "/operator/topology/split-recommendation"
	splitAssessmentTimeout  = 5 * time.Second
)

type splitAssessmentInput struct {
	Target   *cluster.ShardTarget `json:"target"`
	Policy   splitPolicy          `json:"policy"`
	Evidence splitEvidence        `json:"evidence"`
}

type splitAssessment struct {
	Reason         string               `json:"reason"`
	Recommendation *splitRecommendation `json:"recommendation,omitempty"`
}

type splitRecommendation struct {
	Target                   *cluster.ShardTarget  `json:"target"`
	Boundary                 []byte                `json:"physical_split_key"`
	SamplesThrough           time.Time             `json:"samples_through"`
	WindowSeconds            float64               `json:"window_seconds"`
	PossibleChildLeaderStore uint64                `json:"possible_child_leader_store"`
	ParentEncodedBytes       uint64                `json:"parent_encoded_bytes"`
	ChildSeedUpperBytes      uint64                `json:"child_seed_upper_bytes"`
	RequiredBytesPerStore    uint64                `json:"required_bytes_per_store"`
	Windows                  []splitWindowEstimate `json:"windows"`
}

func (n *Node) inspectSplitRecommendation(w http.ResponseWriter, r *http.Request) {
	if _, err := permit(r.Context(), identity.OperatorRole); err != nil {
		http.Error(w, "operator role required", http.StatusForbidden)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if n.splitSampler == nil {
		writeInspection(w, splitAssessment{Reason: splitReasonNames[splitOff]})
		return
	}
	if !n.splitAssessing.CompareAndSwap(false, true) {
		http.Error(w, "split assessment already in progress", http.StatusServiceUnavailable)
		return
	}
	defer n.splitAssessing.Store(false)
	var input splitAssessmentInput
	if !readSplitInspection(w, r, &input) {
		return
	}
	if !validSplitProbeTarget(input.Target) || !input.Policy.valid() {
		http.Error(w, "current shard target and measured split policy required", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), splitAssessmentTimeout)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()
	recommendation, reason := n.assessSplit(ctx, input)
	n.splitSampler.mu.Lock()
	n.splitSampler.assessments[reason]++
	n.splitSampler.mu.Unlock()
	writeInspection(w, splitAssessment{Reason: splitReasonNames[reason], Recommendation: recommendation})
}

func (n *Node) assessSplit(ctx context.Context, input splitAssessmentInput) (*splitRecommendation, splitReason) {
	if n.splitMaintenanceActive() {
		return nil, splitMaintenance
	}
	target, p, evidence := input.Target, input.Policy, input.Evidence
	local := n.localReplica(target.ShardId)
	if local == nil || !proto.Equal(local.shardState.Target(), target) {
		return nil, splitStaleTarget
	}
	epoch, serving := localSplitEpoch(local, target)
	if !serving {
		return nil, splitNotLeader
	}
	sampler := n.splitSampler
	windows, through := sampler.recent(target.ShardId, epoch)
	if len(windows) == 0 {
		return nil, splitMissingSamples
	}
	route, reason := n.splitPublishedRoute(ctx, target, p.MaxReplicaLag)
	if reason != splitRecommended {
		return nil, reason
	}
	if !proto.Equal(route.GetRange(), local.shardState.Bounds()) {
		return nil, splitStaleTarget
	}
	if reason := evidence.check(route, sampler.now(), sampler.duration); reason != splitRecommended {
		return nil, reason
	}
	choice, reason := chooseSplit(ctx, route, n.cfg.StoreID, windows, sampler.duration, p, evidence)
	if reason != splitRecommended {
		return nil, reason
	}
	if !splitLeaderHealthy(ctx, local, p.MaxReplicaLag, route) {
		return nil, splitUnhealthy
	}

	parentSize, seedSize, reason := n.estimateSplit(ctx, local, target, choice.boundary, p.MaxSeedBytes)
	if reason != splitRecommended {
		return nil, reason
	}
	required := seedSize * 2 // The staged seed and its installed generation coexist.
	if reason := n.splitPlacementHeadroom(ctx, route, required, p.MaxReplicaLag); reason != splitRecommended {
		return nil, reason
	}

	// No observation, sizing result, or headroom probe is a reservation.
	// Check the authority, the serving epoch and freshness again before reporting.
	rechecked, reason := n.splitPublishedRoute(ctx, target, p.MaxReplicaLag)
	if reason != splitRecommended {
		return nil, reason
	}
	if !proto.Equal(rechecked, route) || n.localReplica(target.ShardId) != local || !proto.Equal(local.shardState.Target(), target) {
		return nil, splitStaleTarget
	}
	if !splitLeaderHealthy(ctx, local, p.MaxReplicaLag, route) {
		return nil, splitUnhealthy
	}
	if current, ok := localSplitEpoch(local, target); !ok || current != epoch {
		return nil, splitNotLeader
	}
	if n.splitMaintenanceActive() {
		return nil, splitMaintenance
	}
	now := sampler.now()
	if !now.Before(through.Add(sampler.duration)) {
		return nil, splitMissingSamples
	}
	if !evidence.fresh(now, sampler.duration) {
		return nil, splitMissingEvidence
	}
	return &splitRecommendation{
		Target: target, Boundary: choice.boundary, SamplesThrough: through, WindowSeconds: sampler.duration.Seconds(),
		PossibleChildLeaderStore: choice.storeID, ParentEncodedBytes: parentSize, ChildSeedUpperBytes: seedSize,
		RequiredBytesPerStore: required, Windows: choice.windows,
	}, splitRecommended
}

func (n *Node) estimateSplit(ctx context.Context, local *raftReplica, target *cluster.ShardTarget, boundary []byte, limit uint64) (uint64, uint64, splitReason) {
	select {
	case n.captureSlots <- struct{}{}:
		defer func() { <-n.captureSlots }()
	default:
		return 0, 0, splitMaintenance
	}
	parent, child, err := local.shardState.EstimateSplitSeedBytes(ctx, target, boundary, int(limit))
	switch {
	case err == nil:
		return parent, child, splitRecommended
	case errors.Is(err, mvcc.ErrSplitSeedTooLarge):
		return 0, 0, splitSeedSize
	case errors.Is(err, mvcc.ErrStaleTarget), errors.Is(err, mvcc.ErrInvalid):
		return 0, 0, splitStaleTarget
	default:
		return 0, 0, splitUnavailable
	}
}
