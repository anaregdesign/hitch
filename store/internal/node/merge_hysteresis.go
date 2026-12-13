package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"math"
	"net/http"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"google.golang.org/protobuf/proto"
)

const automaticMergeTelemetryPath = "/internal/topology/automatic-merge/telemetry"

// SizeHysteresisPolicy mirrors Hitch.Topology.SizeHysteresisPolicy: automatic
// size-driven split and merge decisions require at least a 4x byte gap, a
// positive post-transition age, and non-rising traffic before auto-merging.
type SizeHysteresisPolicy struct {
	Mode                     string `json:"mode"`
	SplitBytesThreshold      uint64 `json:"split_bytes_threshold"`
	MergeBytesThreshold      uint64 `json:"merge_bytes_threshold"`
	MinTransitionCooldownAge uint64 `json:"min_transition_cooldown_age"`
}

// ShardAutoTelemetry captures per-shard size, age (in automatic reconciliation
// ticks since the shard's last split/merge transition), and traffic trend.
type ShardAutoTelemetry struct {
	EstimatedBytes         uint64 `json:"estimated_bytes"`
	AgeSinceLastTransition uint64 `json:"age_since_last_transition"`
	TrafficRising          bool   `json:"traffic_rising"`
}

func (p SizeHysteresisPolicy) withDefaultMode(mode string) SizeHysteresisPolicy {
	if p.Mode == "" {
		p.Mode = mode
	}
	return p
}

func (p SizeHysteresisPolicy) executeEnabled() bool {
	switch p.Mode {
	case "execute", "size", "size-and-traffic":
		return true
	default:
		return false
	}
}

// Valid reports whether p enforces a positive merge threshold, at least a 4x
// split/merge byte ratio, and a positive transition cooldown age.
func (p SizeHysteresisPolicy) Valid() bool {
	switch p.Mode {
	case "", "off", "recommend", "execute", "size", "size-and-traffic":
	default:
		return false
	}
	return p.MergeBytesThreshold > 0 &&
		p.MergeBytesThreshold <= p.SplitBytesThreshold/4 &&
		p.MinTransitionCooldownAge > 0
}

// MayAutoSplit evaluates Hitch.Topology.mayAutoSplit.
func (p SizeHysteresisPolicy) MayAutoSplit(obs ShardAutoTelemetry) bool {
	return p.Valid() &&
		p.executeEnabled() &&
		obs.AgeSinceLastTransition >= p.MinTransitionCooldownAge &&
		obs.EstimatedBytes >= p.SplitBytesThreshold
}

// MayAutoMergePair evaluates Hitch.Topology.mayAutoMergePair.
func (p SizeHysteresisPolicy) MayAutoMergePair(left, right ShardAutoTelemetry) bool {
	if !p.Valid() || !p.executeEnabled() {
		return false
	}
	if left.AgeSinceLastTransition < p.MinTransitionCooldownAge ||
		right.AgeSinceLastTransition < p.MinTransitionCooldownAge {
		return false
	}
	if left.TrafficRising || right.TrafficRising {
		return false
	}
	if left.EstimatedBytes > p.MergeBytesThreshold {
		return false
	}
	return right.EstimatedBytes <= p.MergeBytesThreshold-left.EstimatedBytes
}

// TrafficRisingFromWindows reports whether recent completed workload windows
// show strictly rising total request/byte pressure.
func TrafficRisingFromWindows(windows []splitWorkWindow) bool {
	if len(windows) < 2 {
		return false
	}
	pressure := func(w *splitWorkWindow) (attempts, ops, bytes uint64) {
		for i, work := range w.work {
			attempts += w.attempts[i]
			ops += work.Reads + work.Writes + work.Examined
			bytes += work.Bytes
		}
		return attempts, ops, bytes
	}
	prevN, prevOps, prevBytes := pressure(&windows[len(windows)-2])
	lastN, lastOps, lastBytes := pressure(&windows[len(windows)-1])
	return lastN > prevN || lastOps > prevOps || lastBytes > prevBytes
}

// A merge needs two completed windows, not the three populated reservoirs
// required to choose a split key. A quiet prior window counts as zero.
func (s *splitSampler) trafficRising(shardID uint64, epoch splitSampleEpoch) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	last := s.windowNumber(s.now()) - 1
	shard := s.shards[shardID]
	if last < 1 || shard == nil || shard.epoch != epoch {
		return false
	}
	var windows [2]splitWorkWindow
	for i := range windows {
		number := last - 1 + int64(i)
		if w := &shard.windows[number%int64(len(shard.windows))]; w.number == number {
			windows[i].attempts = w.attempts
			windows[i].work = w.work
		}
	}
	return TrafficRisingFromWindows(windows[:])
}

// Only the Catalog leader advances ages, once per enabled reconciliation
// under automaticBusy. Neither repeated RPCs nor adjacent pairs sharing a
// shard may consume cooldown ticks. A new term or range epoch starts at zero.
type automaticAges struct {
	term  uint64
	ticks map[[2]uint64]uint64
}

func (a *automaticAges) advance(term uint64, routes []*cluster.ShardRoute) {
	next := make(map[[2]uint64]uint64, len(routes))
	for _, route := range routes {
		key := [2]uint64{route.Target.ShardId, route.Target.RangeEpoch}
		if age, seen := a.ticks[key]; seen && a.term == term {
			if age < math.MaxUint64 {
				age++
			}
			next[key] = age
		} else {
			next[key] = 0
		}
	}
	a.term, a.ticks = term, next
}

func (a *automaticAges) age(target *cluster.ShardTarget) uint64 {
	return a.ticks[[2]uint64{target.ShardId, target.RangeEpoch}]
}

type automaticMergeTelemetryRequest struct {
	Target      *cluster.ShardTarget `json:"target"`
	CutoffBytes uint64               `json:"cutoff_bytes"`
}

type automaticMergeTelemetryResponse struct {
	Serving   bool               `json:"serving"`
	Telemetry ShardAutoTelemetry `json:"telemetry"`
}

func (n *Node) serveAutomaticMergeTelemetry(w http.ResponseWriter, r *http.Request) {
	if !allowAutomatic(w, r, identity.StoreRole) {
		return
	}
	caller, _ := permit(r.Context(), identity.StoreRole)
	id, _ := caller.StoreID()
	if _, isSeed := n.cfg.SeedStores[id]; !isSeed {
		http.Error(w, "Catalog voter required", http.StatusForbidden)
		return
	}
	var req automaticMergeTelemetryRequest
	if !readSplitInspection(w, r, &req) || !validSplitProbeTarget(req.Target) {
		writeAutomaticError(w, catalog.ErrInvalid)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), splitAssessmentTimeout)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()
	writeInspection(w, n.localMergeTelemetry(ctx, req))
}

func (n *Node) localMergeTelemetry(ctx context.Context, req automaticMergeTelemetryRequest) automaticMergeTelemetryResponse {
	local := n.localReplica(req.Target.GetShardId())
	if !n.cfg.ExecuteSplits || n.splitSampler == nil || local == nil || !local.raft.IsLeader() {
		return automaticMergeTelemetryResponse{}
	}
	epoch, serving := localSplitEpoch(local, req.Target)
	if !serving {
		return automaticMergeTelemetryResponse{}
	}
	est, err := local.shardState.EstimateRangeBytes(ctx, req.Target, req.CutoffBytes)
	if err != nil {
		return automaticMergeTelemetryResponse{}
	}
	if current, ok := localSplitEpoch(local, req.Target); !ok || current != epoch {
		return automaticMergeTelemetryResponse{}
	}
	return automaticMergeTelemetryResponse{
		Serving: true,
		Telemetry: ShardAutoTelemetry{
			EstimatedBytes: est,
			TrafficRising:  n.splitSampler.trafficRising(req.Target.ShardId, epoch),
		},
	}
}

func (n *Node) queryLeaderMergeTelemetry(
	ctx context.Context,
	route *cluster.ShardRoute,
	cutoff uint64,
) (ShardAutoTelemetry, bool) {
	req := automaticMergeTelemetryRequest{Target: route.Target, CutoffBytes: cutoff}
	for _, rep := range route.Replicas {
		if rep.Learner {
			continue
		}
		storeID := rep.GetStore().GetStoreId()
		if storeID == n.cfg.StoreID {
			if out := n.localMergeTelemetry(ctx, req); out.Serving {
				return out.Telemetry, true
			}
			continue
		}
		if n.registerStorePeer(rep.Store) != nil {
			continue
		}
		peer := n.storePeer(storeID)
		if peer == nil {
			continue
		}
		var out automaticMergeTelemetryResponse
		if postControl(ctx, peer.client, peer.origin, automaticMergeTelemetryPath, req, &out) == nil && out.Serving {
			return out.Telemetry, true
		}
	}
	return ShardAutoTelemetry{}, false
}

func sameVoterPlacement(left, right *cluster.ShardRoute) bool {
	if len(left.GetReplicas()) != len(right.GetReplicas()) || len(left.GetReplicas()) == 0 {
		return false
	}
	stores := make(map[uint64]bool, len(left.Replicas))
	for _, r := range left.Replicas {
		if r.Learner || r.GetStore().GetStoreId() == 0 {
			return false
		}
		stores[r.Store.StoreId] = true
	}
	if len(stores) != len(left.Replicas) {
		return false
	}
	for _, r := range right.Replicas {
		if r.Learner || !stores[r.GetStore().GetStoreId()] {
			return false
		}
		delete(stores, r.Store.StoreId)
	}
	return true
}

func (n *Node) planAutomaticMergeTick(
	ctx context.Context,
	term uint64,
	policy *catalog.AutomaticPolicy,
) (string, bool, error) {
	var sp splitPolicy
	if json.Unmarshal(policy.Model, &sp) != nil || sp.Hysteresis == nil {
		return "", false, nil
	}
	hyst := sp.Hysteresis.withDefaultMode(n.cfg.TrafficSplitMode)
	if !hyst.Valid() || !hyst.executeEnabled() {
		return "", false, nil
	}
	routes := n.catalog.Routes()
	n.automaticAges.advance(term, routes)
	now := time.Now().Unix()
	for i := 0; i+1 < len(routes); i++ {
		left, right := routes[i], routes[i+1]
		leftAge, rightAge := n.automaticAges.age(left.Target), n.automaticAges.age(right.Target)
		if min(leftAge, rightAge) < hyst.MinTransitionCooldownAge {
			continue
		}
		if len(left.Range.End) == 0 || !bytes.Equal(left.Range.End, right.Range.Start) || !sameVoterPlacement(left, right) {
			continue
		}
		id := catalog.AutomaticMergeID(left.Target, right.Target, policy.Revision)
		change := &cluster.TopologyChangeId{RequestId: id[:], ClusterIncarnation: n.cfg.Incarnation}
		if _, err := n.catalog.AutomaticStatus(change); err == nil {
			continue
		} else if !errors.Is(err, catalog.ErrNotFound) {
			return "", true, err
		}
		if err := n.catalog.CheckAutomaticMergePrecheck(left.Target, right.Target, policy.Revision, now); err != nil {
			continue
		}
		leftObs, okL := n.queryLeaderMergeTelemetry(ctx, left, hyst.MergeBytesThreshold)
		if !okL || leftObs.TrafficRising || leftObs.EstimatedBytes > hyst.MergeBytesThreshold {
			continue
		}
		rightObs, okR := n.queryLeaderMergeTelemetry(ctx, right, hyst.MergeBytesThreshold)
		leftObs.AgeSinceLastTransition, rightObs.AgeSinceLastTransition = leftAge, rightAge
		if !okR || !hyst.MayAutoMergePair(leftObs, rightObs) {
			continue
		}
		if n.splitMaintenanceActive() {
			return "maintenance", true, nil
		}
		res, err := n.proposeAutomatic(ctx, term, catalog.AutomaticCommandInput{
			Action:      catalog.AdmitAutomaticMerge,
			Revision:    policy.Revision,
			ID:          id,
			Target:      left.Target,
			RightTarget: right.Target,
		})
		if err != nil {
			if errors.Is(err, catalog.ErrStale) || errors.Is(err, catalog.ErrBusy) ||
				errors.Is(err, catalog.ErrAutomaticBudget) || errors.Is(err, catalog.ErrAutomaticCooldown) {
				return "merge_deferred", true, nil
			}
			return "", true, err
		}
		if res.Status != nil && proto.Equal(res.Status.Decision.GetId(), change) &&
			res.Status.Decision.State == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS {
			log.Printf("Catalog admitted automatic merge %x for shards %d + %d",
				id, left.Target.ShardId, right.Target.ShardId)
		}
		return "merge_admitted", true, nil
	}
	return "", false, nil
}
