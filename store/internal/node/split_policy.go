package node

import (
	"bytes"
	"context"
	"math"
	"slices"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const (
	minSplitSamples    = 32
	maxSplitStoreCount = 16
)

type splitReason uint8

const (
	splitUnset splitReason = iota
	splitRecommended
	splitOff
	splitStaleTarget
	splitNotLeader
	splitMissingSamples
	splitUnattributedWork
	splitNotSustained
	splitUnsplittable
	splitOperationCost
	splitMissingEvidence
	splitSharedBottleneck
	splitPlacement
	splitTopologyBusy
	splitMaintenance
	splitUnhealthy
	splitSeedSize
	splitHeadroom
	splitUnavailable
	splitReasons
)

var splitReasonNames = [splitReasons]string{
	"", "recommended", "off", "stale_target", "not_leader", "missing_samples", "unattributed_work",
	"not_sustained", "unsplittable", "operation_cost", "missing_evidence", "shared_bottleneck",
	"placement", "topology_busy", "maintenance", "unhealthy", "seed_size", "headroom", "unavailable",
}

type splitRate struct {
	Reads    float64 `json:"read_keys_per_second"`
	Writes   float64 `json:"write_keys_per_second"`
	Bytes    float64 `json:"bytes_per_second"`
	Examined float64 `json:"scan_keys_examined_per_second"`
}

func (w splitWork) perSecond(seconds float64) splitRate {
	return splitRate{float64(w.Reads) / seconds, float64(w.Writes) / seconds, float64(w.Bytes) / seconds, float64(w.Examined) / seconds}
}

func (r splitRate) pressure(limit splitRate) float64 {
	return max(r.Reads/limit.Reads, r.Writes/limit.Writes, r.Bytes/limit.Bytes, r.Examined/limit.Examined)
}

func (r splitRate) fits(limit splitRate) bool {
	return r.Reads <= limit.Reads && r.Writes <= limit.Writes && r.Bytes <= limit.Bytes && r.Examined <= limit.Examined
}

type splitPolicy struct {
	ShardCeiling         splitRate             `json:"shard_ceiling"`
	Trigger              float64               `json:"trigger"`
	Clear                float64               `json:"clear"`
	MinSideFraction      float64               `json:"min_side_fraction"`
	MinReliefFraction    float64               `json:"min_relief_fraction"`
	MaxUnattributed      float64               `json:"max_unattributed_fraction"`
	MaxAddedTwoPhase     float64               `json:"max_added_2pc_per_second"`
	MaxAddedParticipants float64               `json:"max_added_participants_per_second"`
	MaxReplicaLag        uint64                `json:"max_replica_lag_entries"`
	MaxSeedBytes         uint64                `json:"max_seed_bytes"`
	Hysteresis           *SizeHysteresisPolicy `json:"hysteresis,omitempty"`
}

func finite(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }

func (p splitPolicy) valid() bool {
	if p.Hysteresis != nil && !p.Hysteresis.Valid() {
		return false
	}
	if p.Hysteresis != nil && p.Trigger == 0 && p.Clear == 0 {
		return p.MaxSeedBytes <= mvcc.MaxSplitSeedBytes
	}
	limit := p.ShardCeiling
	return validSplitRate(limit) && min(limit.Reads, limit.Writes, limit.Bytes, limit.Examined) > 0 &&
		finite(p.Trigger) && p.Trigger > p.Clear && p.Clear > 0 &&
		p.MinSideFraction > 0 && p.MinSideFraction <= 0.5 && p.MinReliefFraction > 0 && p.MinReliefFraction <= 0.5 &&
		p.MaxUnattributed >= 0 && p.MaxUnattributed < 1 &&
		finite(p.MaxAddedTwoPhase) && p.MaxAddedTwoPhase >= 0 &&
		finite(p.MaxAddedParticipants) && p.MaxAddedParticipants >= 0 &&
		p.MaxSeedBytes > 0 && p.MaxSeedBytes <= mvcc.MaxSplitSeedBytes
}

func validSplitRate(r splitRate) bool {
	return r.fits(splitRate{math.MaxFloat64, math.MaxFloat64, math.MaxFloat64, math.MaxFloat64}) &&
		min(r.Reads, r.Writes, r.Bytes, r.Examined) >= 0
}

type splitEvidence struct {
	MeasuredAt   time.Time            `json:"measured_at"`
	CatalogSpare *float64             `json:"catalog_spare_2pc_per_second"`
	Stores       []splitStoreEvidence `json:"stores"`
}

type splitStoreEvidence struct {
	StoreID        uint64    `json:"store_id"`
	SharedHeadroom *bool     `json:"shared_headroom"`
	LeaderRoom     splitRate `json:"extra_leader_room"`
}

func (e splitEvidence) fresh(now time.Time, window time.Duration) bool {
	age := now.Sub(e.MeasuredAt)
	return !e.MeasuredAt.IsZero() && age >= 0 && age < 2*window
}

func (e splitEvidence) check(route *cluster.ShardRoute, now time.Time, window time.Duration) splitReason {
	if !e.fresh(now, window) || e.CatalogSpare == nil || !finite(*e.CatalogSpare) || *e.CatalogSpare < 0 ||
		len(e.Stores) != len(route.Replicas) || len(e.Stores) > maxSplitStoreCount {
		return splitMissingEvidence
	}
	seen := make(map[uint64]bool, len(e.Stores))
	busy := *e.CatalogSpare == 0
	for _, store := range e.Stores {
		if store.StoreID == 0 || seen[store.StoreID] || store.SharedHeadroom == nil || !validSplitRate(store.LeaderRoom) {
			return splitMissingEvidence
		}
		if !slices.ContainsFunc(route.Replicas, func(replica *cluster.ShardReplica) bool {
			return !replica.Learner && replica.GetStore().GetStoreId() == store.StoreID
		}) {
			return splitMissingEvidence
		}
		seen[store.StoreID] = true
		busy = busy || !*store.SharedHeadroom
	}
	if busy {
		return splitSharedBottleneck
	}
	return splitRecommended
}

type splitWindowEstimate struct {
	Total             splitRate `json:"total"`
	Parent            splitRate `json:"parent"`
	Child             splitRate `json:"child"`
	Retry             splitRate `json:"retry"`
	Unattributed      splitRate `json:"unattributed"`
	AddedTwoPhase     float64   `json:"added_2pc_per_second"`
	AddedParticipants float64   `json:"added_participants_per_second"`
	CrossingScans     float64   `json:"crossing_scan_pages_per_second"`
	Relief            float64   `json:"minimum_relief_fraction"`
}

type splitChoice struct {
	boundary []byte
	storeID  uint64
	relief   float64
	windows  []splitWindowEstimate
}

type splitWindowModel struct {
	window   splitWorkWindow
	sampled  splitWork
	kinds    [splitWorkKindCount]uint64
	total    splitRate
	pressure float64
}

func modelSplitWindows(windows []splitWorkWindow, p splitPolicy, seconds float64) ([]splitWindowModel, splitReason) {
	if len(windows) != splitHistoryWindows {
		return nil, splitMissingSamples
	}
	models := make([]splitWindowModel, 0, len(windows))
	for i, w := range windows {
		if len(w.items) < minSplitSamples {
			return nil, splitMissingSamples
		}
		for _, part := range w.spread {
			pressure := part.perSecond(seconds / float64(len(w.spread))).pressure(p.ShardCeiling)
			if pressure < p.Clear {
				return nil, splitNotSustained
			}
		}
		other := w.attempts[splitRetry] + w.attempts[splitUnknown]
		if float64(other)/float64(w.attempts[splitFirst]+other) > p.MaxUnattributed {
			return nil, splitUnattributedWork
		}
		total := w.work[splitFirst].perSecond(seconds)
		extra := w.work[splitRetry]
		extra.add(w.work[splitUnknown])
		var excessWork bool
		for i, count := range [...]uint64{extra.Reads, extra.Writes, extra.Bytes, extra.Examined} {
			first := [...]uint64{w.work[splitFirst].Reads, w.work[splitFirst].Writes, w.work[splitFirst].Bytes, w.work[splitFirst].Examined}[i]
			if count != 0 && float64(count)/float64(first+count) > p.MaxUnattributed {
				excessWork = true
			}
		}
		if excessWork {
			return nil, splitUnattributedWork
		}
		model := splitWindowModel{window: w, total: total, pressure: total.pressure(p.ShardCeiling)}
		if !finite(model.pressure) {
			return nil, splitMissingEvidence
		}
		if model.pressure < p.Clear || (i == len(windows)-1 && model.pressure < p.Trigger) {
			return nil, splitNotSustained
		}
		for _, item := range w.items {
			model.sampled.add(item.work)
			model.kinds[item.kind]++
		}
		for kind, count := range w.kinds {
			if count != 0 && model.kinds[kind] == 0 {
				return nil, splitMissingSamples
			}
		}
		coverage := model.sampled.perSecond(seconds)
		if (coverage.Reads == 0 && total.Reads != 0) || (coverage.Writes == 0 && total.Writes != 0) ||
			(coverage.Bytes == 0 && total.Bytes != 0) || (coverage.Examined == 0 && total.Examined != 0) {
			return nil, splitMissingSamples
		}
		models = append(models, model)
	}
	return models, splitRecommended
}

func splitWorkFraction(sample, aggregate uint64, total float64) float64 {
	if aggregate == 0 {
		return 0
	}
	return total * float64(sample) / float64(aggregate)
}

func (m splitWindowModel) scale(work splitWork) splitRate {
	return splitRate{
		splitWorkFraction(work.Reads, m.sampled.Reads, m.total.Reads),
		splitWorkFraction(work.Writes, m.sampled.Writes, m.total.Writes),
		splitWorkFraction(work.Bytes, m.sampled.Bytes, m.total.Bytes),
		splitWorkFraction(work.Examined, m.sampled.Examined, m.total.Examined),
	}
}

func (m splitWindowModel) estimate(key []byte, p splitPolicy, seconds float64) (splitWindowEstimate, splitReason) {
	var left, right, crossing splitWork
	var crossed [splitWorkKindCount]uint64
	for _, item := range m.window.items {
		scanCrosses := item.kind == splitScan && bytes.Compare(item.scanStart, key) < 0 &&
			(item.scanEnd == nil || bytes.Compare(key, item.scanEnd) < 0)
		switch {
		case scanCrosses:
			crossing.add(item.work)
			crossed[item.kind]++
		case bytes.Compare(item.high, key) < 0:
			left.add(item.work)
		case bytes.Compare(item.low, key) >= 0:
			right.add(item.work)
		default:
			crossing.add(item.work)
			crossed[item.kind]++
		}
	}
	if min(m.scale(left).pressure(p.ShardCeiling), m.scale(right).pressure(p.ShardCeiling)) < p.MinSideFraction*m.pressure {
		return splitWindowEstimate{}, splitUnsplittable
	}
	// Work that crosses a candidate is not assumed to disappear or divide
	// evenly. Charge it to both sides when computing possible relief.
	left.add(crossing)
	right.add(crossing)
	parent, child := m.scale(left), m.scale(right)
	relief := 1 - max(parent.pressure(p.ShardCeiling), child.pressure(p.ShardCeiling))/m.pressure
	if relief < p.MinReliefFraction {
		return splitWindowEstimate{}, splitUnsplittable
	}
	rate := func(kind splitWorkKind) float64 {
		return splitWorkFraction(crossed[kind], m.kinds[kind], float64(m.window.kinds[kind])/seconds)
	}
	twoPhase, participants := rate(splitOnePhase), rate(splitParticipant)
	// BatchGet has no fanout: crossing turns a working request into an error.
	if crossed[splitBatchGet] != 0 || twoPhase > p.MaxAddedTwoPhase || participants > p.MaxAddedParticipants {
		return splitWindowEstimate{}, splitOperationCost
	}
	return splitWindowEstimate{
		Total: m.total, Parent: parent, Child: child,
		Retry: m.window.work[splitRetry].perSecond(seconds), Unattributed: m.window.work[splitUnknown].perSecond(seconds),
		AddedTwoPhase: twoPhase, AddedParticipants: participants, CrossingScans: rate(splitScan), Relief: relief,
	}, splitRecommended
}

func chooseSplit(ctx context.Context, route *cluster.ShardRoute, leaderStore uint64, windows []splitWorkWindow,
	windowDuration time.Duration, p splitPolicy, evidence splitEvidence,
) (splitChoice, splitReason) {
	seconds := windowDuration.Seconds()
	models, reason := modelSplitWindows(windows, p, seconds)
	if reason != splitRecommended {
		return splitChoice{}, reason
	}
	var keys [][]byte
	for _, w := range windows {
		for _, item := range w.items {
			if mvcc.InteriorSplitBoundary(route.Range, item.low) {
				keys = append(keys, item.low)
			}
			if ks, _, ok := mvcc.SplitPhysicalPosition(item.low); ok {
				if bare := mvcc.PhysicalPosition(ks, nil); mvcc.InteriorSplitBoundary(route.Range, bare) {
					keys = append(keys, bare)
				}
			}
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	keys = slices.CompactFunc(keys, bytes.Equal)
	var best splitChoice
	reason = splitUnsplittable
	for _, key := range keys {
		if ctx.Err() != nil {
			return splitChoice{}, splitUnavailable
		}
		choice, skip := evaluateSplit(key, models, p, evidence, leaderStore, seconds)
		if skip != splitRecommended {
			reason = max(reason, skip)
			continue
		}
		if choice.relief > best.relief {
			best = choice
		}
	}
	if best.storeID == 0 {
		return splitChoice{}, reason
	}
	return best, splitRecommended
}

func evaluateSplit(key []byte, models []splitWindowModel, p splitPolicy, evidence splitEvidence,
	leaderStore uint64, seconds float64,
) (splitChoice, splitReason) {
	choice := splitChoice{boundary: key, relief: 1}
	for _, m := range models {
		estimate, reason := m.estimate(key, p, seconds)
		if reason != splitRecommended {
			return splitChoice{}, reason
		}
		if estimate.AddedTwoPhase > *evidence.CatalogSpare {
			return splitChoice{}, splitSharedBottleneck
		}
		choice.relief = min(choice.relief, estimate.Relief)
		choice.windows = append(choice.windows, estimate)
	}
	for _, store := range evidence.Stores {
		if store.StoreID != leaderStore && fitsSplitLeader(store.LeaderRoom, choice.windows) &&
			(choice.storeID == 0 || store.StoreID < choice.storeID) {
			choice.storeID = store.StoreID
		}
	}
	if choice.storeID == 0 {
		return splitChoice{}, splitPlacement
	}
	return choice, splitRecommended
}

func fitsSplitLeader(room splitRate, windows []splitWindowEstimate) bool {
	for _, window := range windows {
		if !window.Child.fits(room) {
			return false
		}
	}
	return true
}
