package node

import (
	"bytes"
	"fmt"
	"math"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func testSplitPolicy() splitPolicy {
	return splitPolicy{
		ShardCeiling: splitRate{Reads: 1, Writes: 2, Bytes: 10000, Examined: 50},
		Trigger:      1, Clear: 0.8, MinSideFraction: 0.2, MinReliefFraction: 0.2, MaxUnattributed: 0.1,
		MaxAddedTwoPhase: 0.1, MaxAddedParticipants: 0.1, MaxReplicaLag: 16, MaxSeedBytes: 16 << 20,
	}
}

func testSplitEvidence(now time.Time, route *cluster.ShardRoute) splitEvidence {
	headroom, catalogSpare := true, 1.0
	evidence := splitEvidence{MeasuredAt: now, CatalogSpare: &catalogSpare}
	for _, replica := range route.Replicas {
		evidence.Stores = append(evidence.Stores, splitStoreEvidence{
			StoreID: replica.Store.StoreId, SharedHeadroom: &headroom,
			LeaderRoom: splitRate{Reads: 2, Writes: 2, Bytes: 10000, Examined: 200},
		})
	}
	return evidence
}

func testSplitRoute() *cluster.ShardRoute {
	r := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("test-incarnation")},
		Range: &cluster.PhysicalKeyRange{
			Start: mvcc.PhysicalPosition(1, nil),
			End:   mvcc.PhysicalPosition(3, nil),
		},
	}
	for i := uint64(1); i <= 3; i++ {
		r.Replicas = append(r.Replicas, &cluster.ShardReplica{
			ReplicaId: i, Store: &cluster.StoreEndpoint{StoreId: i, Origin: fmt.Sprintf("https://store-%d", i)},
		})
	}
	return r
}

func recordTestSplitWork(s *splitSampler, at *time.Time, record func(int, int), windows int) {
	for window := range windows {
		for part := range 3 {
			*at = s.start.Add(time.Duration(window)*s.duration + time.Duration(part)*s.duration/3 + time.Second)
			record(window, part)
		}
	}
	*at = s.start.Add(time.Duration(windows) * s.duration)
}

func TestChooseSplitUsesOrderedPhysicalWorkAndSkipsUnsafeShapes(t *testing.T) {
	route := testSplitRoute()
	left := mvcc.PhysicalPosition(1, []byte{0xff})
	right := mvcc.PhysicalPosition(2, []byte{0, 0xff})
	for _, tc := range []struct {
		name         string
		want         splitReason
		hotKey       bool
		onlyLast     bool
		oneThird     bool
		fullScan     bool
		crossing     splitWorkKind
		retryHeavy   bool
		noAlternate  bool
		catalogSpare float64
	}{
		{name: "separable across physically ordered Keyspaces", want: splitRecommended},
		{name: "single hot key", hotKey: true, want: splitUnsplittable},
		{name: "one spike", onlyLast: true, want: splitNotSustained},
		{name: "bursts without continuous windows", oneThird: true, want: splitNotSustained},
		{name: "whole range scans", fullScan: true, want: splitUnsplittable},
		{name: "crossing batches would fail", crossing: splitBatchGet, want: splitOperationCost},
		{name: "too many changed 1PCs", crossing: splitOnePhase, want: splitOperationCost},
		{name: "too many new 2PC participants", crossing: splitParticipant, want: splitOperationCost},
		{name: "Catalog cannot absorb conversions", crossing: splitOnePhase, catalogSpare: 0.05, want: splitSharedBottleneck},
		{name: "retry-dominated bytes", retryHeavy: true, want: splitUnattributedWork},
		{name: "no feasible inherited leader", noAlternate: true, want: splitPlacement},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			s := newSplitSampler(func() time.Time { return now }, splitWindowDuration)
			epoch := splitSampleEpoch{1, 1, 1, 1}
			recordTestSplitWork(s, &now, func(window, part int) {
				rhs := right
				if tc.hotKey {
					rhs = left
				}
				pairs := 6
				if tc.onlyLast && window == 2 {
					pairs = 12
				}
				if tc.oneThird && part > 0 {
					return
				}
				if tc.oneThird {
					pairs = 18
				}
				for range pairs {
					for _, key := range [][]byte{left, rhs} {
						item := splitWorkItem{kind: splitGet, low: key, high: key, work: splitWork{Reads: 1, Bytes: 10}}
						if tc.fullScan {
							item.kind, item.scanStart, item.scanEnd = splitScan, route.Range.Start, route.Range.End
							item.work.Examined = 500
						}
						s.record(route.Target.ShardId, epoch, splitFirst, item)
					}
				}
				if tc.crossing != splitGet {
					for range 2 {
						s.record(route.Target.ShardId, epoch, splitFirst,
							splitWorkItem{kind: tc.crossing, low: left, high: right, work: splitWork{Reads: 1, Writes: 1, Bytes: 30}})
					}
				}
				if tc.retryHeavy {
					s.record(route.Target.ShardId, epoch, splitRetry,
						splitWorkItem{kind: splitGet, low: right, high: right, work: splitWork{Reads: 1, Bytes: 1000}})
				}
			}, splitHistoryWindows)
			policy := testSplitPolicy()
			evidence := testSplitEvidence(now, route)
			if tc.onlyLast {
				// Full samples in each window, but not enough first-attempt
				// read work in the early windows to exceed the measured floor.
				policy.ShardCeiling.Reads = 2
			}
			if tc.catalogSpare > 0 {
				evidence.CatalogSpare = &tc.catalogSpare
				policy.MaxAddedTwoPhase = 1
			}
			if tc.noAlternate {
				for i := range evidence.Stores {
					evidence.Stores[i].LeaderRoom = splitRate{}
				}
			}
			windows, _ := s.recent(route.Target.ShardId, epoch)
			choice, got := chooseSplit(t.Context(), route, 1, windows, s.duration, policy, evidence)
			if got != tc.want {
				t.Fatalf("decision = %s, want %s", splitReasonNames[got], splitReasonNames[tc.want])
			}
			if got == splitRecommended && (!bytes.Equal(choice.boundary, right) || choice.storeID != 2 ||
				len(choice.windows) != splitHistoryWindows || math.Abs(choice.windows[0].Child.Reads-0.6) > 1e-9) {
				t.Fatalf("unexpected split estimates: %+v", choice)
			}
		})
	}
}

func TestSplitSamplerKeepsFreshCurrentEpochAndBoundedSamples(t *testing.T) {
	now := time.Now()
	s := newSplitSampler(func() time.Time { return now }, splitWindowDuration)
	epoch := splitSampleEpoch{1, 1, 1, 1}
	route := testSplitRoute()
	shard := route.Target.ShardId
	key := mvcc.PhysicalPosition(1, []byte("retained"))
	item := splitWorkItem{kind: splitGet, low: key, high: key, work: splitWork{Reads: 1, Bytes: 10}}
	recordTestSplitWork(s, &now, func(_, _ int) {
		for range 300 {
			s.record(shard, epoch, splitFirst, item)
		}
		s.record(shard, epoch, splitRetry, item)
	}, splitHistoryWindows)
	windows, through := s.recent(shard, epoch)
	if len(windows) != splitHistoryWindows || !through.Equal(now) {
		t.Fatalf("did not return only completed windows: %d / %v", len(windows), through)
	}
	for _, w := range windows {
		if len(w.items) != splitSamplesPerWindow || w.work[splitFirst].Reads != 900 || w.work[splitRetry].Reads != 3 {
			t.Fatalf("work was not bounded or separated: len=%d work=%+v", len(w.items), w.work)
		}
	}
	for id := shard + 1; id <= shard+splitTrackedShards; id++ {
		s.record(id, epoch, splitFirst, item)
	}
	if len(s.shards) != splitTrackedShards || s.dropped != 1 {
		t.Fatalf("per-Store bound not enforced: shards=%d, drops=%d", len(s.shards), s.dropped)
	}
	replacement := epoch
	replacement.election++
	s.record(shard, replacement, splitFirst, item)
	s.record(shard, epoch, splitFirst, item) // A late completion must not undo the reset.
	if prior, _ := s.recent(shard, epoch); len(prior) != 0 || s.shards[shard].epoch != replacement {
		t.Fatal("serving samples survived a leadership change")
	}
	now = now.Add(5 * s.duration)
	newShard := shard + splitTrackedShards + 1
	s.record(newShard, epoch, splitFirst, item)
	if len(s.shards) != 1 || s.shards[newShard] == nil {
		t.Fatalf("stale tracker capacity was not recovered: %d", len(s.shards))
	}
}

func TestSplitEvidenceRequiresCurrentHeadroomFromEveryAssignedStore(t *testing.T) {
	route := testSplitRoute()
	now := time.Now()
	evidence := testSplitEvidence(now, route)
	if got := evidence.check(route, now.Add(2*splitWindowDuration), splitWindowDuration); got != splitMissingEvidence {
		t.Fatalf("accepted stale capacity evidence: %v", got)
	}
	evidence.Stores[1].SharedHeadroom = new(bool)
	if got := evidence.check(route, now, splitWindowDuration); got != splitSharedBottleneck {
		t.Fatalf("accepted a shared Store bottleneck: %v", got)
	}
	evidence.Stores[1].StoreID = 99
	if got := evidence.check(route, now, splitWindowDuration); got != splitMissingEvidence {
		t.Fatalf("accepted headroom from a Store outside the assignment: %v", got)
	}
}
