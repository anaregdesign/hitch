package node

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestAutomaticAgesAdvanceOncePerEpochAndCatalogTick(t *testing.T) {
	var ages automaticAges
	routes := []*cluster.ShardRoute{testSplitRoute(), testSplitRoute(), testSplitRoute()}
	for i, r := range routes {
		r.Target.ShardId = uint64(i + 2)
	}
	middle := routes[1].Target
	for tick := uint64(0); tick < 3; tick++ {
		ages.advance(1, routes)
		// The middle shard participates in two merge candidates and a split.
		for range 3 {
			if got := ages.age(middle); got != tick {
				t.Fatalf("tick %d: age=%d", tick, got)
			}
		}
	}
	middle.RangeEpoch++
	ages.advance(1, routes[:2])
	if ages.age(middle) != 0 || ages.age(routes[0].Target) != 3 || len(ages.ticks) != 2 {
		t.Fatalf("did not reset split/merge epoch or retire absent shards: %v", ages)
	}
	ages.advance(2, routes[:2])
	if ages.age(routes[0].Target) != 0 || ages.age(middle) != 0 {
		t.Fatal("new Catalog term inherited prior tick ages")
	}
	ages.ticks[[2]uint64{middle.ShardId, middle.RangeEpoch}] = math.MaxUint64
	ages.advance(2, routes)
	if ages.age(middle) != math.MaxUint64 {
		t.Fatal("age wrapped around")
	}
}

func TestMergeSuppressesRisingLoadWithoutThreeSplitWindows(t *testing.T) {
	now := time.Unix(0, 0)
	s := newSplitSampler(func() time.Time { return now }, time.Second)
	epoch := splitSampleEpoch{rangeEpoch: 1}
	record := func(k splitAttempt) { s.record(2, epoch, k, splitWorkItem{work: splitWork{Reads: 1}}) }
	// The first window is quiet. Only the last two complete windows matter.
	now = now.Add(time.Second)
	record(splitFirst)
	if s.trafficRising(2, epoch) {
		t.Fatal("used an incomplete window")
	}
	now = now.Add(time.Second)
	if !s.trafficRising(2, epoch) {
		t.Fatal("missed growth from a quiet window")
	}
	record(splitFirst)
	record(splitRetry)
	now = now.Add(time.Second)
	if !s.trafficRising(2, epoch) || s.trafficRising(2, splitSampleEpoch{rangeEpoch: 2}) {
		t.Fatal("incorrect retry or epoch accounting")
	}
	now = now.Add(time.Second)
	if s.trafficRising(2, epoch) {
		t.Fatal("counted a quiet window as growth")
	}
}

func TestSizePolicyBoundaries(t *testing.T) {
	h := SizeHysteresisPolicy{Mode: "size", SplitBytesThreshold: 8, MergeBytesThreshold: 2, MinTransitionCooldownAge: 1}
	if !h.MayAutoSplit(ShardAutoTelemetry{EstimatedBytes: 8, AgeSinceLastTransition: 1}) ||
		h.MayAutoSplit(ShardAutoTelemetry{EstimatedBytes: 7, AgeSinceLastTransition: 1}) {
		t.Fatal("expected an inclusive split threshold")
	}
	if h.MayAutoMergePair(ShardAutoTelemetry{EstimatedBytes: math.MaxUint64, AgeSinceLastTransition: 1},
		ShardAutoTelemetry{EstimatedBytes: 1, AgeSinceLastTransition: 1}) {
		t.Fatal("overflow admitted an oversized pair")
	}
	route := testSplitRoute()
	other := testSplitRoute()
	other.Replicas[2] = other.Replicas[1]
	if sameVoterPlacement(route, other) {
		t.Fatal("duplicate store in adjacent voter set")
	}
	// A merge-only policy remains valid, even with supplied measurements,
	// but it must not become a split policy with zero trigger and clearance.
	p := testSplitPolicy()
	p.Trigger, p.Clear, p.Hysteresis = 0, 0, &h
	model, err := json.Marshal(p)
	if err != nil || !p.valid() {
		t.Fatalf("merge-only policy: %v", err)
	}
	body, err := json.Marshal(testSplitEvidence(time.Now(), route))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := automaticInput(model, body, route.Target); err == nil {
		t.Fatal("accepted zero traffic thresholds for automatic split")
	}
}

func TestAutomaticSplitRequiresSizeAndAgeWhenConfigured(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "size-and-traffic", false, "secondary:")
	leader := func() *qualificationStore { return f.leader(catalogGroupID) }
	route := leader().node.catalog.Route(2)
	keys := [][]byte{[]byte("alpha"), []byte("zulu")}
	for _, key := range keys {
		f.apply(2, f.onePhase(route.Target, key, []byte("small")))
	}
	p := testSplitPolicy()
	p.Hysteresis = &SizeHysteresisPolicy{SplitBytesThreshold: 64 << 10, MergeBytesThreshold: 16 << 10, MinTransitionCooldownAge: 1}
	enabled := true
	var configured catalog.AutomaticCommandResult
	f.call(leader(), f.operator, http.MethodPost, automaticPolicyPath, automaticPolicyUpdate{
		Enabled: &enabled, Policy: &p,
		Limits:   &catalog.AutomaticLimits{Operations: 8, OperationBytes: 2 << 20, Shards: 8, Active: 1, PerStore: 1, CooldownSecs: 60, FenceSecs: 45},
		Evidence: []automaticEvidence{{Target: route.Target, Evidence: testSplitEvidence(time.Now(), route)}},
	}, &configured, http.StatusOK)
	f.installSplitWindows(route.Target, keys)
	tick := func(want string) {
		t.Helper()
		f.wait("controller reason "+want, func() bool {
			var out automaticTickResult
			f.call(leader(), f.controller, http.MethodPost, automaticTickPath, automaticTickRequest{Incarnation: route.Target.ClusterIncarnation}, &out, http.StatusOK)
			if out.Reason == "admitted" && want != "admitted" {
				t.Fatalf("automatic split bypassed %s", want)
			}
			return out.Reason == want
		})
	}
	tick("cooldown_or_oversized_seed")
	tick("below_split_threshold")
	f.apply(2, f.onePhase(route.Target, keys[1], bytes.Repeat([]byte("v"), 128<<10)))
	f.installSplitWindows(route.Target, keys)
	tick("admitted")
	f.wait("split passed the final size check", func() bool {
		right := leader().node.catalog.Lookup(mvcc.PhysicalPosition("default", keys[1]))
		return right != nil && right.Target.ShardId != route.Target.ShardId
	})
}
