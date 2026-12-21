package catalog

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func requestMerge(id byte, left, right *cluster.ShardTarget) *cluster.SubmitTopologyChangeRequest {
	return &cluster.SubmitTopologyChangeRequest{
		Id: topologyID(id),
		Change: &cluster.SubmitTopologyChangeRequest_MergeShard{MergeShard: &cluster.MergeShard{
			LeftTarget:  left,
			RightTarget: right,
		}},
	}
}

func completeSplit(t *testing.T, f *testCatalog, id byte, target *cluster.ShardTarget, key []byte) (*cluster.ShardRoute, *cluster.ShardRoute) {
	t.Helper()
	change, err := f.submit(requestSplit(id, target, key))
	if err != nil || change.GetState() != inProgress {
		t.Fatalf("submit split %d: %v (%v)", id, change, err)
	}
	if _, err := f.report(1, &cluster.TopologyStepId{Change: change.Id, Kind: fenceParent}); err != nil {
		t.Fatal(err)
	}
	for _, voter := range []uint64{1, 2, 3} {
		if _, err := f.report(voter, &cluster.TopologyStepId{Change: change.Id, Kind: bootstrapChild}); err != nil {
			t.Fatal(err)
		}
	}
	left := f.machine.Route(target.ShardId)
	right := f.machine.Lookup(key)
	if left == nil || right == nil {
		t.Fatalf("missing split routes for %x", key)
	}
	return left, right
}

func voterRoute(ids ...uint64) *cluster.ShardRoute {
	r := new(cluster.ShardRoute)
	for _, id := range ids {
		r.Replicas = append(r.Replicas, &cluster.ShardReplica{Store: &cluster.StoreEndpoint{StoreId: id}})
	}
	return r
}

func TestMergeVoterStoreOrder(t *testing.T) {
	left := voterRoute(1, 2, 3)
	for _, ids := range [][]uint64{
		{1, 2, 3}, {1, 3, 2}, {2, 1, 3}, {2, 3, 1}, {3, 1, 2}, {3, 2, 1},
	} {
		if !sameVoterStores(left, voterRoute(ids...)) {
			t.Errorf("reordered voter stores rejected: %v", ids)
		}
	}
	learner := voterRoute(3, 1, 2)
	learner.Replicas[0].Learner = true
	if sameVoterStores(left, voterRoute(3, 1, 4)) || sameVoterStores(left, learner) {
		t.Error("accepted a mismatched voter set")
	}
}

func TestMergeShardLifecyclePhasePruningAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "catalog")
	bootstrapID := []byte("three provisioned seed Stores")
	machine, err := Open(dir, bootstrapID, false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = machine.Close()
		}
	})
	stores := []*cluster.StoreEndpoint{
		{StoreId: 1, Origin: "https://store-1:2000"},
		{StoreId: 2, Origin: "https://store-2:2000"},
		{StoreId: 3, Origin: "https://store-3:2000"},
	}
	route := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: testIncarnation},
		Range:  &cluster.PhysicalKeyRange{},
		Replicas: []*cluster.ShardReplica{
			{ReplicaId: 1, Store: stores[0]},
			{ReplicaId: 2, Store: stores[1]},
			{ReplicaId: 3, Store: stores[2]},
		},
	}
	if err := machine.BootstrapTopology(testIncarnation, []*cluster.ShardRoute{route}, stores); err != nil {
		t.Fatal(err)
	}
	f := &testCatalog{machine: machine, t: t}

	// Split [0x00, inf) -> L=["", "default\x00g"), M=["default\x00g", "default\x00p"), R=["default\x00p", "").
	left, right := completeSplit(t, f, 1, f.machine.Route(2).Target, []byte("default\x00p"))
	left, middle := completeSplit(t, f, 2, left.Target, []byte("default\x00g"))

	// Reject non-adjacent and reversed merge requests.
	if _, err := f.submit(requestMerge(3, left.Target, right.Target)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected non-adjacent merge rejection, got %v", err)
	}
	if _, err := f.submit(requestMerge(3, middle.Target, left.Target)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected reversed merge rejection, got %v", err)
	}
	if _, err := f.submit(requestMerge(3, left.Target, left.Target)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected self-merge rejection, got %v", err)
	}

	// Start an uncertified phase-floor seal and acknowledge on middle (which will be merged away).
	for range 5 {
		f.apply([]byte{AllocateCommand})
	}
	sealCmd, err := PhaseCommand(PhaseRequest{Store: 1})
	if err != nil {
		t.Fatal(err)
	}
	floor, err := DecodePhaseFloor(f.apply(sealCmd))
	if err != nil || floor.Through == 0 {
		t.Fatalf("seal phase floor: %+v, %v", floor, err)
	}
	ackMiddle, err := PhaseCommand(PhaseRequest{Store: 1, Target: middle.Target, Through: floor.Through})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodePhaseFloor(f.apply(ackMiddle)); err != nil {
		t.Fatalf("ack middle phase floor: %v", err)
	}

	// Submit MergeShard(left, middle).
	mergeReq := requestMerge(4, left.Target, middle.Target)
	op, err := f.submit(mergeReq)
	if err != nil || op.GetState() != inProgress {
		t.Fatalf("submit merge: %v (%v)", op, err)
	}

	// Both left and middle must be marked busy while merge is in progress.
	if _, err := f.submit(requestSplit(5, left.Target, []byte("default\x00c"))); !errors.Is(err, ErrBusy) {
		t.Fatalf("expected left target busy during merge, got %v", err)
	}
	if _, err := f.submit(requestSplit(5, middle.Target, []byte("default\x00k"))); !errors.Is(err, ErrBusy) {
		t.Fatalf("expected right target busy during merge, got %v", err)
	}

	// Deferral diagnostic updates status detail without advancing step.
	step, err := f.report(1, &cluster.TopologyStepId{Change: op.Id, Kind: deferMergeQuiesce})
	if err != nil || step.GetId().GetKind() != fenceMergeSource {
		t.Fatalf("defer merge quiesce: %v (%v)", step, err)
	}
	status, err := f.machine.Operation(op.Id)
	if err != nil || status.Detail != mergeQuiesceDeferred {
		t.Fatalf("unexpected defer detail: %+v, %v", status, err)
	}

	// Fence merge source transitions step to ABSORB_MERGE_SOURCE on left.
	step, err = f.report(1, &cluster.TopologyStepId{Change: op.Id, Kind: fenceMergeSource})
	if err != nil || step.GetId().GetKind() != absorbMergeSource || !proto.Equal(step.GetSource().GetTarget(), left.Target) {
		t.Fatalf("fence merge source: %v (%v)", step, err)
	}

	// Absorb merge source atomically publishes merged L' and deletes middle from routes and phaseSeal.Acks.
	step, err = f.report(1, &cluster.TopologyStepId{Change: op.Id, Kind: absorbMergeSource})
	if err != nil || step.GetId().GetKind() != retireMergeSource {
		t.Fatalf("absorb merge source: %v (%v)", step, err)
	}
	if f.machine.Route(middle.Target.ShardId) != nil {
		t.Fatalf("merged source shard %d still present in routes", middle.Target.ShardId)
	}
	merged := f.machine.Route(left.Target.ShardId)
	if merged == nil || !bytes.Equal(merged.Range.Start, nil) || !bytes.Equal(merged.Range.End, []byte("default\x00p")) {
		t.Fatalf("unexpected merged route: %v", merged)
	}

	// Reopen from Tarp disk and verify Snapshot/Restore while retireMergeSource is outstanding and phase seal is active.
	if err := machine.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	reopened, err := Open(dir, bootstrapID, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatalf("reopen catalog after merge absorb: %v", err)
	}
	machine = reopened
	closed = false
	f.machine = reopened

	other := openTestCatalog(t)
	f.snapshotTo(other)

	// Certify the phase floor across the remaining two shards (merged and right).
	for _, target := range []*cluster.ShardTarget{merged.Target, right.Target} {
		ack, err := PhaseCommand(PhaseRequest{Store: 1, Target: target, Through: floor.Through})
		if err != nil {
			t.Fatal(err)
		}
		floor, err = DecodePhaseFloor(f.apply(ack))
		if err != nil {
			t.Fatalf("ack phase floor on %d: %v", target.ShardId, err)
		}
	}
	if floor.Certified != floor.Through {
		t.Fatalf("expected phase floor certified at %d, got %+v", floor.Through, floor)
	}

	// Retire merge source across all three voters; detail clears only after the final voter reports.
	for i, voter := range []uint64{1, 2, 3} {
		nextStep, err := f.report(voter, &cluster.TopologyStepId{Change: op.Id, Kind: retireMergeSource})
		if err != nil {
			t.Fatalf("retire voter %d: %v", voter, err)
		}
		if nextStep != nil {
			t.Fatalf("voter %d still assigned after reporting retire: %v", voter, nextStep)
		}
		current, err := f.machine.Operation(op.Id)
		if err != nil {
			t.Fatal(err)
		}
		if i < 2 && current.Detail == "" {
			t.Fatalf("expected outstanding retire detail after voter %d", voter)
		}
		if i == 2 && current.Detail != "" {
			t.Fatalf("expected empty detail after all voters retired, got %q", current.Detail)
		}
	}

	// Merge the remaining two shards back into a single [0x00, inf) shard.
	finalOp, err := f.submit(requestMerge(6, merged.Target, right.Target))
	if err != nil {
		t.Fatalf("submit final merge: %v", err)
	}
	if _, err := f.report(1, &cluster.TopologyStepId{Change: finalOp.Id, Kind: fenceMergeSource}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.report(1, &cluster.TopologyStepId{Change: finalOp.Id, Kind: absorbMergeSource}); err != nil {
		t.Fatal(err)
	}
	routes := f.machine.Routes()
	if len(routes) != 1 || len(routes[0].Range.Start) != 0 || len(routes[0].Range.End) != 0 {
		t.Fatalf("expected single full-domain route after final merge, got %v", routes)
	}
}

func TestExpireMergeQuiesceLeavesRoutesIntact(t *testing.T) {
	f := openTestCatalog(t)
	left, right := completeSplit(t, f, 1, f.machine.Route(2).Target, []byte("default\x00m"))

	op, err := f.submit(requestMerge(2, left.Target, right.Target))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.report(1, &cluster.TopologyStepId{Change: op.Id, Kind: expireMergeQuiesce}); err != nil {
		t.Fatalf("expire merge quiesce: %v", err)
	}
	status, err := f.machine.Operation(op.Id)
	if err != nil || status.State != failed || status.Detail != mergeQuiesceExpired {
		t.Fatalf("unexpected expired merge status: %+v, %v", status, err)
	}
	if len(f.machine.Routes()) != 2 {
		t.Fatalf("expired merge altered routes: %v", f.machine.Routes())
	}
	other := openTestCatalog(t)
	f.snapshotTo(other)
}

func TestAutomaticMergeAndPerKeyspaceCooldown(t *testing.T) {
	f := openTestCatalog(t)
	// Partition into keyspace "alpha" (two shards) and keyspace "beta" (two shards):
	// ["", "beta\x00"), ["beta\x00", "") -> split each in half.
	alphaAll, betaAll := completeSplit(t, f, 1, f.machine.Route(2).Target, []byte("beta\x00"))
	alphaLeft, alphaRight := completeSplit(t, f, 2, alphaAll.Target, []byte("alpha\x00m"))
	betaLeft, betaRight := completeSplit(t, f, 3, betaAll.Target, []byte("beta\x00m"))

	policy := automaticFixturePolicy(alphaLeft.Target)
	policy.Evidence = []AutomaticEvidence{
		{Target: alphaLeft.Target, Body: []byte("{}")},
		{Target: alphaRight.Target, Body: []byte("{}")},
		{Target: betaLeft.Target, Body: []byte("{}")},
		{Target: betaRight.Target, Body: []byte("{}")},
	}
	cfg, err := f.automatic(AutomaticCommandInput{Action: ConfigureAutomatic, Now: 100, Policy: policy})
	if err != nil {
		t.Fatal(err)
	}

	mergeID := AutomaticMergeID(alphaLeft.Target, alphaRight.Target, cfg.Revision)
	admitted, err := f.automatic(AutomaticCommandInput{
		Action:      AdmitAutomaticMerge,
		Now:         101,
		Revision:    cfg.Revision,
		ID:          mergeID,
		Target:      alphaLeft.Target,
		RightTarget: alphaRight.Target,
	})
	if err != nil {
		t.Fatalf("admit automatic merge: %v", err)
	}
	changeID := admitted.Status.Decision.Id
	if _, err := f.report(1, &cluster.TopologyStepId{Change: changeID, Kind: fenceMergeSource}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.report(1, &cluster.TopologyStepId{Change: changeID, Kind: absorbMergeSource}); err != nil {
		t.Fatal(err)
	}
	// Cannot settle cooldown until all voters retire the fenced merge source.
	if _, err := f.automatic(AutomaticCommandInput{Action: SettleAutomaticSplit, Now: 105, ID: mergeID}); !errors.Is(err, ErrBusy) {
		t.Fatalf("settled automatic merge before source retirement: %v", err)
	}
	for _, voter := range []uint64{1, 2, 3} {
		if _, err := f.report(voter, &cluster.TopologyStepId{Change: changeID, Kind: retireMergeSource}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.automatic(AutomaticCommandInput{Action: SettleAutomaticSplit, Now: 110, ID: mergeID}); err != nil {
		t.Fatalf("settle automatic merge: %v", err)
	}

	alphaMerged := f.machine.Route(alphaLeft.Target.ShardId)
	policy.Evidence = []AutomaticEvidence{
		{Target: alphaMerged.Target, Body: []byte("{}")},
		{Target: betaLeft.Target, Body: []byte("{}")},
		{Target: betaRight.Target, Body: []byte("{}")},
	}
	fresh, err := f.automatic(AutomaticCommandInput{Action: ConfigureAutomatic, Now: 111, Revision: cfg.Revision, Policy: policy})
	if err != nil {
		t.Fatal(err)
	}

	// Re-splitting keyspace "alpha" within cooldown (Now=115 < 120) must be rejected with ErrAutomaticCooldown.
	if err := f.machine.CheckAutomaticSplitPrecheck(alphaMerged.Target, fresh.Revision, 115); !errors.Is(err, ErrAutomaticCooldown) {
		t.Fatalf("expected per-keyspace cooldown on alpha split, got %v", err)
	}
	// Keyspace "beta" does NOT share keyspace with ["", "beta\x00"), so beta can merge immediately!
	if err := f.machine.CheckAutomaticMergePrecheck(betaLeft.Target, betaRight.Target, fresh.Revision, 115); err != nil {
		t.Fatalf("independent keyspace beta blocked by alpha cooldown: %v", err)
	}
	// After cooldown expires (Now=121 >= 120), alpha is eligible again.
	if err := f.machine.CheckAutomaticSplitPrecheck(alphaMerged.Target, fresh.Revision, 121); err != nil {
		t.Fatalf("expected alpha eligible after cooldown expiry, got %v", err)
	}

	other := openTestCatalog(t)
	f.snapshotTo(other)
}
