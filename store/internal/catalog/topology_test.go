package catalog

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

var testIncarnation = []byte("topology-test-incarnation")

type testCatalog struct {
	t       *testing.T
	machine *Machine
	index   uint64
}

func openTestCatalog(t *testing.T) *testCatalog {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "catalog")
	machine, err := Open(directory, []byte("three provisioned seed Stores"), false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := machine.Close(); err != nil {
			t.Error(err)
		}
	})
	stores := make([]*cluster.StoreEndpoint, 0, 3)
	replicas := make([]*cluster.ShardReplica, 0, 3)
	for id := uint64(1); id <= 3; id++ {
		store := &cluster.StoreEndpoint{StoreId: id, Origin: fmt.Sprintf("https://store-%d:2000", id)}
		stores = append(stores, store)
		replicas = append(replicas, &cluster.ShardReplica{ReplicaId: id, Store: store})
	}
	route := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{
			ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: testIncarnation,
		},
		Range: &cluster.PhysicalKeyRange{}, Replicas: replicas,
	}
	if err := machine.BootstrapTopology(testIncarnation, []*cluster.ShardRoute{route}, stores); err != nil {
		t.Fatal(err)
	}
	return &testCatalog{machine: machine, t: t}
}

func (f *testCatalog) apply(command []byte) []byte {
	f.t.Helper()
	f.index++
	outcome, err := f.machine.Apply(f.index, command)
	if err != nil {
		f.t.Fatalf("apply catalog command at %d: %v", f.index, err)
	}
	return outcome
}

func (f *testCatalog) submit(req *cluster.SubmitTopologyChangeRequest) (*cluster.TopologyChange, error) {
	f.t.Helper()
	command, err := SubmitCommand(req)
	if err != nil {
		return nil, err
	}
	resp, err := DecodeSubmit(f.apply(command))
	return resp.GetOperation(), err
}

func (f *testCatalog) report(store uint64, id *cluster.TopologyStepId) (*cluster.TopologyStep, error) {
	f.t.Helper()
	command, err := ReconcileCommand(&cluster.ReconcileStoreRequest{
		StoreId: store, ClusterIncarnation: testIncarnation, Completed: id, Capabilities: testStoreCapabilities(),
	})
	if err != nil {
		return nil, err
	}
	resp, err := DecodeReconcile(f.apply(command))
	return resp.GetStep(), err
}

func topologyID(id byte) *cluster.TopologyChangeId {
	raw := make([]byte, 16)
	raw[15] = id
	return &cluster.TopologyChangeId{ClusterIncarnation: testIncarnation, RequestId: raw}
}

func requestSplit(id byte, target *cluster.ShardTarget, key []byte) *cluster.SubmitTopologyChangeRequest {
	return &cluster.SubmitTopologyChangeRequest{
		Id: topologyID(id),
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: target, PhysicalSplitKey: key,
		}},
	}
}

func (f *testCatalog) snapshotTo(other *testCatalog) {
	f.t.Helper()
	payload, err := f.machine.Snapshot(f.index)
	if err != nil {
		f.t.Fatal(err)
	}
	if err := other.machine.Restore(f.index, payload); err != nil {
		f.t.Fatal(err)
	}
	recreated, err := other.machine.Snapshot(f.index)
	if err != nil || !bytes.Equal(payload, recreated) {
		f.t.Fatalf("restored catalog image differs: %v", err)
	}
	other.index = f.index
}

func TestSplitPublicationRetainsMissedVoterAssignmentThroughSnapshot(t *testing.T) {
	f := openTestCatalog(t)
	address := []byte("secondary\x00")
	split := requestSplit(1, f.machine.Route(2).Target, address)
	change, err := f.submit(split)
	if err != nil || change.GetState() != inProgress {
		t.Fatalf("submit split: %v (%v)", change, err)
	}
	stage, err := f.machine.Assigned(1)
	if err != nil || stage.GetId().GetKind() != fenceParent {
		t.Fatalf("assign parent fence: %v (%v)", stage, err)
	}
	child := stage.GetChild()
	if child.GetTarget().GetShardId() <= 2 || len(child.Replicas) != 3 || child.Replicas[0].ReplicaId <= 3 {
		t.Fatalf("split did not allocate new identities: %v", child)
	}
	if staged, err := f.report(1, stage.Id); err != nil || staged.GetId().GetKind() != bootstrapChild {
		t.Fatalf("acknowledge parent fence: %v (%v)", staged, err)
	}
	boot := &cluster.TopologyStepId{Change: split.Id, Kind: bootstrapChild}
	if _, err := f.report(1, boot); err != nil {
		t.Fatal(err)
	}
	if _, err := f.report(1, boot); err != nil {
		t.Fatal(err)
	}
	if route := f.machine.Lookup(address); route.GetTarget().GetShardId() != 2 {
		t.Fatalf("published without a majority: %v", route)
	}
	if _, err := f.report(2, boot); err != nil {
		t.Fatal(err)
	}
	if got := f.machine.Lookup(address); !proto.Equal(got, child) {
		t.Fatalf("incorrect child boundary route: %v", got)
	}
	if route := f.machine.Lookup([]byte("default\x00z")); route.GetTarget().GetRangeEpoch() != 2 ||
		!bytes.Equal(route.GetRange().GetEnd(), address) {
		t.Fatalf("incorrect post-split parent: %v", route)
	}
	if ts, err := Timestamp(f.apply([]byte{AllocateCommand})); err != nil || ts != 1 {
		t.Fatalf("allocation at split cut: %d (%v)", ts, err)
	}
	restored := openTestCatalog(t)
	f.snapshotTo(restored)
	if ts, err := Timestamp(restored.apply([]byte{AllocateCommand})); err != nil || ts != 2 {
		t.Fatalf("restored allocation: %d (%v)", ts, err)
	}
	if got, err := restored.submit(split); err != nil || got.GetState() != succeeded {
		t.Fatalf("same ID and intent did not survive split: %v (%v)", got, err)
	}
	conflictingIntent := proto.CloneOf(split)
	conflictingIntent.GetSplitShard().PhysicalSplitKey = []byte("tertiary\x00")
	if _, err := restored.submit(conflictingIntent); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("same ID different intent: %v", err)
	}
	if pending, err := restored.machine.Assigned(3); err != nil || !proto.Equal(pending.GetId(), boot) {
		t.Fatalf("missed voter assignment was lost after publication: %v (%v)", pending, err)
	}
	if retained, err := restored.machine.SeedRetained(split.Id); err != nil || !retained {
		t.Fatalf("split seed released early: %v (%v)", retained, err)
	}
	if _, err := restored.submit(requestSplit(2, restored.machine.Route(2).Target, []byte("default\x00m"))); !errors.Is(err, ErrBusy) {
		t.Fatalf("parent topology changed while seed was required: %v", err)
	}
	if _, err := restored.report(3, boot); err != nil {
		t.Fatal(err)
	}
	if retained, err := restored.machine.SeedRetained(split.Id); err != nil || retained {
		t.Fatalf("finished split left an outstanding seed: %v (%v)", retained, err)
	}
	if next, err := restored.submit(requestSplit(2, restored.machine.Route(2).Target, []byte("default\x00m"))); err != nil ||
		next.GetState() != inProgress {
		t.Fatalf("parent no longer in use cannot be split: %v (%v)", next, err)
	}
}

func TestOversizedSplitReportIsTerminalAcrossCatalogSnapshot(t *testing.T) {
	f := openTestCatalog(t)
	parent := f.machine.Route(2)
	boundary := []byte("default\x00m")
	request := requestSplit(1, parent.Target, boundary)
	if _, err := f.submit(request); err != nil {
		t.Fatal(err)
	}
	step, err := f.machine.Assigned(1)
	if err != nil || step == nil {
		t.Fatalf("split assignment: %v, %v", step, err)
	}
	report := &cluster.TopologyStepId{Change: request.Id, Kind: cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REJECT_SPLIT_SEED}
	if next, err := f.report(1, report); err != nil || next != nil {
		t.Fatalf("failed split still had work: %v, %v", next, err)
	}
	restored := openTestCatalog(t)
	f.snapshotTo(restored)
	for _, late := range []*cluster.TopologyStepId{step.Id, report} {
		if next, err := restored.report(2, late); err != nil || next != nil {
			t.Fatalf("delayed report resurrected failed split: %v, %v", next, err)
		}
	}
	if op, err := restored.submit(request); err != nil || op.GetState() != failed || op.GetDetail() != splitSeedFailure {
		t.Fatalf("replayed split did not retain diagnostic: %v, %v", op, err)
	}
	if routes := restored.machine.Routes(); len(routes) != 1 || !proto.Equal(routes[0], parent) {
		t.Fatalf("failed split changed the catalog layout: %v", routes)
	}
	if next, err := restored.submit(requestSplit(2, parent.Target, boundary)); err != nil || next.GetState() != inProgress {
		t.Fatalf("failed split still monopolizes the parent: %v, %v", next, err)
	}
}

func TestSplitDeferralsPreserveOwnershipAndSurviveCatalogSnapshot(t *testing.T) {
	f := openTestCatalog(t)
	parent := f.machine.Route(2)
	boundary := []byte("default\x00m")
	request := requestSplit(1, parent.Target, boundary)
	if _, err := f.submit(request); err != nil {
		t.Fatal(err)
	}
	report := func(f *testCatalog, store uint64, kind cluster.TopologyStepKind) {
		t.Helper()
		if _, err := f.report(store, &cluster.TopologyStepId{Change: request.Id, Kind: kind}); err != nil {
			t.Fatal(err)
		}
	}
	report(f, 1, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY)
	restored := openTestCatalog(t)
	f.snapshotTo(restored)
	before, err := restored.submit(request)
	if err != nil || before.GetState() != inProgress || !strings.Contains(before.GetDetail(), "capacity deferred") ||
		!proto.Equal(restored.machine.Lookup(boundary), parent) {
		t.Fatalf("pre-fence deferral changed route or durable status: %v, %v", before, err)
	}
	report(restored, 2, fenceParent)
	report(restored, 1, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY) // Late response after a different leader fenced.
	report(restored, 3, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_BOOTSTRAP)
	fenced, err := restored.submit(request)
	if err != nil || fenced.GetState() != inProgress || !strings.Contains(fenced.GetDetail(), "child bootstrap stalled") ||
		!proto.Equal(restored.machine.Lookup(boundary), parent) {
		t.Fatalf("post-fence storage deferral published a partial route: %v, %v", fenced, err)
	}
	report(restored, 1, bootstrapChild)
	report(restored, 2, bootstrapChild)
	published, err := restored.submit(request)
	if err != nil || published.GetState() != succeeded || !strings.Contains(published.GetDetail(), "voter has not finished") ||
		proto.Equal(restored.machine.Lookup(boundary).GetTarget(), parent.Target) {
		t.Fatalf("did not preserve unfinished bootstrap after publication: %v, %v", published, err)
	}
	report(restored, 3, bootstrapChild)
	report(restored, 3, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_BOOTSTRAP)
	complete, err := restored.submit(request)
	if err != nil || complete.GetState() != succeeded || complete.GetDetail() != "" {
		t.Fatalf("stale storage report undid successful replay: %v, %v", complete, err)
	}
}

func TestMovePersistsLearnerReplacementAndLeadershipStages(t *testing.T) {
	f := openTestCatalog(t)
	register := &cluster.SubmitTopologyChangeRequest{
		Id: topologyID(1),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: "https://store-4:2000",
		}},
	}
	if got, err := f.submit(register); err != nil || got.GetState() != succeeded {
		t.Fatalf("register fourth Store: %v (%v)", got, err)
	}
	move := &cluster.SubmitTopologyChangeRequest{
		Id: topologyID(2),
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target: f.machine.Route(2).Target, SourceReplicaId: 3, DestinationStoreId: 4,
		}},
	}
	if got, err := f.submit(move); err != nil || got.GetState() != inProgress {
		t.Fatalf("submit move: %v (%v)", got, err)
	}
	learnerAssignment, err := f.machine.Assigned(4)
	if err != nil || learnerAssignment.GetId().GetKind() != addLearner ||
		!learnerAssignment.GetReplacement().GetIncoming().GetLearner() ||
		learnerAssignment.GetReplacement().GetIncoming().GetReplicaId() <= 3 {
		t.Fatalf("learner assignment: %v (%v)", learnerAssignment, err)
	}
	learner := learnerAssignment.GetReplacement().Incoming.ReplicaId
	if _, err := f.report(4, learnerAssignment.Id); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("unpromoted learner reported add complete: %v", err)
	}
	if _, err := f.report(1, learnerAssignment.Id); err != nil {
		t.Fatal(err)
	}
	if route := f.machine.Route(2); route.Target.MembershipVersion != 2 || !replicaByID(route, learner).GetLearner() {
		t.Fatalf("add did not publish learner: %v", route)
	}
	restored := openTestCatalog(t)
	f.snapshotTo(restored)
	promotion := &cluster.TopologyStepId{Change: move.Id, Kind: promoteLearner}
	if _, err := restored.report(4, promotion); err != nil {
		t.Fatalf("new leader could not report already-committed promotion after restart: %v", err)
	}
	if route := restored.machine.Route(2); route.Target.MembershipVersion != 3 ||
		replicaByID(route, learner).GetLearner() || len(route.Replicas) != 4 {
		t.Fatalf("promoted voter route: %v", route)
	}
	transfer := &cluster.TopologyStepId{Change: move.Id, Kind: transferLeader}
	if _, err := restored.report(1, transfer); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("transfer accepted from an unexpected Store: %v", err)
	}
	if _, err := restored.report(4, transfer); err != nil {
		t.Fatal(err)
	}
	removal := &cluster.TopologyStepId{Change: move.Id, Kind: removeVoter}
	if _, err := restored.report(3, removal); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("outgoing voter reported its own removal: %v", err)
	}
	if _, err := restored.report(2, removal); err != nil {
		t.Fatalf("new leader could not report already-applied removal: %v", err)
	}
	if _, err := restored.report(4, transfer); err != nil {
		t.Fatalf("delayed transfer report after removal: %v", err)
	}
	if route := restored.machine.Route(2); route.Target.MembershipVersion != 4 ||
		replicaByID(route, 3) != nil || len(route.Replicas) != 3 {
		t.Fatalf("wrong final voter route: %v", route)
	}
	if done, err := restored.machine.Operation(move.Id); err != nil || done.GetState() != succeeded {
		t.Fatalf("final move status: %v (%v)", done, err)
	}
}
