package catalog

import (
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func testAutomaticBudget() automaticSplitBudget {
	return automaticSplitBudget{
		maxOperations: 8, maxOperationBytes: 32 << 10, maxShards: 8, maxActive: 8, maxActivePerStore: 8,
	}
}

func (f *testCatalog) automaticSplit(req *cluster.SubmitTopologyChangeRequest, budget automaticSplitBudget, enabled, checked bool) (*cluster.TopologyChange, error) {
	f.t.Helper()
	c := f.machine
	c.mu.Lock()
	defer c.mu.Unlock()
	next, result, err := c.topology.planAutomaticSplit(req, budget, enabled, checked)
	if err != nil || next == c.topology {
		return result, err
	}
	// No command or API invokes this path in production. Persist the planned
	// rows with the same atomic batch as real Catalog apply for recovery tests.
	outcome, err := topologyOutcome(&cluster.SubmitTopologyChangeResponse{Operation: result}, nil)
	if err != nil {
		return nil, err
	}
	if err := c.persist(f.index+1, c.timestampHighWater, submitCommand, outcome, next, false); err != nil {
		return nil, err
	}
	f.index++
	return result, nil
}

func TestPrivateAutomaticAdmissionRemembersRejectionsAcrossCatalogRecovery(t *testing.T) {
	f := openTestCatalog(t)
	target := f.machine.Route(2).Target
	request := requestSplit(11, target, []byte{0, 0, 0, 1, 'm'})
	budget := testAutomaticBudget()
	if _, err := f.automaticSplit(request, budget, false, true); !errors.Is(err, errAutomaticSplitsDisabled) {
		t.Fatalf("disabled Catalog admitted a new request: %v", err)
	}
	if _, err := f.automaticSplit(request, budget, true, false); !errors.Is(err, errAutomaticSplitUnverified) {
		t.Fatalf("Catalog admitted without a recheck: %v", err)
	}
	move := &cluster.SubmitTopologyChangeRequest{
		Id:     topologyID(11),
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{Target: target}},
	}
	if _, err := f.automaticSplit(move, budget, true, true); !errors.Is(err, ErrInvalid) {
		t.Fatalf("split-only authority accepted a move: %v", err)
	}
	if result, err := f.automaticSplit(request, budget, true, true); err != nil || result.GetState() != inProgress {
		t.Fatalf("admission returned %v, %v", result, err)
	}
	active, err := f.machine.Assigned(1)
	if err != nil || active.GetId().GetKind() != fenceParent {
		t.Fatalf("expected the existing split path to assign fencing: %v, %v", active, err)
	}
	rejection := proto.CloneOf(active.Id)
	rejection.Kind = RejectSplitSeedReport
	if _, err := f.report(1, rejection); err != nil {
		t.Fatal(err)
	}
	failedResult, err := f.machine.Operation(request.Id)
	if err != nil || failedResult.GetState() != failed {
		t.Fatalf("seed rejection was not durable: %v, %v", failedResult, err)
	}

	// Restore the checkpoint on a new Catalog and reopen its Store disk.
	reopenedDir := filepath.Join(t.TempDir(), "catalog")
	restoredImage, err := f.machine.Snapshot(f.index)
	if err != nil {
		t.Fatal(err)
	}
	c, err := Open(reopenedDir, []byte("restart"), false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Restore(f.index, restoredImage); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err = Open(reopenedDir, []byte("restart"), true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	reopened := &testCatalog{t: t, machine: c, index: f.index}
	if result, err := reopened.automaticSplit(request, automaticSplitBudget{}, false, false); err != nil || !proto.Equal(result, failedResult) {
		t.Fatalf("same request must return the exact terminal status even when disabled: %v, %v", result, err)
	}
	changed := proto.CloneOf(request)
	changed.GetSplitShard().PhysicalSplitKey[4] = 'n'
	if _, err := reopened.automaticSplit(changed, budget, true, true); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("same ID accepted with different bytes: %v", err)
	}
	for i := byte(12); i < 80; i++ {
		other := requestSplit(i, target, []byte{0, 0, 0, 1, 'm'})
		if _, err := reopened.automaticSplit(other, budget, true, true); !errors.Is(err, errAutomaticSplitBackoff) {
			t.Fatalf("persistent bad candidate was not held at attempt %d: %v", i, err)
		}
	}
	if len(c.topology.operations) != 1 || len(c.Routes()) != 1 || reopened.index != f.index {
		t.Fatal("persistent preflight rejection consumed new operation IDs or changed ownership")
	}
}

func TestPrivateAutomaticAdmissionReplaysPublicationDespiteLateVoterDiagnostics(t *testing.T) {
	f := openTestCatalog(t)
	request := requestSplit(1, f.machine.Route(2).Target, []byte{0, 0, 0, 1, 'm'})
	if op, err := f.automaticSplit(request, testAutomaticBudget(), true, true); err != nil || op.GetState() != inProgress {
		t.Fatalf("admission returned %v, %v", op, err)
	}
	if _, err := f.report(1, &cluster.TopologyStepId{Change: request.Id, Kind: fenceParent}); err != nil {
		t.Fatal(err)
	}
	bootstrap := &cluster.TopologyStepId{Change: request.Id, Kind: bootstrapChild}
	for _, voter := range []uint64{1, 2} {
		if _, err := f.report(voter, bootstrap); err != nil {
			t.Fatal(err)
		}
	}
	want := &cluster.TopologyChange{Id: request.Id, State: succeeded}
	assertReplay := func(c *testCatalog) {
		t.Helper()
		index := c.index
		if got, err := c.automaticSplit(request, automaticSplitBudget{}, false, false); err != nil || !proto.Equal(got, want) ||
			c.index != index || len(c.machine.Routes()) != 2 {
			t.Fatalf("exact publication replay wrote state or changed result: %v, %v", got, err)
		}
	}
	live, err := f.machine.Operation(request.Id)
	if err != nil || live.GetState() != succeeded || live.GetDetail() != splitOutstanding {
		t.Fatalf("expected publication with an outstanding voter: %v, %v", live, err)
	}
	assertReplay(f)

	if _, err := f.report(3, &cluster.TopologyStepId{Change: request.Id, Kind: DeferSplitBootstrapReport}); err != nil {
		t.Fatal(err)
	}
	recovered := openTestCatalog(t)
	f.snapshotTo(recovered)
	deferred, err := recovered.machine.Operation(request.Id)
	if err != nil || deferred.GetState() != succeeded || deferred.GetDetail() == "" || deferred.GetDetail() == live.GetDetail() {
		t.Fatalf("expected refreshed bootstrap diagnostics after recovery: %v, %v", deferred, err)
	}
	assertReplay(recovered)

	if _, err := recovered.report(3, bootstrap); err != nil {
		t.Fatal(err)
	}
	finished, err := recovered.machine.Operation(request.Id)
	if err != nil || !proto.Equal(finished, want) {
		t.Fatalf("late bootstrap did not clear the live diagnostic: %v, %v", finished, err)
	}
	assertReplay(recovered)
}

func TestPrivateAutomaticAdmissionSerializesCompetingIntents(t *testing.T) {
	f := openTestCatalog(t)
	target := f.machine.Route(2).Target
	requests := []*cluster.SubmitTopologyChangeRequest{
		requestSplit(1, target, []byte{0, 0, 0, 1, 'f'}),
		requestSplit(2, target, []byte{0, 0, 0, 1, 'm'}),
	}
	budget := testAutomaticBudget()
	results := make(chan error, len(requests))
	for _, request := range requests {
		go func() {
			_, err := f.automaticSplit(request, budget, true, true)
			results <- err
		}()
	}
	accepted, busy := 0, 0
	for range requests {
		switch err := <-results; {
		case err == nil:
			accepted++
		case errors.Is(err, ErrBusy):
			busy++
		default:
			t.Fatalf("unexpected Catalog admission result: %v", err)
		}
	}
	if accepted != 1 || busy != 1 || len(f.machine.topology.operations) != 1 || len(f.machine.Routes()) != 1 {
		t.Fatal("competing requests consumed multiple IDs or published routes before bootstrap")
	}
	retry := requestSplit(3, target, []byte{0, 0, 0, 1, 'p'})
	for _, constrain := range []func(*automaticSplitBudget){
		func(b *automaticSplitBudget) { b.maxActive = 1 },
		func(b *automaticSplitBudget) { b.maxShards = 2 },
	} {
		limited := budget
		constrain(&limited)
		if _, err := f.automaticSplit(retry, limited, true, true); !errors.Is(err, errAutomaticSplitBudget) {
			t.Fatalf("in-progress split was not counted before publication: %v", err)
		}
	}
}

func TestPrivateAutomaticAdmissionBudgetsManualAndRetainedWork(t *testing.T) {
	f := openTestCatalog(t)
	create := requestSplit(1, f.machine.Route(2).Target, []byte{0, 0, 0, 1, 'm'})
	if _, err := f.submit(create); err != nil {
		t.Fatal(err)
	}
	if _, err := f.report(1, &cluster.TopologyStepId{Change: create.Id, Kind: fenceParent}); err != nil {
		t.Fatal(err)
	}
	for _, voter := range []uint64{1, 2} {
		if _, err := f.report(voter, &cluster.TopologyStepId{Change: create.Id, Kind: bootstrapChild}); err != nil {
			t.Fatal(err)
		}
	}
	published := f.machine.Route(2)
	next := requestSplit(2, published.Target, []byte{0, 0, 0, 1, 'g'})
	budget := testAutomaticBudget()
	budget.maxActivePerStore = 1
	if _, err := f.automaticSplit(next, budget, true, true); !errors.Is(err, errAutomaticSplitBudget) {
		t.Fatalf("published manual split with an outstanding seed did not charge each Store: %v", err)
	}
	if _, err := f.report(3, &cluster.TopologyStepId{Change: create.Id, Kind: bootstrapChild}); err != nil {
		t.Fatal(err)
	}
	if op, err := f.submit(requestSplit(3, published.Target, []byte{0, 0, 0, 1, 'f'})); err != nil || op.GetState() != inProgress {
		t.Fatalf("could not create fixture manual change: %v, %v", op, err)
	}
	if _, err := f.report(1, &cluster.TopologyStepId{Change: topologyID(3), Kind: RejectSplitSeedReport}); err != nil {
		t.Fatal(err)
	}
	child := f.machine.Lookup([]byte{0, 0, 0, 1, 'z'})
	onChild := requestSplit(4, child.Target, []byte{0, 0, 0, 1, 'z'})
	budget.maxOperations = len(f.machine.topology.operations)
	if _, err := f.automaticSplit(onChild, budget, true, true); !errors.Is(err, errAutomaticSplitBudget) {
		t.Fatalf("completed and preflight-rejected IDs were not charged: %v", err)
	}
	budget = testAutomaticBudget()
	existingBytes := uint64(0)
	for _, op := range f.machine.topology.operations {
		charge, err := automaticSplitRowBytes(op)
		if err != nil {
			t.Fatal(err)
		}
		existingBytes += charge
	}
	temporary := f.machine.topology.edit()
	if _, err := temporary.submit(onChild); err != nil {
		t.Fatal(err)
	}
	candidate := temporary.operations[[16]byte(onChild.Id.RequestId)]
	projected, err := automaticSplitRowBytes(candidate)
	if err != nil {
		t.Fatal(err)
	}
	// A count-compatible request still cannot cross the byte budget.
	budget.maxOperationBytes = existingBytes + projected - 1
	if _, err := f.automaticSplit(onChild, budget, true, true); !errors.Is(err, errAutomaticSplitBudget) {
		t.Fatalf("admission exceeded retained metadata budget: %v", err)
	}
	budget.maxOperationBytes++
	if op, err := f.automaticSplit(onChild, budget, true, true); err != nil || op.GetState() != inProgress {
		t.Fatalf("split exactly at the budget was not admitted: %v, %v", op, err)
	}
	rowKey := append([]byte{topologyPrefix[0], operationFamily}, onChild.Id.RequestId...)
	for _, report := range []struct {
		voter uint64
		kind  cluster.TopologyStepKind
	}{{1, fenceParent}, {1, bootstrapChild}, {2, bootstrapChild}, {3, bootstrapChild}} {
		if _, err := f.report(report.voter, &cluster.TopologyStepId{Change: onChild.Id, Kind: report.kind}); err != nil {
			t.Fatal(err)
		}
		row, err := f.machine.db.Get(rowKey)
		if err != nil {
			t.Fatal(err)
		}
		if stored := uint64(8 + len(rowKey) + len(row)); stored > projected {
			t.Fatalf("durable row grew to %d bytes beyond its %d-byte charge", stored, projected)
		}
	}
}
