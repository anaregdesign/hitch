package mvcc

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestSplitFenceSeedSurvivesParentReplayAndSnapshot(t *testing.T) {
	parentDir := filepath.Join(t.TempDir(), "parent")
	parent := openTestMachine(t, parentDir)
	lower, boundary, pending := []byte{'a'}, []byte{'m', 0}, []byte{'z'}
	applyTestPut(t, parent, 1, 1, lower, []byte("parent"), 1)
	applyTestPut(t, parent, 2, 1, boundary, []byte("child"), 3)
	txn := transaction(parent, 1, pending, 5)
	command, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: parent.Target(), Transaction: txn,
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pending}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(pending, []byte("pending"))}},
	})
	requireNoError(t, err)
	outcome, err := parent.Apply(3, command)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))
	source := parent.Route()
	child := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 7, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: source.Target.ClusterIncarnation},
		Range:  &cluster.PhysicalKeyRange{Start: Address(1, boundary)},
	}
	fence := &cluster.TopologyStep{
		Id:     topologyID(parent, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT),
		Source: source, Assignment: &cluster.TopologyStep_Child{Child: child},
	}
	fenceCommand, err := FenceSplitCommand(fence)
	requireNoError(t, err)
	applyTopologyTest(t, parent, 4, fenceCommand)
	work, _, err := parent.RecoveryWork(t.Context(), nil, 1)
	requireNoError(t, err)
	if len(work) != 0 {
		t.Fatal("parent recovery still served work from the frozen upper range")
	}
	if route := parent.Route(); route.Target.RangeEpoch != 2 || !bytes.Equal(route.Range.End, child.Range.Start) {
		t.Fatalf("parent did not publish the lower range: %v", route)
	}
	seed, err := parent.SplitSeed(child)
	requireNoError(t, err)
	applyTestPut(t, parent, 5, 1, lower, []byte("later parent"), 6)
	parentQuery := getRequest(parent, 1, lower)
	pin := pinTestRead(t, parent, 6, 8, parentQuery)
	lowerRead, err := pin.Get(t.Context(), parentQuery)
	requireNoError(t, err)
	if len(lowerRead.GetResponse().GetReadView()) == 0 {
		t.Fatal("the moved intent blocked a read view of the lower range")
	}
	rejected, err := ApplyCommand(singlePut(parent, 1, boundary, []byte("outside"), 10, 11))
	requireNoError(t, err)
	outcome, err = parent.Apply(7, rejected)
	requireNoError(t, err)
	if err := CheckOutcome(outcome); !errors.Is(err, ErrWrongShard) {
		t.Fatalf("parent accepted write on the child's boundary: %v", err)
	}
	requireNoError(t, parent.Close())
	parent = openTestMachine(t, parentDir) // Bootstrap still supplies the original wider range.
	applyTopologyTest(t, parent, 8, fenceCommand)
	applied, err := parent.StepApplied(fence.Id)
	requireNoError(t, err)
	if !applied {
		t.Fatal("fence completion disappeared after reopen")
	}
	image, err := parent.Snapshot(8)
	requireNoError(t, err)
	follower := openTestMachine(t, filepath.Join(t.TempDir(), "lagging-parent"))
	requireNoError(t, follower.Restore(8, image))
	recoveredSeed, err := follower.SplitSeed(child)
	requireNoError(t, err)
	if !bytes.Equal(recoveredSeed, seed) {
		t.Fatal("parent progress or snapshot changed the frozen child seed")
	}
	childDir := filepath.Join(t.TempDir(), "child")
	machine, err := Open(childDir, child.Target, child.Range)
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, machine.Close()) })
	requireNoError(t, machine.Restore(0, recoveredSeed))
	work, _, err = machine.RecoveryWork(t.Context(), nil, 1)
	requireNoError(t, err)
	if len(work) != 1 || !proto.Equal(work[0].Transaction, txn) || work[0].Status.GetPending() == nil {
		t.Fatal("the moved primary is unavailable to recovery on the child")
	}
	boundaryGet := getRequest(machine, 1, boundary)
	pin = pinTestRead(t, machine, 1, 9, boundaryGet)
	value, err := pin.Get(t.Context(), boundaryGet)
	requireNoError(t, err)
	if string(value.GetResponse().GetRecord().GetValue()) != "child" {
		t.Fatal("child did not import the inclusive split boundary")
	}
	statusRequest := &cluster.GetPrimaryStatusRequest{Target: machine.Target(), Transaction: txn}
	pin = pinTestRead(t, machine, 2, 10, statusRequest)
	status, err := pin.PrimaryStatus(t.Context(), statusRequest)
	requireNoError(t, err)
	if status.GetStatus().GetPending() == nil {
		t.Fatal("child lost primary transaction metadata")
	}
	requireNoError(t, machine.Restore(0, recoveredSeed))
	if machine.Applied() != 2 {
		t.Fatal("replaying the seed rolled back applied state")
	}
}

func TestMembershipTargetUpdateIsDurableAndIdempotent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	machine := openTestMachine(t, dir)
	old := machine.Target()
	updated := proto.CloneOf(old)
	updated.MembershipVersion++
	id := topologyID(machine, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER)
	change, err := SetTargetCommand(old, updated, id)
	requireNoError(t, err)
	applyTopologyTest(t, machine, 1, change)
	requireNoError(t, machine.Close())
	machine = openTestMachine(t, dir)
	applyTopologyTest(t, machine, 2, change)
	if !proto.Equal(machine.Target(), updated) {
		t.Fatal("reopen or duplicate configuration update changed the applied membership")
	}
	lookup := getRequest(machine, 1, []byte("x"))
	lookup.Target = old
	command, err := FenceCommand(1, lookup)
	requireNoError(t, err)
	result, err := machine.Apply(3, command)
	requireNoError(t, err)
	if err := CheckOutcome(result); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("old membership still served a read: %v", err)
	}
}

func topologyID(machine *Machine, kind cluster.TopologyStepKind) *cluster.TopologyStepId {
	return &cluster.TopologyStepId{Kind: kind, Change: &cluster.TopologyChangeId{
		RequestId: []byte("0123456789abcdef"), ClusterIncarnation: machine.Target().ClusterIncarnation,
	}}
}

func applyTopologyTest(t *testing.T, machine *Machine, index uint64, command []byte) {
	t.Helper()
	result, err := machine.Apply(index, command)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(result))
}
