package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

func TestSplitFenceSeedSurvivesParentReplayAndSnapshot(t *testing.T) {
	parentDir := filepath.Join(t.TempDir(), "parent")
	parent := openTestMachine(t, parentDir)
	lower, boundary, pending := []byte{'a'}, []byte{'m', 0}, []byte{'z'}
	applyTestPut(t, parent, 1, "default", lower, []byte("parent"), 1)
	applyTestPut(t, parent, 2, "default", boundary, []byte("child"), 3)
	txn := transaction(parent, "default", pending, 5)
	command, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: parent.Target(), Transaction: txn,
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pending}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(pending, []byte("pending"))}},
	})
	requireNoError(t, err)
	outcome, err := parent.Apply(3, command)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))
	raiseHistoryFloor(t, parent, 6)
	source := parent.Route()
	child := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 7, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: source.Target.ClusterIncarnation},
		Range:  &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", boundary)},
	}
	fence := &cluster.TopologyStep{
		Id:     topologyID(parent, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT),
		Source: source, Assignment: &cluster.TopologyStep_Child{Child: child},
	}
	fenceProof, err := parent.ProveSplit(t.Context(), fence)
	requireNoError(t, err)
	fenceCommand := fenceProof.Command
	applyTopologyTest(t, parent, 5, fenceCommand)
	work, _, err := parent.RecoveryWork(t.Context(), nil, 1)
	requireNoError(t, err)
	if len(work) != 0 {
		t.Fatal("parent recovery still served work from the frozen upper range")
	}
	if route := parent.Route(); route.Target.RangeEpoch != 2 || !bytes.Equal(route.Range.End, child.Range.Start) {
		t.Fatalf("parent did not publish the lower range: %v", route)
	}
	seed, err := parent.SplitSeed(t.Context(), child)
	requireNoError(t, err)
	applyTestPut(t, parent, 6, "default", lower, []byte("later parent"), 6)
	parentQuery := getRequest(parent, "default", lower)
	pin := pinTestRead(t, parent, 7, 8, parentQuery)
	lowerRead, err := pin.Get(t.Context(), parentQuery)
	requireNoError(t, err)
	if len(lowerRead.GetResponse().GetReadView()) == 0 {
		t.Fatal("the moved intent blocked a read view of the lower range")
	}
	rejected, err := ApplyCommand(singlePut(parent, "default", boundary, []byte("outside"), 10), 11)
	requireNoError(t, err)
	outcome, err = parent.Apply(8, rejected)
	requireNoError(t, err)
	if err := CheckOutcome(outcome); !errors.Is(err, ErrWrongShard) {
		t.Fatalf("parent accepted write on the child's boundary: %v", err)
	}
	requireNoError(t, parent.Close())
	parent = openTestMachine(t, parentDir) // Bootstrap still supplies the original wider range.
	applyTopologyTest(t, parent, 9, fenceCommand)
	applied, err := parent.StepApplied(fence.Id)
	requireNoError(t, err)
	if !applied {
		t.Fatal("fence completion disappeared after reopen")
	}
	image, err := parent.Snapshot(9)
	requireNoError(t, err)
	follower := openTestMachine(t, filepath.Join(t.TempDir(), "lagging-parent"))
	requireNoError(t, follower.Restore(9, image))
	recoveredSeed, err := follower.SplitSeed(t.Context(), child)
	requireNoError(t, err)
	if !bytes.Equal(recoveredSeed, seed) {
		t.Fatal("parent progress or snapshot changed the frozen child seed")
	}
	childDir := filepath.Join(t.TempDir(), "child")
	machine, err := Open(childDir, child.Target, child.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, machine.Close()) })
	requireNoError(t, machine.Restore(0, recoveredSeed))
	if _, err := machine.PinFencedRead(5); !errors.Is(err, ErrReadTooOld) {
		t.Fatalf("split child did not inherit the parent's floor: %v", err)
	}
	work, _, err = machine.RecoveryWork(t.Context(), nil, 1)
	requireNoError(t, err)
	if len(work) != 1 || !proto.Equal(work[0].Transaction, txn) || work[0].Status.GetPending() == nil {
		t.Fatal("the moved primary is unavailable to recovery on the child")
	}
	boundaryGet := getRequest(machine, "default", boundary)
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

func TestSplitSeedExportAllowsLowerWriteAndClosesOnCancel(t *testing.T) {
	parent := openTestMachine(t, filepath.Join(t.TempDir(), "parent"))
	upper := []byte{'m', 0}
	applyTestPut(t, parent, 1, "default", upper, []byte("frozen"), 1)
	source := parent.Route()
	child := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 7, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: source.Target.ClusterIncarnation},
		Range:  &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", upper)},
	}
	fence, err := parent.ProveSplit(t.Context(), &cluster.TopologyStep{
		Id:     topologyID(parent, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT),
		Source: source, Assignment: &cluster.TopologyStep_Child{Child: child},
	})
	requireNoError(t, err)
	applyTopologyTest(t, parent, 2, fence.Command)
	want, err := parent.SplitSeed(t.Context(), child)
	requireNoError(t, err)
	lowerWrite, err := ApplyCommand(singlePut(parent, "default", []byte{'a'}, []byte("unrelated"), 3), 4)
	requireNoError(t, err)
	seed, err := parent.captureSplitSeed(t.Context(), child)
	requireNoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer func() {
		cancel()
		release()
	}()
	paused := &seedScanPause{Context: ctx, entered: entered, resume: resume}
	type result struct {
		data []byte
		err  error
	}
	exported := make(chan result, 1)
	go func() {
		data, err := seed.export(paused)
		exported <- result{data, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("export did not enter its pinned scan")
	}
	written := make(chan result, 1)
	go func() {
		data, err := parent.Apply(3, lowerWrite)
		written <- result{data, err}
	}()
	select {
	case write := <-written:
		requireNoError(t, write.err)
		response, err := DecodeApply(write.data)
		requireNoError(t, err)
		if response.GetResponse().GetApplied() == nil {
			t.Fatalf("lower-range mutation did not apply: %v", response)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the paused split export blocked a lower-range mutation")
	}
	cancel()
	release()
	select {
	case got := <-exported:
		if got.data != nil || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("canceled export returned %d bytes and %v", len(got.data), got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the export did not stop after cancellation")
	}
	if _, err := seed.snapshot.Get(targetKey); !errors.Is(err, tarp.ErrClosed) {
		t.Fatalf("canceled export kept its snapshot open: %v", err)
	}
	retry, err := parent.SplitSeed(t.Context(), child)
	requireNoError(t, err)
	if !bytes.Equal(want, retry) {
		t.Fatal("the lower-range mutation or canceled export changed the seed bytes")
	}
}

type seedScanPause struct {
	context.Context
	entered chan<- struct{}
	resume  <-chan struct{}
	checks  atomic.Int32
}

func (c *seedScanPause) Err() error {
	// The export checks the context before encoding. Its first Tarp scan
	// checks it again when the iterator claims the pinned snapshot.
	if c.checks.Add(1) == 2 {
		close(c.entered)
		<-c.resume
	}
	return c.Context.Err()
}

func TestSplitSeedExportPreservesEncodedFamilyOrderAndBounds(t *testing.T) {
	parent := openTestMachine(t, filepath.Join(t.TempDir(), "parent"))
	var batch tarp.WriteBatch
	addresses := make(map[string][]byte)
	for _, keyspace := range []string{"0", "a", "a-", "a.", "a/", "a0", "app", "app-2", "default", "secondary", "zzz"} {
		for _, logical := range [][]byte{{0}, {0, 0xff}, {'m'}, {'m', 0}, {'m', 0, 0}, {'m', 0xfe}, {'m', 0xff}, {'m', 0xff, 0}, {0xff}} {
			address := PhysicalPosition(keyspace, logical)
			for _, family := range []byte{indexFamily, intentFamily, topicFamily, outboxFamily, reservedFamily} {
				key := addressKey(family, keyspace, logical)
				batch.Put(key, key)
				addresses[string(key)] = address
			}
			for _, family := range []byte{versionFamily, primaryFamily, decidedFamily, workFamily, resolvedFamily, priorTopicFamily, priorOutboxFamily, topicEventFamily, producerFamily} {
				for _, ts := range []uint64{1, math.MaxUint64} {
					key := keyedTimestamp(family, keyspace, logical, ts)
					batch.Put(key, key)
					addresses[string(key)] = address
				}
			}
			for _, key := range [][]byte{
				groupKey(keyspace, logical, maxGroups-1, 2),
				binary.BigEndian.AppendUint64(keyedTimestamp(outboxEventFamily, keyspace, logical, 1), 0),
			} {
				batch.Put(key, key)
				addresses[string(key)] = address
			}
			onePhaseKey := primaryKey(onePhaseTransaction(parent, keyspace, logical, 42))
			batch.Put(onePhaseKey, onePhaseKey)
			addresses[string(onePhaseKey)] = address
		}
	}
	requireNoError(t, parent.db.Apply(&batch))
	target := parent.Target()
	target.ShardId++
	targetBytes, err := deterministic.Marshal(target)
	requireNoError(t, err)
	for name, bounds := range map[string]*cluster.PhysicalKeyRange{
		"binary endpoints":          {Start: PhysicalPosition("default", []byte{'m', 0}), End: PhysicalPosition("default", []byte{'m', 0xff})},
		"Keyspace prefixes":         {Start: PhysicalPosition("secondary", nil), End: PhysicalPosition("zzz", nil)},
		"prefix-adjacent Keyspaces": {Start: PhysicalPosition("app", nil), End: PhysicalPosition("app-2", nil)},
		"single-char prefixes":      {Start: PhysicalPosition("a", nil), End: PhysicalPosition("a/", nil)},
		"unbounded upper":           {Start: PhysicalPosition("zzz", []byte{0})},
	} {
		t.Run(name, func(t *testing.T) {
			rangeBytes, err := deterministic.Marshal(bounds)
			requireNoError(t, err)
			snapshot, err := parent.db.Snapshot()
			requireNoError(t, err)
			defer snapshot.Close()
			want := binary.BigEndian.AppendUint64([]byte(snapshotMagic), 0)
			want = appendField(appendField(want, targetKey), targetBytes)
			want = appendField(appendField(want, rangeKey), rangeBytes)
			want = appendField(appendField(want, stateKey), parent.state.encode())
			for entry, err := range snapshot.ScanRange(t.Context(), []byte{1}, nil) {
				requireNoError(t, err)
				if Contains(bounds, addresses[string(entry.Key)]) {
					want = appendField(appendField(want, entry.Key), entry.Value)
				}
			}
			seed := &splitSeed{route: &cluster.ShardRoute{Target: target, Range: bounds}, state: parent.state, snapshot: snapshot}
			got, err := seed.export(t.Context())
			requireNoError(t, err)
			if !bytes.Equal(got, want) {
				t.Fatalf("bounded export encoded %d bytes, whole-scan reference encoded %d bytes", len(got), len(want))
			}
		})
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
	lookup := getRequest(machine, "default", []byte("x"))
	lookup.Target = old
	command, err := ReadFenceCommand(1, lookup)
	requireNoError(t, err)
	result, err := machine.Apply(3, command)
	requireNoError(t, err)
	if err := CheckOutcome(result); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("old membership still served a read: %v", err)
	}
}

func TestSplitAdmissionCountsEncodedHistoryAndRejectsWithoutFencing(t *testing.T) {
	lower, upper := []byte("a"), []byte("m")
	fixture := func(t *testing.T, dir string) (*Machine, *cluster.TopologyStep) {
		t.Helper()
		parent := openTestMachine(t, dir)
		applyTestPut(t, parent, 1, "default", lower, []byte("lower"), 1)
		applyTestPut(t, parent, 2, "default", upper, bytes.Repeat([]byte{0xff}, 256), 3)
		applyTestPut(t, parent, 3, "default", upper, []byte("new upper"), 5)
		applyTestPut(t, parent, 4, "secondary", upper, []byte("different Keyspace"), 7)
		applyPendingSplitIntent(t, parent, 5, 9)
		return parent, testSplitStep(parent, upper)
	}
	original, step := fixture(t, t.TempDir())
	// Identical payloads proposed independently have distinct replicated
	// admission times. Compare the same Raft prefix in every admission arm.
	prefix, err := original.Snapshot(5)
	requireNoError(t, err)
	proof, err := original.ProveSplit(t.Context(), step)
	requireNoError(t, err)
	applyTopologyTest(t, original, 6, proof.Command)
	expected, err := original.SplitSeed(t.Context(), step.GetChild())
	requireNoError(t, err)
	if proof.SeedBytes != uint64(len(expected)) {
		t.Fatalf("capacity check would budget %d bytes for a %d-byte seed", proof.SeedBytes, len(expected))
	}
	for _, tc := range []struct {
		name  string
		extra int
	}{{"below", 1}, {"exact", 0}, {"above", -1}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			parent := openTestMachine(t, dir)
			requireNoError(t, parent.Restore(5, prefix))
			work := testSplitStep(parent, upper)
			admission, err := parent.proveSplit(t.Context(), work, uint64(len(expected)+tc.extra))
			requireNoError(t, err)
			outcome, err := parent.Apply(6, admission.Command)
			requireNoError(t, err)
			if tc.extra >= 0 {
				requireNoError(t, CheckOutcome(outcome))
				image, err := parent.SplitSeed(t.Context(), work.GetChild())
				requireNoError(t, err)
				if !bytes.Equal(image, expected) {
					t.Fatal("admitted seed differs from the original encoded image")
				}
				return
			}
			if !errors.Is(CheckOutcome(outcome), ErrSplitSeedTooLarge) {
				t.Fatalf("oversized seed returned %v", CheckOutcome(outcome))
			}
			requireNoError(t, parent.Close())
			parent = openTestMachine(t, dir)
			image, err := parent.Snapshot(6)
			requireNoError(t, err)
			follower := openTestMachine(t, t.TempDir())
			requireNoError(t, follower.Restore(6, image))
			if found, err := follower.SplitOutcome(work); !found || !errors.Is(err, ErrSplitSeedTooLarge) {
				t.Fatalf("reopened voter cannot report durable rejection: %v, %v", found, err)
			}
			outcome, err = follower.Apply(7, proof.Command) // Delayed admission for the same ID.
			requireNoError(t, err)
			if !errors.Is(CheckOutcome(outcome), ErrSplitSeedTooLarge) || !proto.Equal(follower.Route(), work.Source) {
				t.Fatalf("failure was not retained across reopen and snapshot: %v, %v", CheckOutcome(outcome), follower.Route())
			}
			if _, err := follower.SplitSeed(t.Context(), work.GetChild()); !errors.Is(err, ErrStaleTarget) {
				t.Fatalf("rejected split made a child seed available: %v", err)
			}
			for i, key := range [][]byte{lower, upper} {
				index := uint64(8 + 2*i)
				start := uint64(20 + 3*i)
				applyTestPut(t, follower, index, "default", key, key, start)
				get := getRequest(follower, "default", key)
				pin := pinTestRead(t, follower, index+1, start+2, get)
				reply, err := pin.Get(t.Context(), get)
				requireNoError(t, err)
				if !bytes.Equal(reply.GetResponse().GetRecord().GetValue(), key) {
					t.Fatalf("parent did not serve acknowledged write at %q", key)
				}
			}
		})
	}
}

func TestSplitExpiryAndFenceRetainFirstDurableOutcome(t *testing.T) {
	for _, expiryFirst := range []bool{true, false} {
		name := "fence first"
		if expiryFirst {
			name = "expiry first"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			parent := openTestMachine(t, dir)
			key := []byte("m")
			applyTestPut(t, parent, 1, "default", key, []byte("upper"), 1)
			step := testSplitStep(parent, key)
			fence, err := parent.ProveSplit(t.Context(), step)
			requireNoError(t, err)
			expiry, err := parent.ExpireSplit(step)
			requireNoError(t, err)
			first, late := fence.Command, expiry
			var want error
			if expiryFirst {
				first, late, want = expiry, fence.Command, ErrSplitExpired
			}
			result, err := parent.Apply(2, first)
			requireNoError(t, err)
			if err := CheckOutcome(result); !errors.Is(err, want) {
				t.Fatalf("first proposal returned %v, want %v", err, want)
			}
			requireNoError(t, parent.Close())
			parent = openTestMachine(t, dir)
			image, err := parent.Snapshot(2)
			requireNoError(t, err)
			follower := openTestMachine(t, t.TempDir())
			requireNoError(t, follower.Restore(2, image))
			if found, err := follower.SplitOutcome(step); !found || !errors.Is(err, want) {
				t.Fatalf("durable outcome after reopen and snapshot: found=%t, outcome=%v, want=%v", found, err, want)
			}
			result, err = follower.Apply(3, late)
			requireNoError(t, err)
			if err := CheckOutcome(result); !errors.Is(err, want) {
				t.Fatalf("late proposal returned %v, want the first outcome %v", err, want)
			}
			if route := follower.Route(); proto.Equal(route, step.Source) != expiryFirst {
				t.Fatalf("late proposal changed the winning ownership: %v", route)
			}
		})
	}
}

func TestSplitRejectsRetiredOpcodeWithoutApplying(t *testing.T) {
	parent := openTestMachine(t, t.TempDir())
	applyPendingSplitIntent(t, parent, 1, 9)
	step := testSplitStep(parent, []byte("m"))
	proof, err := parent.ProveSplit(t.Context(), step)
	requireNoError(t, err)
	if !bytes.HasPrefix(proof.Command, []byte{commandVersion, 13}) || setTarget != 11 {
		t.Fatal("split or membership opcode changed")
	}
	// The retired wire format carried a valid topology step without its proof.
	retired := append([]byte{commandVersion, 10}, proof.Command[2+splitProofBytes:]...)
	if _, err := parent.Apply(2, retired); !errors.Is(err, errCorrupt) {
		t.Fatalf("retired split applied directly: %v", err)
	}
	if _, err := parent.ApplyBatch([]BatchEntry{{Index: 2, Data: retired}, {Index: 3, Data: proof.Command}}); !errors.Is(err, errCorrupt) {
		t.Fatalf("retired split applied through a batch: %v", err)
	}
	found, err := parent.SplitOutcome(step)
	requireNoError(t, err)
	if found || parent.Applied() != 1 || !proto.Equal(parent.Route(), step.Source) {
		t.Fatal("retired split published a decision, advanced the index or changed ownership")
	}
	if _, err := parent.SplitSeed(t.Context(), step.GetChild()); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("retired split published a child seed: %v", err)
	}
	applyTopologyTest(t, parent, 2, proof.Command)
	if _, err := parent.Apply(3, retired); !errors.Is(err, errCorrupt) || parent.Applied() != 2 {
		t.Fatalf("durable split marker masked a retired opcode: %v", err)
	}
}

func TestSplitSeedRejectsStateWithoutReadFloor(t *testing.T) {
	parent := openTestMachine(t, t.TempDir())
	child := testSplitStep(parent, []byte("m")).GetChild()
	route, err := deterministic.Marshal(child)
	requireNoError(t, err)
	raw := make([]byte, 41)
	raw[0] = 1
	record := appendField(appendField([]byte{1}, route), raw)
	requireNoError(t, parent.db.Put(checkpointKey(child.Target.ShardId), record))
	var out bytes.Buffer
	if err := parent.WriteSplitSeed(t.Context(), child, &out); !errors.Is(err, errCorrupt) || out.Len() != 0 {
		t.Fatalf("export of unsupported split state wrote %d bytes, err = %v", out.Len(), err)
	}
}

func TestSplitProofInvalidatedByIntentWithoutVisibleMutation(t *testing.T) {
	parent := openTestMachine(t, t.TempDir())
	step := testSplitStep(parent, []byte("m"))
	admit, err := parent.ProveSplit(t.Context(), step)
	requireNoError(t, err)
	oversized, err := parent.proveSplit(t.Context(), step, 1)
	requireNoError(t, err)
	applyPendingSplitIntent(t, parent, 1, 9)
	for i, command := range [][]byte{admit.Command, oversized.Command} {
		outcome, err := parent.Apply(uint64(i+2), command)
		requireNoError(t, err)
		if !errors.Is(CheckOutcome(outcome), ErrStaleTarget) || !proto.Equal(parent.Route(), step.Source) {
			t.Fatalf("stale proof changed ownership or was not rejected: %v", CheckOutcome(outcome))
		}
	}
	current, err := parent.ProveSplit(t.Context(), step)
	requireNoError(t, err)
	applyTopologyTest(t, parent, 4, current.Command)
}

func testSplitStep(parent *Machine, boundary []byte) *cluster.TopologyStep {
	source := parent.Route()
	child := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 7, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: source.Target.ClusterIncarnation},
		Range:  &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", boundary), End: source.Range.End},
	}
	return &cluster.TopologyStep{
		Id: topologyID(parent, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT), Source: source,
		Assignment: &cluster.TopologyStep_Child{Child: child},
	}
}

func applyPendingSplitIntent(t *testing.T, parent *Machine, index, timestamp uint64) {
	t.Helper()
	pending := []byte("z")
	command, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: parent.Target(), Transaction: transaction(parent, "default", pending, timestamp),
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pending}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(pending, bytes.Repeat([]byte{1}, 512))}},
	})
	requireNoError(t, err)
	applyTopologyTest(t, parent, index, command)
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
