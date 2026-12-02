package mvcc

import (
	"bytes"
	"context"
	"errors"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestCurrentPointReadUsesOneSnapshotAndPreservesReadView(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	key := []byte("record")
	applyTestPut(t, machine, 1, 1, key, []byte("before"), 1)
	get := getRequest(machine, 1, key)
	first, err := machine.PinCurrentPointRead(get)
	requireNoError(t, err)
	defer first.Close()
	initial, err := first.Get(t.Context(), get)
	requireNoError(t, err)
	if len(initial.GetResponse().GetReadView()) == 0 {
		t.Fatal("quiet current state returned no read view")
	}
	batch := &cluster.BatchGetRequest{Target: machine.Target(), Request: &kv.BatchGetRequest{
		KeyspaceId: 1, Keys: [][]byte{key, []byte("missing"), key}, ReadView: initial.GetResponse().GetReadView(),
	}}
	pin, err := machine.PinCurrentPointRead(batch)
	requireNoError(t, err)
	defer pin.Close()
	// A one-phase write ordered after capture is free to commit. The current
	// read owns its chosen state without raising the durable timestamp fence.
	applyTestPut(t, machine, 2, 1, key, []byte("after"), 3)
	if machine.state.fence != 0 {
		t.Fatalf("current reads advanced the durable fence to %d", machine.state.fence)
	}
	guarded, err := pin.BatchGet(t.Context(), batch)
	requireNoError(t, err)
	results := guarded.GetResponse().GetResults()
	if len(results) != 3 || string(results[0].GetRecord().GetValue()) != "before" ||
		results[1].GetRecord() != nil || string(results[2].GetRecord().GetValue()) != "before" ||
		!bytes.Equal(guarded.GetResponse().GetReadView(), batch.Request.ReadView) {
		t.Fatalf("current BatchGet changed its snapshot or result order: %v", guarded)
	}
	next, err := machine.PinCurrentPointRead(batch)
	requireNoError(t, err)
	defer next.Close()
	if _, err := next.BatchGet(t.Context(), batch); !errors.Is(err, ErrReadView) {
		t.Fatalf("new snapshot accepted an old read view: %v", err)
	}
}

func TestCurrentPointReadRejectsBatchOverResponseBudget(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	key := []byte("large")
	applyTestPut(t, machine, 1, 1, key, make([]byte, MaxValueBytes), 1)
	keys := make([][]byte, MaxPublicBytes/MaxValueBytes)
	for i := range keys {
		keys[i] = key
	}
	request := &cluster.BatchGetRequest{Target: machine.Target(), Request: &kv.BatchGetRequest{KeyspaceId: 1, Keys: keys}}
	pin, err := machine.PinCurrentPointRead(request)
	requireNoError(t, err)
	defer pin.Close()
	if got, err := pin.BatchGet(t.Context(), request); got != nil || !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized current batch returned partial results or wrong error: %v, %v", got != nil, err)
	}
}

func TestCurrentPointReadRejectsOldTargetAndMovedKey(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	moved := []byte("moved")
	applyTestPut(t, machine, 1, 1, moved, []byte("before split"), 1)
	oldRequest := getRequest(machine, 1, moved)
	source := machine.Route()
	step := &cluster.TopologyStep{
		Id: topologyID(machine, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT), Source: source,
		Assignment: &cluster.TopologyStep_Child{Child: &cluster.ShardRoute{
			Target: &cluster.ShardTarget{ShardId: 7, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: source.Target.ClusterIncarnation},
			Range:  &cluster.PhysicalKeyRange{Start: Address(1, moved)},
		}},
	}
	command, err := FenceSplitCommand(step)
	requireNoError(t, err)
	applyTopologyTest(t, machine, 2, command)
	if pin, err := machine.PinCurrentPointRead(oldRequest); pin != nil || !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("parent accepted the pre-split target: %v, %v", pin, err)
	}
	if pin, err := machine.PinCurrentPointRead(getRequest(machine, 1, moved)); pin != nil || !errors.Is(err, ErrWrongShard) {
		t.Fatalf("current parent target accepted the moved key: %v, %v", pin, err)
	}
}

func TestCurrentPointReadFallsBackForAcknowledgedSecondary(t *testing.T) {
	primary := openTestMachine(t, t.TempDir())
	secondary := openTestMachine(t, t.TempDir())
	key := []byte("secondary")
	txn := transaction(primary, 1, []byte("primary"), 3)
	prepareTest(t, primary, 1, txn, [][]byte{txn.PrimaryKey, key}, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put(txn.PrimaryKey, []byte("committed primary"))},
	})
	prepareTest(t, secondary, 1, txn, nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put(key, []byte("committed secondary"))},
	})
	commit := &cluster.FinishPrimaryRequest{Target: primary.Target(), Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 4}},
	}
	if status := finishTest(t, primary, 2, commit, false); status.GetCommitted() == nil {
		t.Fatalf("primary did not durably commit: %v", status)
	}
	request := getRequest(secondary, 1, key)
	// A read may start just before an applied intent is published to the hint.
	// Its exact snapshot check still sees the durable secondary intent.
	secondary.appliedIntents.Store(0)
	if pin, err := secondary.PinCurrentPointRead(request); pin != nil || err != nil {
		t.Fatalf("unresolved secondary was eligible for a current point read: %v, %v", pin, err)
	}
	primaryQuery := &cluster.GetPrimaryStatusRequest{Target: primary.Target(), Transaction: txn}
	primaryPin := pinTestRead(t, primary, 3, 6, primaryQuery)
	ctx := WithPrimaryResolver(t.Context(), func(ctx context.Context, _ *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		result, err := primaryPin.PrimaryStatus(ctx, primaryQuery)
		return result.GetStatus(), err
	})
	read, err := pinTestRead(t, secondary, 2, 5, request).Get(ctx, request)
	requireNoError(t, err)
	if string(read.GetResponse().GetRecord().GetValue()) != "committed secondary" || len(read.GetResponse().GetReadView()) != 0 {
		t.Fatalf("timestamped fallback read the wrong committed state: %v", read)
	}
}

func TestAppliedIntentHintFollowsDurableState(t *testing.T) {
	dir := t.TempDir()
	machine := openTestMachine(t, dir)
	key := []byte("secondary")
	txn := transaction(machine, 1, []byte("primary"), 3)
	prepareTest(t, machine, 1, txn, nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put(key, []byte("pending"))},
	})
	if count := machine.AppliedIntents(); count != 1 {
		t.Fatalf("prewrite published %d intents", count)
	}
	snapshot, err := machine.Snapshot(1)
	requireNoError(t, err)
	requireNoError(t, machine.Close())
	machine = openTestMachine(t, dir)
	if count := machine.AppliedIntents(); count != 1 {
		t.Fatalf("reopen reported %d durable intents", count)
	}
	restored := openTestMachine(t, t.TempDir())
	if err := restored.Restore(1, snapshot[:len(snapshot)-1]); err == nil || restored.AppliedIntents() != 0 {
		t.Fatalf("failed restore published an intent count: %d, %v", restored.AppliedIntents(), err)
	}
	requireNoError(t, restored.Restore(1, snapshot))
	if count := restored.AppliedIntents(); count != 1 {
		t.Fatalf("restore reported %d durable intents", count)
	}
	resolution, err := ResolveCommand(&cluster.ResolveLocksRequest{
		Target: restored.Target(), Transaction: txn, Keys: [][]byte{key},
	}, abortedStatus())
	requireNoError(t, err)
	applyTopologyTest(t, restored, 2, resolution)
	if count := restored.AppliedIntents(); count != 0 {
		t.Fatalf("rollback published %d intents", count)
	}
}
