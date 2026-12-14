package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func TestStateWithoutReadFloorRejectedOnReopenAndRestore(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	route := m.Route()
	_, err := m.Apply(1, nil)
	requireNoError(t, err)
	// A v1 outcome can make the row as long as v2. Its bytes are not a floor.
	raw := (state{applied: 1}).encode()
	raw[0] = 1
	requireNoError(t, m.db.Put(stateKey, raw))
	image, err := m.Snapshot(1)
	requireNoError(t, err)
	requireNoError(t, m.Close())
	if reopened, err := Open(dir, route.Target, route.Range, telemetry.TarpDatabase{}); !errors.Is(err, errCorrupt) {
		if reopened != nil {
			_ = reopened.Close()
		}
		t.Fatalf("open with unsupported state: %v", err)
	}
	dst := openTestMachine(t, t.TempDir())
	if err := dst.Restore(1, image); !errors.Is(err, errCorrupt) || dst.Applied() != 0 {
		t.Fatalf("restore with unsupported state: applied=%d, err=%v", dst.Applied(), err)
	}
}

func TestPreviousMessagingFormatsRejectedBeforeApply(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	oldState := m.state.encode()
	oldState[0] = 5
	if _, err := decodeState(oldState); !errors.Is(err, errCorrupt) {
		t.Fatal("accepted obsolete MVCC state")
	}
	command, err := ReadFloorCommand(m.Target(), 1)
	requireNoError(t, err)
	command[0] = 1
	if _, err := m.Apply(1, command); err == nil || m.Applied() != 0 {
		t.Fatal("applied an obsolete command")
	}
	if _, err := m.ApplyBatch([]BatchEntry{{Index: 1, Data: command}}); err == nil || m.Applied() != 0 {
		t.Fatal("batched an obsolete command")
	}
	image, err := m.Snapshot(0)
	requireNoError(t, err)
	copy(image, "hitch-shard\x01")
	if _, err := SnapshotRoute(image); !errors.Is(err, errCorrupt) {
		t.Fatal("accepted an obsolete checkpoint")
	}
}

func TestOnePhaseFenceAndExactReplayAfterReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "machine")
	machine := openTestMachine(t, dir)
	request := singlePut(machine, "default", []byte{0, 'a'}, nil, 1)
	command, err := ApplyCommand(request, 2)
	requireNoError(t, err)
	result, err := machine.Apply(3, command)
	requireNoError(t, err)
	response, err := DecodeApply(result)
	requireNoError(t, err)
	wantRevision := Revision(machine.target.ClusterIncarnation, 2)
	if !bytes.Equal(response.GetResponse().GetApplied().GetRevision(), wantRevision) {
		t.Fatal("put did not return the committed revision")
	}
	query := getRequest(machine, "default", []byte{0, 'a'})
	pin := pinTestRead(t, machine, 4, 5, query)
	get, err := pin.Get(t.Context(), query)
	requireNoError(t, err)
	requireNoError(t, pin.Close())
	if record := get.GetResponse().GetRecord(); record == nil || len(record.Value) != 0 {
		t.Fatal("selected empty put did not create a record")
	}
	delayed := singlePut(machine, "default", []byte("late"), []byte("too old"), 3)
	delayedCommand, err := ApplyCommand(delayed, 4)
	requireNoError(t, err)
	rejected, err := machine.Apply(5, delayedCommand)
	requireNoError(t, err)
	if _, err := DecodeApply(rejected); !errors.Is(err, ErrStaleOnePhaseCommitTs) {
		t.Fatalf("delayed attempt bypassed the durable read fence: err=%v", err)
	}
	fenced := singlePut(machine, "default", []byte("fenced"), []byte("aborted"), 4)
	finishFence, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{
		Target: machine.target, Transaction: fenced.Transaction,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
			Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR,
		}},
	}, false)
	requireNoError(t, err)
	fencedOutcome, err := machine.Apply(6, finishFence)
	requireNoError(t, err)
	fencedResp, err := DecodeFinishPrimary(fencedOutcome)
	requireNoError(t, err)
	if fencedResp.GetStatus().GetRolledBack() == nil {
		t.Fatalf("coordinator rollback did not fence 1PC attempt: %v", fencedResp)
	}
	fencedApplyCmd, err := ApplyCommand(fenced, 6)
	requireNoError(t, err)
	fencedApplyOut, err := machine.Apply(7, fencedApplyCmd)
	requireNoError(t, err)
	fencedRetry, err := DecodeApply(fencedApplyOut)
	requireNoError(t, err)
	if fencedRetry.GetRetry() == nil {
		t.Fatalf("fenced 1PC attempt did not return retry: %v", fencedRetry)
	}
	requireNoError(t, machine.Close())
	machine = openTestMachine(t, dir)
	replayCommand, err := ApplyCommand(request, 7)
	requireNoError(t, err)
	replay, err := machine.Apply(8, replayCommand)
	requireNoError(t, err)
	if !bytes.Equal(replay, result) {
		t.Fatal("durable result changed after replay with new proposal commit_ts")
	}
	replay, err = machine.Apply(9, delayedCommand)
	requireNoError(t, err)
	if !bytes.Equal(replay, rejected) {
		t.Fatal("delayed attempt changed outcome after reopen")
	}
	status := &cluster.GetPrimaryStatusRequest{Target: machine.target, Transaction: fenced.Transaction}
	pin = pinTestRead(t, machine, 10, 11, status)
	terminal, err := pin.PrimaryStatus(t.Context(), status)
	requireNoError(t, err)
	if terminal.GetStatus().GetRolledBack() == nil {
		t.Fatal("rolled-back identity lost its terminal status")
	}
}

func TestOrderedKeyspaceScanAndGuardedView(t *testing.T) {
	machine := openTestMachine(t, filepath.Join(t.TempDir(), "machine"))
	for i, key := range [][]byte{{'a'}, {'a', 0}, {'a', 0xff}} {
		applyTestPut(t, machine, uint64(i+1), "zzz", key, []byte{byte(i)}, uint64(i*2+1))
	}
	applyTestPut(t, machine, 4, "default", []byte{'a', 0}, []byte("other namespace"), 7)
	query := &cluster.ScanRequest{
		Target: machine.target, Keyspace: "zzz",
		PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition("zzz", nil), End: KeyspaceEnd("zzz")},
		Limit:         1,
	}
	pin := pinTestRead(t, machine, 5, 10, query)
	page, err := pin.Scan(t.Context(), query)
	requireNoError(t, err)
	if len(page.Records) != 1 || !bytes.Equal(page.Records[0].Key, []byte{'a'}) || !page.HasMore || len(page.ReadView) == 0 {
		t.Fatalf("unexpected first page: %v", page)
	}
	resume := proto.CloneOf(query)
	resume.PhysicalAfterKey = PhysicalPosition("zzz", page.Records[0].Key)
	resume.ReadView = page.ReadView
	resume.Limit = 2
	pin = pinTestRead(t, machine, 6, 11, resume)
	next, err := pin.Scan(t.Context(), resume)
	requireNoError(t, err)
	if len(next.Records) != 2 || !bytes.Equal(next.Records[0].Key, []byte{'a', 0}) ||
		!bytes.Equal(next.Records[1].Key, []byte{'a', 0xff}) || next.HasMore {
		t.Fatalf("page skipped or repeated a binary key: %v", next)
	}
	applyTestPut(t, machine, 7, "default", []byte{'a', 0}, []byte("changed"), 12)
	pin = pinTestRead(t, machine, 8, 14, resume)
	if _, err := pin.Scan(t.Context(), resume); !errors.Is(err, ErrReadView) {
		t.Fatalf("guarded scan after intervening commit: %v", err)
	}
}

func TestReadViewExcludesMutationNewerThanReadTimestamp(t *testing.T) {
	machine := openTestMachine(t, filepath.Join(t.TempDir(), "machine"))
	key := []byte("key")
	applyTestPut(t, machine, 1, "default", key, []byte("previous"), 1)
	// The later transaction is applied before the earlier read's fence.
	applyTestPut(t, machine, 2, "default", key, []byte("current"), 4)
	query := getRequest(machine, "default", key)
	pin := pinTestRead(t, machine, 3, 3, query)
	earlier, err := pin.Get(t.Context(), query)
	requireNoError(t, err)
	if string(earlier.GetResponse().GetRecord().GetValue()) != "previous" || len(earlier.GetResponse().GetReadView()) != 0 {
		t.Fatalf("read certified a view of a newer mutation: %v", earlier)
	}
	pin = pinTestRead(t, machine, 4, 6, query)
	later, err := pin.Get(t.Context(), query)
	requireNoError(t, err)
	if string(later.GetResponse().GetRecord().GetValue()) != "current" || len(later.GetResponse().GetReadView()) == 0 {
		t.Fatalf("latest read could not certify a quiet shard: %v", later)
	}
}

func TestConsensusNoOpAdvancesIndexWithoutChangingReadView(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "machine")
	machine := openTestMachine(t, dir)
	query := getRequest(machine, "default", []byte("missing"))
	firstPin := pinTestRead(t, machine, 1, 1, query)
	first, err := firstPin.Get(t.Context(), query)
	requireNoError(t, err)
	outcome, err := machine.Apply(2, nil)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))
	requireNoError(t, machine.Close())
	machine = openTestMachine(t, dir)
	if machine.Applied() != 2 {
		t.Fatalf("restored applied index %d, want 2", machine.Applied())
	}
	query.Request.ReadView = first.GetResponse().GetReadView()
	secondPin := pinTestRead(t, machine, 3, 2, query)
	second, err := secondPin.Get(t.Context(), query)
	requireNoError(t, err)
	if !bytes.Equal(first.GetResponse().GetReadView(), second.GetResponse().GetReadView()) {
		t.Fatal("no-op invalidated the quiet read view")
	}
}

func TestPrimaryAndIntentRestoreBeforeResolution(t *testing.T) {
	testPrimaryAndIntentRestoreBeforeResolution(t, 0)
}

func TestLargePrimaryAndIntentRestoreBeforeResolution(t *testing.T) {
	if os.Getenv("HITCH_MVCC_LARGE_CHECKPOINT") != "1" {
		t.Skip("set HITCH_MVCC_LARGE_CHECKPOINT=1 with room for three copies of the large shard")
	}
	testPrimaryAndIntentRestoreBeforeResolution(t, 5*(1<<28))
}

func testPrimaryAndIntentRestoreBeforeResolution(t *testing.T, minimum uint64) {
	t.Helper()
	machine := openTestMachine(t, filepath.Join(t.TempDir(), "source"))
	var base uint64
	if minimum != 0 {
		value := bytes.Repeat([]byte{0xa7}, MaxValueBytes)
		for i := uint64(0); i <= minimum/uint64(len(value)); i++ {
			applyTestPut(t, machine, i+1, "secondary", binary.BigEndian.AppendUint64(nil, i), value, 2*i+1)
		}
		base = machine.Applied()
	}
	txn := transaction(machine, "default", []byte("p"), 2*base+1)
	commitTS := txn.StartTs + 2
	floor := commitTS + 1
	prepare := &cluster.PrewriteRequest{
		Target: machine.target, Transaction: txn,
		Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("p"), []byte("s")}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{
			put([]byte("p"), []byte("primary")), put([]byte("s"), []byte("secondary")),
		}},
	}
	prepareCommand, err := PrewriteCommand(prepare)
	requireNoError(t, err)
	outcome, err := machine.Apply(base+1, prepareCommand)
	requireNoError(t, err)
	prepared, err := DecodePrewrite(outcome)
	requireNoError(t, err)
	if prepared.GetPrepared().GetMinCommitTs() != txn.StartTs+1 {
		t.Fatalf("unexpected prepared lower bound: %v", prepared)
	}
	raiseHistoryFloor(t, machine, floor)
	index := machine.Applied()
	stageDir := t.TempDir()
	pinCheckpoint, err := machine.PinCheckpoint(index)
	requireNoError(t, err)
	snapshot, err := checkpoint.Stage(t.Context(), stageDir, checkpoint.MaxBytes, func(w io.Writer) error {
		return pinCheckpoint.Write(t.Context(), w)
	})
	requireNoError(t, errors.Join(err, pinCheckpoint.Close()))
	t.Cleanup(func() { requireNoError(t, snapshot.Close()) })
	if snapshot.Size < minimum {
		t.Fatalf("encoded checkpoint was %d bytes, need at least %d", snapshot.Size, minimum)
	}
	t.Logf("encoded checkpoint %d bytes at applied index %d", snapshot.Size, index)
	file, err := snapshot.Open()
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, file.Close()) })
	restoreDir := filepath.Join(t.TempDir(), "restore")
	restored := openTestMachine(t, restoreDir)
	if minimum == 0 {
		truncated := io.NewSectionReader(file, 0, int64(snapshot.Size)-1)
		if err := restored.RestoreFrom(t.Context(), index, truncated, snapshot.Sum); err == nil || restored.Applied() != 0 {
			t.Fatalf("truncated snapshot replaced active state: %v", err)
		}
	}
	requireNoError(t, restored.RestoreFrom(t.Context(), index, file, snapshot.Sum))
	requireNoError(t, restored.Close())
	restored = openTestMachine(t, restoreDir)
	if _, err := restored.PinFencedRead(floor - 1); !errors.Is(err, ErrReadTooOld) {
		t.Fatalf("snapshot did not retain the read floor: %v", err)
	}
	query := getRequest(restored, "default", []byte("s"))
	pin := pinTestRead(t, restored, index+1, floor, query)
	var blocked *PendingIntentError
	if _, err := pin.Get(t.Context(), query); !errors.As(err, &blocked) || !proto.Equal(blocked.Transaction, txn) {
		t.Fatalf("restored intent did not block read: %v", err)
	}
	commit := &cluster.FinishPrimaryRequest{
		Target: restored.target, Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTS}},
	}
	commitCommand, err := FinishPrimaryCommand(commit, false)
	requireNoError(t, err)
	outcome, err = restored.Apply(index+2, commitCommand)
	requireNoError(t, err)
	terminal, err := DecodeFinishPrimary(outcome)
	requireNoError(t, err)
	if terminal.GetStatus().GetCommitted().GetCommitTs() != commitTS {
		t.Fatal("prepared primary did not survive restore")
	}
	resolve, err := ResolveCommand(SingleResolveRequest(restored.target, txn, [][]byte{[]byte("s")}), terminal.Status)
	requireNoError(t, err)
	outcome, err = restored.Apply(index+3, resolve)
	requireNoError(t, err)
	_, err = DecodeResolve(outcome)
	requireNoError(t, err)
	historical, err := pin.Get(WithPrimaryResolver(t.Context(), func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		return terminal.Status, nil
	}), query)
	requireNoError(t, err)
	if string(historical.GetResponse().GetRecord().GetValue()) != "secondary" {
		t.Fatal("a pin on a locally resolved intent could no longer read the terminal primary")
	}
	outcome = applyHistoryTest(t, restored, prepareCommand)
	replay, err := DecodePrewrite(outcome)
	requireNoError(t, err)
	if !proto.Equal(replay, prepared) {
		t.Fatal("delayed prewrite lost the resolved participant's exact answer")
	}
	pin = pinTestRead(t, restored, index+5, floor+1, query)
	resolved, err := pin.Get(t.Context(), query)
	requireNoError(t, err)
	if record := resolved.GetResponse().GetRecord(); string(record.GetValue()) != "secondary" ||
		!bytes.Equal(record.GetRevision(), Revision(txn.ClusterIncarnation, commitTS)) {
		t.Fatalf("resolved record: %v", record)
	}
}

func openTestMachine(t *testing.T, dir string) *Machine {
	t.Helper()
	machine, err := Open(dir, &cluster.ShardTarget{
		ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("test-cluster"),
	}, &cluster.PhysicalKeyRange{}, telemetry.TarpDatabase{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, machine.Close()) })
	return machine
}

func testAttemptID(seed uint64) []byte {
	id := make([]byte, AttemptIDBytes)
	binary.BigEndian.PutUint64(id[:8], 0x51c0ffee)
	binary.BigEndian.PutUint64(id[8:], seed)
	return id
}

func onePhaseTransaction(machine *Machine, keyspace string, key []byte, attemptSeed uint64) *cluster.TxnRef {
	return &cluster.TxnRef{
		Keyspace: keyspace, PrimaryKey: key, AttemptId: testAttemptID(attemptSeed),
		ClusterIncarnation: machine.target.ClusterIncarnation, CoordinatorId: "gateway-a",
	}
}

func singlePut(machine *Machine, keyspace string, key, value []byte, attemptSeed uint64) *cluster.ApplyRequest {
	return &cluster.ApplyRequest{
		Target: machine.target, Transaction: onePhaseTransaction(machine, keyspace, key, attemptSeed),
		Request: &kv.ApplyRequest{Keyspace: keyspace, Mutations: []*kv.Mutation{put(key, value)}},
	}
}

func put(key, value []byte) *kv.Mutation {
	return &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}
}

func transaction(machine *Machine, keyspace string, key []byte, start uint64) *cluster.TxnRef {
	return &cluster.TxnRef{
		Keyspace: keyspace, StartTs: start, PrimaryKey: key,
		ClusterIncarnation: machine.target.ClusterIncarnation, CoordinatorId: "gateway-a",
	}
}

func getRequest(machine *Machine, keyspace string, key []byte) *cluster.GetRequest {
	return &cluster.GetRequest{Target: machine.target, Request: &kv.GetRequest{Keyspace: keyspace, Key: key}}
}

func applyTestPut(t *testing.T, machine *Machine, index uint64, keyspace string, key, value []byte, start uint64) {
	t.Helper()
	command, err := ApplyCommand(singlePut(machine, keyspace, key, value, start), start+1)
	requireNoError(t, err)
	out, err := machine.Apply(index, command)
	requireNoError(t, err)
	response, err := DecodeApply(out)
	requireNoError(t, err)
	if response.GetResponse().GetApplied() == nil {
		t.Fatalf("put did not apply: %v", response)
	}
}

func pinTestRead(t *testing.T, machine *Machine, index, timestamp uint64, request proto.Message) *ReadPin {
	t.Helper()
	pin, err := machine.PinFencedRead(timestamp)
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, pin.Close()) })
	command, err := ReadFenceCommand(timestamp, request)
	requireNoError(t, err)
	out, err := machine.Apply(index, command)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out))
	return pin
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestApplyBatchIntraBatchVisibilityAndSingleSync(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "machine")
	var metrics telemetry.Tarp
	target := &cluster.ShardTarget{
		ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("test-cluster"),
	}
	machine, err := Open(dir, target, &cluster.PhysicalKeyRange{}, metrics.Database("data", "state"))
	requireNoError(t, err)
	syncCount := func() uint64 {
		return metrics.Snapshot().Series[telemetry.TarpLabels{
			Group: "data", Database: "state", Phase: "data_sync", Path: "append", Outcome: "committed",
		}].Count
	}

	putInitial, err := ApplyCommand(singlePut(machine, "default", []byte("k1"), []byte("v1"), 1), 2)
	requireNoError(t, err)
	casUpdate := singlePut(machine, "default", []byte("k1"), []byte("v2"), 3)
	casUpdate.Request.Checks = []*kv.Check{{
		Key: []byte("k1"), Condition: &kv.Check_Revision{Revision: Revision(target.ClusterIncarnation, 2)},
	}}
	casCmd, err := ApplyCommand(casUpdate, 4)
	requireNoError(t, err)

	twoPhase := transaction(machine, "default", []byte("k2"), 5)
	prewriteCmd, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: target, Transaction: twoPhase,
		Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("k2"), []byte("k3")}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{
			put([]byte("k2"), []byte("p2")), put([]byte("k3"), []byte("s3")),
		}},
	})
	requireNoError(t, err)
	commitCmd, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{
		Target: target, Transaction: twoPhase,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 6}},
	}, false)
	requireNoError(t, err)
	resolveCmd, err := ResolveCommand(SingleResolveRequest(target, twoPhase, [][]byte{[]byte("k3")}), committedStatus(6))
	requireNoError(t, err)
	pendingTwoPhase := transaction(machine, "default", []byte("k4"), 7)
	pendingPrewriteCmd, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: target, Transaction: pendingTwoPhase,
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("k4")}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put([]byte("k4"), []byte("locked"))}},
	})
	requireNoError(t, err)
	staleConflict := singlePut(machine, "default", []byte("k4"), []byte("intent-conflict"), 8)
	staleCmd, err := ApplyCommand(staleConflict, 9)
	requireNoError(t, err)
	staleFence := singlePut(machine, "default", []byte("k1"), []byte("stale-ts"), 9)
	staleFenceCmd, err := ApplyCommand(staleFence, 3)
	requireNoError(t, err)

	beforeSyncs := syncCount()
	outcomes, err := machine.ApplyBatch([]BatchEntry{
		{Index: 1, Data: putInitial},
		{Index: 2, Data: casCmd},
		{Index: 3, Data: prewriteCmd},
		{Index: 4, Data: commitCmd},
		{Index: 5, Data: resolveCmd},
		{Index: 6, Data: pendingPrewriteCmd},
		{Index: 7, Data: staleCmd},
		{Index: 8, Data: staleFenceCmd},
	})
	requireNoError(t, err)
	if got := syncCount() - beforeSyncs; got != 1 {
		t.Fatalf("ApplyBatch executed %d state data_syncs for 8 MVCC commands, want 1", got)
	}
	firstOut, err := DecodeApply(outcomes[0])
	requireNoError(t, err)
	if !bytes.Equal(firstOut.GetResponse().GetApplied().GetRevision(), Revision(target.ClusterIncarnation, 2)) {
		t.Fatalf("unexpected initial put outcome: %v", firstOut)
	}
	casOut, err := DecodeApply(outcomes[1])
	requireNoError(t, err)
	if !bytes.Equal(casOut.GetResponse().GetApplied().GetRevision(), Revision(target.ClusterIncarnation, 4)) {
		t.Fatalf("intra-batch CAS failed to observe prior version: %v", casOut)
	}
	prewriteOut, err := DecodePrewrite(outcomes[2])
	requireNoError(t, err)
	if prewriteOut.GetPrepared() == nil {
		t.Fatalf("unexpected prewrite outcome: %v", prewriteOut)
	}
	commitOut, err := DecodeFinishPrimary(outcomes[3])
	requireNoError(t, err)
	if commitOut.GetStatus().GetCommitted().GetCommitTs() != 6 {
		t.Fatalf("intra-batch commit failed to observe prepared primary: %v", commitOut)
	}
	if _, err := DecodeResolve(outcomes[4]); err != nil {
		t.Fatalf("intra-batch resolve failed: %v", err)
	}
	if _, err := DecodePrewrite(outcomes[5]); err != nil {
		t.Fatalf("intra-batch pending prewrite failed: %v", err)
	}
	if _, err := DecodeApply(outcomes[6]); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("intent-conflicting 1PC bypassed intra-batch intent fence: err=%v", err)
	}
	if _, err := DecodeApply(outcomes[7]); !errors.Is(err, ErrStaleOnePhaseCommitTs) {
		t.Fatalf("stale-timestamp 1PC bypassed intra-batch commit fence: err=%v", err)
	}

	requireNoError(t, machine.Close())
	reopened, err := Open(dir, target, &cluster.PhysicalKeyRange{}, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer reopened.Close()
	if applied := reopened.Applied(); applied != 8 {
		t.Fatalf("reopened applied = %d, want 8", applied)
	}
	pin := pinTestRead(t, reopened, 9, 10, getRequest(reopened, "default", []byte("k1")))
	gotK1, err := pin.Get(t.Context(), getRequest(reopened, "default", []byte("k1")))
	requireNoError(t, err)
	if string(gotK1.GetResponse().GetRecord().GetValue()) != "v2" {
		t.Fatalf("k1 after reopen = %q, want v2", gotK1.GetResponse().GetRecord().GetValue())
	}
	pin2 := pinTestRead(t, reopened, 10, 11, getRequest(reopened, "default", []byte("k3")))
	gotK3, err := pin2.Get(t.Context(), getRequest(reopened, "default", []byte("k3")))
	requireNoError(t, err)
	if string(gotK3.GetResponse().GetRecord().GetValue()) != "s3" {
		t.Fatalf("k3 after reopen = %q, want s3", gotK3.GetResponse().GetRecord().GetValue())
	}
	statusReq := &cluster.GetPrimaryStatusRequest{Target: target, Transaction: staleConflict.Transaction}
	pin3 := pinTestRead(t, reopened, 11, 12, statusReq)
	staleStatus, err := pin3.PrimaryStatus(t.Context(), statusReq)
	requireNoError(t, err)
	if staleStatus.GetStatus().GetRolledBack() == nil {
		t.Fatalf("durableFailure inside ApplyBatch lost rolled-back primary status: %v", staleStatus)
	}
	replayed, err := reopened.ApplyBatch([]BatchEntry{
		{Index: 12, Data: putInitial},
		{Index: 13, Data: casCmd},
	})
	requireNoError(t, err)
	if !bytes.Equal(replayed[0], outcomes[0]) || !bytes.Equal(replayed[1], outcomes[1]) {
		t.Fatal("exact durable receipts changed on replay after reopen")
	}
}
