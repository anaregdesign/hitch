package mvcc

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func TestCertifiedTerminalHistoryPreservesExactReplaysAndPinnedRemoteRead(t *testing.T) {
	ctx := t.Context()
	boundary := PhysicalPosition("default", []byte("s"))
	primary := openPhaseTestMachine(t, &cluster.ShardTarget{
		ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("phase-test"),
	}, &cluster.PhysicalKeyRange{End: boundary})
	target := primary.Target()
	target.ShardId++
	secondary := openPhaseTestMachine(t, target, &cluster.PhysicalKeyRange{Start: boundary})
	const through, commit = 25, 13
	apply := func(m *Machine, command []byte, want error) []byte {
		t.Helper()
		result, err := m.Apply(m.Applied()+1, command)
		requireNoError(t, err)
		if got := CheckOutcome(result); !errors.Is(got, want) {
			t.Fatalf("raft outcome = %v, want %v", got, want)
		}
		return result
	}
	seal := func(m *Machine, want error) {
		t.Helper()
		command, err := PhaseSealCommand(m.Target(), through)
		requireNoError(t, err)
		apply(m, command, want)
	}
	key := []byte("one")
	successRequest := singlePut(primary, "default", key, []byte("acknowledged"), 1)
	success, err := ApplyCommand(successRequest, 2)
	requireNoError(t, err)
	ack := apply(primary, success, nil)
	failureRequest := singlePut(primary, "default", key, []byte("not written"), 3)
	failureRequest.Request.Checks = []*kv.Check{{
		Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
	}}
	failure, err := ApplyCommand(failureRequest, 4)
	requireNoError(t, err)
	condition := apply(primary, failure, nil)
	if response, err := DecodeApply(condition); err != nil || response.GetResponse().GetConditionFailed() == nil {
		t.Fatalf("fixture condition did not fail: %v, %v", response, err)
	}

	p, s, q, u := []byte("p"), []byte("s"), []byte("q"), []byte("u")
	txn := transaction(primary, "default", p, 9)
	prewrite := &cluster.PrewriteRequest{
		Target: primary.Target(), Transaction: txn,
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{p, s}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(p, []byte("primary"))}},
	}
	pc, err := PrewriteCommand(prewrite)
	requireNoError(t, err)
	pPrepared := apply(primary, pc, nil)
	participant := &cluster.PrewriteRequest{
		Target: secondary.Target(), Transaction: txn,
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(s, []byte("secondary"))}},
	}
	sc, err := PrewriteCommand(participant)
	requireNoError(t, err)
	sPrepared := apply(secondary, sc, nil)
	seal(primary, ErrPending)
	seal(secondary, ErrPending)
	committed := finishTest(t, primary, primary.Applied()+1, &cluster.FinishPrimaryRequest{
		Target: primary.Target(), Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commit}},
	}, false)
	if committed.GetCommitted().GetCommitTs() != commit {
		t.Fatalf("fixture primary was not committed: %v", committed)
	}
	query := getRequest(secondary, "default", s)
	pin := pinTestRead(t, secondary, secondary.Applied()+1, commit+1, query)
	resolve := func(ref *cluster.TxnRef, key []byte, status *cluster.PrimaryStatus) []byte {
		t.Helper()
		cmd, err := ResolveCommand(&cluster.ResolveLocksRequest{
			Target: secondary.Target(), Transaction: ref, Keys: [][]byte{key},
		}, status)
		requireNoError(t, err)
		apply(secondary, cmd, nil)
		return cmd
	}
	committedResolve := resolve(txn, s, committed)
	seal(primary, ErrPending) // The primary no longer has a lock but its recovery is unfinished.

	rolled := transaction(primary, "default", q, 17)
	prepareTest(t, primary, primary.Applied()+1, rolled, [][]byte{q, u}, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put(q, []byte("rolled back"))},
	})
	rolledBack := finishTest(t, primary, primary.Applied()+1, &cluster.FinishPrimaryRequest{
		Target: primary.Target(), Transaction: rolled,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
			Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR,
		}},
	}, false)
	rollbackResolve := resolve(rolled, u, rolledBack)
	for _, ref := range []*cluster.TxnRef{txn, rolled} {
		command, err := RecoveryCompleteCommand(primary.Target(), ref)
		requireNoError(t, err)
		apply(primary, command, nil)
	}
	if _, err := primary.PlanTerminalHistory(ctx, through, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unsealed shard accepted a retirement plan: %v", err)
	}
	seal(primary, nil)
	seal(secondary, nil)
	row := func(m *Machine, key []byte) []byte {
		t.Helper()
		view, err := m.db.Snapshot()
		requireNoError(t, err)
		raw, err := lookup(ctx, view, key)
		requireNoError(t, errors.Join(err, view.Close()))
		return raw
	}
	rollbackFence, recoveryMarker := decidedKey(rolled, u), resolutionKey(txn)
	if row(secondary, rollbackFence) == nil || row(primary, recoveryMarker) == nil {
		t.Fatal("fixture did not create the redundant rows before retirement")
	}
	primaryBytes, secondaryBytes := len(row(primary, primaryKey(txn))), len(row(secondary, decidedKey(txn, s)))
	rollbackBytes, completedBytes := len(row(secondary, rollbackFence)), len(row(primary, recoveryMarker))
	for _, m := range []*Machine{primary, secondary} {
		page, err := m.PlanTerminalHistory(ctx, through, nil)
		requireNoError(t, err)
		if len(page.Command) == 0 || page.Before != nil {
			t.Fatalf("fixture expected one nonempty retirement batch, cursor=%x", page.Before)
		}
		reclaimed, err := PrunedHistoryBytes(apply(m, page.Command, nil))
		requireNoError(t, err)
		if reclaimed == 0 {
			t.Fatal("retirement reclaimed no bytes")
		}
		if again, err := PrunedHistoryBytes(apply(m, page.Command, nil)); err != nil || again != 0 {
			t.Fatalf("duplicate retirement reclaimed bytes again: %d, %v", again, err)
		}
	}
	if row(secondary, rollbackFence) != nil || row(primary, recoveryMarker) != nil {
		t.Fatal("redundant fences and completed recovery markers were not deleted")
	}
	if got := len(row(primary, primaryKey(txn))); got == 0 || got >= primaryBytes {
		t.Fatalf("terminal primary was not compacted and retained: %d -> %d", primaryBytes, got)
	}
	if got := len(row(secondary, decidedKey(txn, s))); got == 0 || got >= secondaryBytes {
		t.Fatalf("per-key commit was not compacted and retained: %d -> %d", secondaryBytes, got)
	}
	t.Logf("sealed_through=%d exact_primary_value_bytes=%d->%d exact_committed_fence_value_bytes=%d->%d removed_rollback_fence_value_bytes=%d removed_completed_marker_value_bytes=%d",
		through, primaryBytes, len(row(primary, primaryKey(txn))), secondaryBytes, len(row(secondary, decidedKey(txn, s))),
		rollbackBytes, completedBytes)

	for _, replay := range []struct {
		owner   *Machine
		command []byte
		want    []byte
	}{{primary, success, ack}, {primary, failure, condition}, {primary, pc, pPrepared}, {secondary, sc, sPrepared}} {
		if got := apply(replay.owner, replay.command, nil); !bytes.Equal(got, replay.want) {
			t.Fatalf("exact replay changed after retirement: %x != %x", got, replay.want)
		}
	}
	changed := proto.CloneOf(participant)
	changed.WriteSet.Mutations[0] = put(s, []byte("different replay"))
	cmd, err := PrewriteCommand(changed)
	requireNoError(t, err)
	apply(secondary, cmd, ErrTxnConflict)
	changedPrimary := proto.CloneOf(prewrite)
	changedPrimary.Primary.ParticipantKeys = [][]byte{p, u}
	cmd, err = PrewriteCommand(changedPrimary)
	requireNoError(t, err)
	apply(primary, cmd, ErrTxnConflict)
	apply(secondary, committedResolve, nil)
	apply(secondary, rollbackResolve, nil)
	if row(secondary, rollbackFence) != nil {
		t.Fatal("exact rollback replay recreated the reclaimed fence")
	}

	late := proto.CloneOf(participant)
	late.Transaction.StartTs = through
	cmd, err = PrewriteCommand(late)
	requireNoError(t, err)
	apply(secondary, cmd, ErrTxnConflict)
	cmd, err = ApplyCommand(singlePut(primary, "default", []byte("other"), []byte("late"), through), through)
	requireNoError(t, err)
	apply(primary, cmd, ErrPhaseSealed)
	if status, err := primary.TerminalPrimary(ctx, primary.Target(), late.Transaction); err != nil || status != nil {
		t.Fatalf("an unknown old phase was treated as a terminal decision: %v, %v", status, err)
	}
	var callbacks int
	pinned, err := pin.Get(WithPrimaryResolver(ctx, func(ctx context.Context, ref *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		callbacks++
		return primary.TerminalPrimary(ctx, primary.Target(), ref)
	}), query)
	requireNoError(t, err)
	if record := pinned.GetResponse().GetRecord(); callbacks != 1 || string(record.GetValue()) != "secondary" ||
		!bytes.Equal(record.GetRevision(), Revision(txn.ClusterIncarnation, commit)) {
		t.Fatalf("a pre-resolution pin lost its remote primary's exact value/revision: %v, calls=%d", record, callbacks)
	}
}

func TestTransactionPhaseFloorSurvivesReopenSnapshotAndSplit(t *testing.T) {
	const readFloor, phaseFloor = 8, 20
	for _, mode := range []string{"journal reopen", "checkpoint recipient", "split child"} {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "source")
			source := openTestMachine(t, dir)
			key := []byte("z")
			original := singlePut(source, "default", key, []byte("acknowledged"), 1)
			write, err := ApplyCommand(original, 2)
			requireNoError(t, err)
			receipt := applyHistoryTest(t, source, write)
			raiseHistoryFloor(t, source, readFloor)
			fence, err := ReadFenceCommand(40, getRequest(source, "default", key))
			requireNoError(t, err)
			applyHistoryTest(t, source, fence)
			seal, err := PhaseSealCommand(source.Target(), phaseFloor)
			requireNoError(t, err)
			applyHistoryTest(t, source, seal)
			page, err := source.PlanTerminalHistory(t.Context(), phaseFloor, nil)
			requireNoError(t, err)
			applyHistoryTest(t, source, page.Command)
			current := source
			switch mode {
			case "journal reopen":
				requireNoError(t, source.Close())
				current = openTestMachine(t, dir)
			case "checkpoint recipient":
				image, err := source.Snapshot(source.Applied())
				requireNoError(t, err)
				current = openTestMachine(t, filepath.Join(t.TempDir(), "checkpoint"))
				requireNoError(t, current.Restore(source.Applied(), image))
			case "split child":
				step := testSplitStep(source, []byte("m"))
				proof, err := source.ProveSplit(t.Context(), step)
				requireNoError(t, err)
				applyHistoryTest(t, source, proof.Command)
				image, err := source.SplitSeed(t.Context(), step.GetChild())
				requireNoError(t, err)
				current = openPhaseTestMachine(t, step.GetChild().Target, step.GetChild().Range)
				requireNoError(t, current.Restore(0, image))
			}
			if current.PhaseFloor() != phaseFloor || current.MaintenanceStats().ReadFloor != readFloor {
				t.Fatalf("distinct floors did not survive %s: phase=%d read=%d", mode, current.PhaseFloor(), current.MaintenanceStats().ReadFloor)
			}
			replay := proto.CloneOf(original)
			replay.Target = current.Target()
			write, err = ApplyCommand(replay, 41)
			requireNoError(t, err)
			if got := applyHistoryTest(t, current, write); !bytes.Equal(got, receipt) {
				t.Fatal("restored or split owner changed the exact original acknowledgement")
			}
			late, err := ApplyCommand(singlePut(current, "default", []byte("y"), []byte("late"), phaseFloor), phaseFloor)
			requireNoError(t, err)
			got, err := current.Apply(current.Applied()+1, late)
			requireNoError(t, err)
			if err := CheckOutcome(got); !errors.Is(err, ErrPhaseSealed) {
				t.Fatalf("restored or split owner admitted an old start at the floor: %v", err)
			}
		})
	}
}

func openPhaseTestMachine(t *testing.T, target *cluster.ShardTarget, bounds *cluster.PhysicalKeyRange) *Machine {
	t.Helper()
	m, err := Open(filepath.Join(t.TempDir(), "shard"), target, bounds, telemetry.TarpDatabase{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, m.Close()) })
	return m
}
