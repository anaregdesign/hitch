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

func TestReadSeesCommittedSecondaryBeforeMaterialization(t *testing.T) {
	machine := openTestMachine(t, filepath.Join(t.TempDir(), "store"))
	applyTestPut(t, machine, 1, "default", []byte("delete"), []byte("previous"), 1)
	applyTestPut(t, machine, 2, "default", []byte("guard"), []byte("unchanged"), 3)
	txn := transaction(machine, "default", []byte("remote-primary"), 5)
	writeSet := &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{
			{Key: []byte("delete"), Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}},
			put([]byte("insert"), nil),
		},
		Checks: []*cluster.IndexedCheck{{
			RequestIndex: 9, Check: &kv.Check{
				Key: []byte("guard"), Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT},
			},
		}},
	}
	prepareTest(t, machine, 3, txn, nil, writeSet)
	batch := &cluster.BatchGetRequest{Target: machine.Target(), Request: &kv.BatchGetRequest{
		Keyspace: "default", Keys: [][]byte{[]byte("delete"), []byte("insert"), []byte("guard"), []byte("insert")},
	}}
	pin := pinTestRead(t, machine, 4, 6, batch)
	if _, err := pin.BatchGet(t.Context(), batch); !errors.Is(err, ErrPending) {
		t.Fatalf("unresolved intent without a resolver: %v", err)
	}
	afterRead := WithPrimaryResolver(t.Context(), func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		return committedStatus(7), nil
	})
	before, err := pin.BatchGet(afterRead, batch)
	requireNoError(t, err)
	if string(before.Response.Results[0].GetRecord().GetValue()) != "previous" || before.Response.Results[1].GetRecord() != nil {
		t.Fatal("read observed a commit above its timestamp")
	}
	pin = pinTestRead(t, machine, 5, 8, batch)
	var calls int
	committed := WithPrimaryResolver(t.Context(), func(_ context.Context, got *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		if !proto.Equal(got, txn) {
			t.Fatal("resolver was given the wrong transaction")
		}
		calls++
		return committedStatus(7), nil
	})
	after, err := pin.BatchGet(committed, batch)
	requireNoError(t, err)
	records := after.GetResponse().GetResults()
	if records[0].GetRecord() != nil || records[1].GetRecord() == nil || len(records[1].GetRecord().GetValue()) != 0 ||
		!bytes.Equal(records[1].GetRecord().GetRevision(), Revision(txn.ClusterIncarnation, 7)) ||
		string(records[2].GetRecord().GetValue()) != "unchanged" || !proto.Equal(records[1], records[3]) ||
		len(after.Response.ReadView) != 0 || calls != 1 {
		t.Fatalf("wrong read while secondary still held an intent: %v, resolver calls: %d", after, calls)
	}
	query := &cluster.ScanRequest{Target: machine.Target(), Keyspace: "default", PhysicalRange: &cluster.PhysicalKeyRange{
		Start: PhysicalPosition("default", nil), End: KeyspaceEnd("default"),
	}}
	pin = pinTestRead(t, machine, 6, 9, query)
	scanned, err := pin.Scan(committed, query)
	requireNoError(t, err)
	if len(scanned.Records) != 2 || string(scanned.Records[0].Key) != "guard" || string(scanned.Records[1].Key) != "insert" {
		t.Fatalf("Scan lost an intent-only key or kept a committed delete: %v", scanned)
	}
	rolledBack := WithPrimaryResolver(t.Context(), func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		return abortedStatus(), nil
	})
	original, err := pin.Scan(rolledBack, query)
	requireNoError(t, err)
	if len(original.Records) != 2 || string(original.Records[0].Key) != "delete" || string(original.Records[1].Key) != "guard" {
		t.Fatalf("rollback did not expose previous state: %v", original)
	}
}

func TestPrimaryRecoveryWorkPersistsAndFencesDelayedSecondary(t *testing.T) {
	machine := openTestMachine(t, filepath.Join(t.TempDir(), "source"))
	first := transaction(machine, "default", []byte("a"), 1)
	second := transaction(machine, "default", []byte("b"), 2)
	prepareTest(t, machine, 1, first, [][]byte{[]byte("a"), []byte("x"), []byte("z")}, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put([]byte("a"), []byte("one"))},
	})
	prepareTest(t, machine, 2, second, [][]byte{[]byte("b")}, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put([]byte("b"), []byte("two"))},
	})
	work, cursor, err := machine.RecoveryWork(t.Context(), nil, 1)
	requireNoError(t, err)
	if len(work) != 1 || !proto.Equal(work[0].Transaction, first) || work[0].Status.GetPending() == nil ||
		len(work[0].Keys) != 2 || string(work[0].Keys[0]) != "x" || string(work[0].Keys[1]) != "z" || cursor == nil {
		t.Fatalf("unexpected first recovery page: %v", work)
	}
	exact, err := machine.FindRecoveryWork(t.Context(), machine.Target(), first)
	requireNoError(t, err)
	if exact == nil || !proto.Equal(exact.Transaction, first) || exact.Status.GetPending() == nil {
		t.Fatalf("exact lookup missed pending recovery work: %v", exact)
	}
	status, err := machine.TerminalPrimary(t.Context(), machine.Target(), first)
	requireNoError(t, err)
	if status != nil {
		t.Fatalf("pending primary was returned as terminal: %v", status)
	}
	next, end, err := machine.RecoveryWork(t.Context(), cursor, 1)
	requireNoError(t, err)
	if len(next) != 1 || !proto.Equal(next[0].Transaction, second) || len(next[0].Keys) != 0 || end != nil {
		t.Fatalf("recovery cursor skipped primary-only work: %v", next)
	}
	rollback := &cluster.FinishPrimaryRequest{Target: machine.Target(), Transaction: first,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}},
	}
	abort, err := FinishPrimaryCommand(rollback, false)
	requireNoError(t, err)
	result, err := machine.Apply(3, abort)
	requireNoError(t, err)
	terminal, err := DecodeFinishPrimary(result)
	requireNoError(t, err)
	done, err := ResolveCommand(SingleResolveRequest(machine.Target(), first, [][]byte{[]byte("x"), []byte("z")}), terminal.Status)
	requireNoError(t, err)
	applyTopologyTest(t, machine, 4, done)
	// A lost reply can repeat the same durable secondary resolution.
	applyTopologyTest(t, machine, 5, done)
	complete, err := RecoveryCompleteCommand(machine.Target(), first)
	requireNoError(t, err)
	applyTopologyTest(t, machine, 6, complete)
	snapshot, err := machine.Snapshot(6)
	requireNoError(t, err)
	restored := openTestMachine(t, filepath.Join(t.TempDir(), "restored"))
	requireNoError(t, restored.Restore(6, snapshot))
	applyTopologyTest(t, restored, 7, complete)
	work, end, err = restored.RecoveryWork(t.Context(), nil, 2)
	requireNoError(t, err)
	if len(work) != 1 || !proto.Equal(work[0].Transaction, second) || end != nil {
		t.Fatalf("completed recovery work reappeared after restore: %v", work)
	}
	exact, err = restored.FindRecoveryWork(t.Context(), restored.Target(), first)
	requireNoError(t, err)
	status, err = restored.TerminalPrimary(t.Context(), restored.Target(), first)
	requireNoError(t, err)
	if exact != nil || status.GetRolledBack() == nil {
		t.Fatalf("restore changed completed work or its decision: %v, %v", exact, status)
	}
	stale := restored.Target()
	stale.RangeEpoch++
	if status, err := restored.TerminalPrimary(t.Context(), stale, first); !errors.Is(err, ErrStaleTarget) || status != nil {
		t.Fatalf("terminal response ignored target epoch: %v, %v", status, err)
	}
	late, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: restored.Target(), Transaction: first, WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{put([]byte("z"), []byte("late"))},
		},
	})
	requireNoError(t, err)
	outcome, err := restored.Apply(8, late)
	requireNoError(t, err)
	if _, err := DecodePrewrite(outcome); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("delayed prewrite crossed the durable rollback fence: %v", err)
	}
}

func TestFirstOrderedPrimaryDecisionWinsCommitExpiryRace(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		firstCommit bool
	}{{"commit first", true}, {"expiry first", false}} {
		t.Run(scenario.name, func(t *testing.T) {
			machine := openTestMachine(t, filepath.Join(t.TempDir(), "source"))
			key := []byte("primary")
			txn := transaction(machine, "default", key, 1)
			prepareTest(t, machine, 1, txn, [][]byte{key}, &cluster.TxnWriteSet{
				Mutations: []*kv.Mutation{put(key, []byte("provisional"))},
			})
			finish := &cluster.FinishPrimaryRequest{Target: machine.Target(), Transaction: txn,
				Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 2}},
			}
			expiry := &cluster.FinishPrimaryRequest{Target: machine.Target(), Transaction: txn,
				Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
					Mode: cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED,
				}},
			}
			early := finishTest(t, machine, 2, expiry, false)
			if early.GetPending() == nil {
				t.Fatal("ineligible expiry was treated as terminal")
			}
			first, second := expiry, finish
			if scenario.firstCommit {
				first, second = finish, expiry
			}
			won := finishTest(t, machine, 3, first, true)
			duplicate := finishTest(t, machine, 4, second, true)
			if (won.GetCommitted() != nil) != scenario.firstCommit || !proto.Equal(won, duplicate) {
				t.Fatalf("terminal decision changed: first %v, second %v", won, duplicate)
			}
		})
	}
}

func finishTest(t *testing.T, machine *Machine, index uint64, request *cluster.FinishPrimaryRequest, expired bool) *cluster.PrimaryStatus {
	t.Helper()
	command, err := FinishPrimaryCommand(request, expired)
	requireNoError(t, err)
	outcome, err := machine.Apply(index, command)
	requireNoError(t, err)
	response, err := DecodeFinishPrimary(outcome)
	requireNoError(t, err)
	return response.GetStatus()
}

func prepareTest(t *testing.T, machine *Machine, index uint64, txn *cluster.TxnRef, participants [][]byte, set *cluster.TxnWriteSet) {
	t.Helper()
	request := &cluster.PrewriteRequest{Target: machine.Target(), Transaction: txn, WriteSet: set}
	if participants != nil {
		request.Primary = &cluster.PrimaryPrewrite{ParticipantKeys: participants}
	}
	command, err := PrewriteCommand(request)
	requireNoError(t, err)
	outcome, err := machine.Apply(index, command)
	requireNoError(t, err)
	response, err := DecodePrewrite(outcome)
	requireNoError(t, err)
	if response.GetPrepared() == nil {
		t.Fatalf("prepare failed: %v", response)
	}
}

func TestUnpreparedPrimaryExpiryFencesLatePrewriteAndScansOrphanSecondaries(t *testing.T) {
	ctx := t.Context()
	primary := openTestMachine(t, filepath.Join(t.TempDir(), "primary"))
	secondary, err := Open(
		filepath.Join(t.TempDir(), "secondary"),
		primary.Target(),
		&cluster.PhysicalKeyRange{Start: PhysicalPosition("default", []byte("m"))},
		telemetry.TarpDatabase{},
	)
	requireNoError(t, err)
	t.Cleanup(func() { _ = secondary.Close() })

	txn := transaction(primary, "default", []byte("a"), 10)
	prepareTest(t, secondary, 1, txn, nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{
			put([]byte("n"), []byte("v1")),
			put([]byte("z"), []byte("v2")),
		},
	})
	items, next, err := secondary.SecondaryIntentWork(ctx, nil, 8)
	requireNoError(t, err)
	if next != nil || len(items) != 1 || !proto.Equal(items[0].Transaction, txn) || len(items[0].Keys) != 2 {
		t.Fatalf("unexpected secondary intent scan: items=%v next=%x", items, next)
	}

	expiryReq := &cluster.FinishPrimaryRequest{
		Target:      primary.Target(),
		Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
			Mode: cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED,
		}},
	}
	if early := finishTest(t, primary, 1, expiryReq, false); early.GetUnknown() == nil {
		t.Fatalf("expected un-expired absent primary to stay unknown, got %v", early)
	}
	if fenced := finishTest(t, primary, 2, expiryReq, true); fenced.GetRolledBack() == nil {
		t.Fatalf("expected expired absent primary to roll back durably, got %v", fenced)
	}

	latePrewrite, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target:      primary.Target(),
		Transaction: txn,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("a"), []byte("n"), []byte("z")}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{put([]byte("a"), []byte("late"))},
		},
	})
	requireNoError(t, err)
	lateOutcome, err := primary.Apply(3, latePrewrite)
	requireNoError(t, err)
	if _, err := DecodePrewrite(lateOutcome); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("expected late primary prewrite to be fenced with ErrTxnConflict, got %v", err)
	}

	resolveCmd, err := ResolveCommand(
		SingleResolveRequest(secondary.Target(), txn, items[0].Keys),
		&cluster.PrimaryStatus{State: &cluster.PrimaryStatus_RolledBack{RolledBack: new(cluster.RolledBack)}},
	)
	requireNoError(t, err)
	_, err = secondary.Apply(2, resolveCmd)
	requireNoError(t, err)
	if secondary.AppliedIntents() != 0 {
		t.Fatalf("expected orphan secondary intents cleared, got %d", secondary.AppliedIntents())
	}
	readReq := getRequest(secondary, "default", []byte("n"))
	pin, err := secondary.PinCurrentRead(ctx, readReq)
	requireNoError(t, err)
	defer pin.Close()
	got, err := pin.Get(ctx, readReq)
	requireNoError(t, err)
	if got.GetResponse().GetRecord() != nil {
		t.Fatalf("expected zero partial commit after orphan expiry, got %v", got)
	}
}

func TestRetiredDecisionOpcodeCannotPrepare(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	key := []byte("a")
	raw, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: m.Target(), Transaction: transaction(m, "default", key, 10),
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(key, nil)}},
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{key, []byte("z")}},
	})
	requireNoError(t, err)
	raw[1] = 25
	if _, err := m.Apply(1, raw); !errors.Is(err, errCorrupt) {
		t.Fatalf("retired command accepted during replay: %v", err)
	}
	if _, err := m.ApplyBatch([]BatchEntry{{Index: 1, Data: raw}}); !errors.Is(err, errCorrupt) {
		t.Fatalf("retired command accepted in a batch: %v", err)
	}
	if m.Applied() != 0 || m.AppliedIntents() != 0 {
		t.Fatal("retired command advanced state")
	}
}

func TestTwoPutPrepareRequiresFinishAndRecovers(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "primary")
	p := openTestMachine(t, dir)
	target := proto.CloneOf(p.Target())
	target.ShardId++
	s := openPhaseTestMachine(t, target, &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", []byte("ca"))})
	messagesForTest(t, p)
	messagesForTest(t, s)
	left, right := put([]byte("c"), []byte("primary")), put([]byte("cz"), []byte("secondary"))
	txn := transaction(p, "default", left.Key, 10)
	prepareTest(t, s, 1, txn, nil, &cluster.TxnWriteSet{Mutations: []*kv.Mutation{right}})
	raw, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: p.Target(), Transaction: txn,
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{left}},
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{left.Key, right.Key}},
	})
	requireNoError(t, err)
	p.EnablePersistence()
	results, err := p.ApplyBatch([]BatchEntry{{Index: 1, Data: raw}, {Index: 2, Data: raw}})
	requireNoError(t, err)
	for _, out := range results {
		reply, err := DecodePrewrite(out)
		requireNoError(t, err)
		if reply.GetPrepared().GetMinCommitTs() <= txn.StartTs {
			t.Fatalf("prewrite failed to prepare: %v", reply)
		}
	}
	status, err := p.TerminalPrimary(ctx, p.Target(), txn)
	requireNoError(t, err)
	if status != nil || p.AppliedIntents() != 1 || s.AppliedIntents() != 1 {
		t.Fatalf("prewrite must leave both changes pending: %v", status)
	}
	req := getRequest(s, "default", right.Key)
	pin := pinTestRead(t, s, 2, 30, req)
	defer pin.Close()
	if _, err := pin.Get(ctx, req); !errors.Is(err, ErrPending) {
		t.Fatalf("provisional read: %v", err)
	}
	finishTest(t, p, 3, &cluster.FinishPrimaryRequest{
		Target: p.Target(), Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 20}},
	}, false)
	// Lose the coordinator and restart the primary before secondary resolution.
	requireNoError(t, p.Close())
	p = openTestMachine(t, dir)
	messagesForTest(t, p)
	work, err := p.FindRecoveryWork(ctx, p.Target(), txn)
	requireNoError(t, err)
	if work == nil || work.Status.GetCommitted().GetCommitTs() != 20 || len(work.Keys) != 1 || !bytes.Equal(work.Keys[0], right.Key) {
		t.Fatalf("missing primary decision or secondary recovery work: %v", work)
	}
	visible := WithPrimaryResolver(ctx, func(_ context.Context, tx *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		return p.TerminalPrimary(ctx, p.Target(), tx)
	})
	got, err := pin.Get(visible, req)
	requireNoError(t, err)
	if !bytes.Equal(got.GetResponse().GetRecord().GetRevision(), Revision(txn.ClusterIncarnation, 20)) {
		t.Fatalf("late secondary was invisible: %v", got)
	}
	requireNoError(t, pin.Close())
	resolve, err := ResolveCommand(SingleResolveRequest(s.Target(), txn, work.Keys), work.Status)
	requireNoError(t, err)
	for range 2 {
		requireNoError(t, CheckOutcome(applyHistoryTest(t, s, resolve)))
	}
	for owner, mutation := range map[*Machine]*kv.Mutation{p: left, s: right} {
		key := mutation.Key
		r := getRequest(owner, "default", key)
		point, err := owner.PinCurrentRead(ctx, r)
		requireNoError(t, err)
		reply, err := point.Get(ctx, r)
		requireNoError(t, err)
		requireNoError(t, point.Close())
		record := reply.GetResponse().GetRecord()
		if !bytes.Equal(record.GetRevision(), Revision(txn.ClusterIncarnation, 20)) || !bytes.Equal(record.GetValue(), mutation.GetPutValue()) {
			t.Fatalf("wrong durable record: %v", record)
		}
		q, _ := queued(t, owner, key)
		if owner.AppliedIntents() != 0 || len(q.Events) != 1 {
			t.Fatalf("expected resolved intent and one CDC event for %q", key)
		}
	}
}

func TestSecondaryFirstPrewritePreservesSnapshotIsolation(t *testing.T) {
	ctx := t.Context()
	primary := openTestMachine(t, filepath.Join(t.TempDir(), "primary"))
	secondary := openTestMachine(t, filepath.Join(t.TempDir(), "secondary"))

	applyTestPut(t, secondary, 1, "default", []byte("s"), []byte("before"), 2)
	readReq := getRequest(secondary, "default", []byte("s"))
	pin0, err := secondary.PinCurrentRead(ctx, readReq)
	requireNoError(t, err)
	baselineRead, err := pin0.Get(ctx, readReq)
	pin0.Close()
	requireNoError(t, err)
	baselineView := baselineRead.GetResponse().GetReadView()
	if len(baselineView) == 0 {
		t.Fatal("missing baseline read view")
	}

	txn := transaction(primary, "default", []byte("p"), 5)
	// Secondary prewrite lands before primary prewrite.
	prepareTest(t, secondary, 2, txn, nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put([]byte("s"), []byte("wave"))},
	})
	pin1, currentErr := secondary.PinCurrentRead(ctx, readReq)
	if pin1 != nil {
		pin1.Close()
	}
	if !errors.Is(currentErr, ErrReadIntentOverlap) {
		t.Fatalf("expected undecided secondary intent to reject current read with ErrReadIntentOverlap, got %v", currentErr)
	}
	fencedPin := pinTestRead(t, secondary, 3, 6, readReq)
	_, pendingErr := fencedPin.Get(ctx, readReq)
	requireNoError(t, fencedPin.Close())
	if !errors.Is(pendingErr, ErrPending) {
		t.Fatalf("expected undecided secondary intent to block fenced read with ErrPending, got %v", pendingErr)
	}

	prepareTest(t, primary, 1, txn, [][]byte{[]byte("p"), []byte("s")}, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put([]byte("p"), []byte("wave"))},
	})
	committed := finishTest(t, primary, 2, &cluster.FinishPrimaryRequest{
		Target:      primary.Target(),
		Transaction: txn,
		Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 12}},
	}, false)
	if committed.GetCommitted().GetCommitTs() != 12 {
		t.Fatalf("expected commit at 12, got %v", committed)
	}

	resolveCmd, err := ResolveCommand(SingleResolveRequest(secondary.Target(), txn, [][]byte{[]byte("s")}), committed)
	requireNoError(t, err)
	_, err = secondary.Apply(4, resolveCmd)
	requireNoError(t, err)

	// Earlier ReadView must reject newer commit (no skewed/fractured snapshot), while fresh read sees it.
	guardedReq := &cluster.GetRequest{
		Target:  secondary.Target(),
		Request: &kv.GetRequest{Keyspace: "default", Key: []byte("s"), ReadView: baselineView},
	}
	pin2, err := secondary.PinCurrentRead(ctx, guardedReq)
	requireNoError(t, err)
	_, viewErr := pin2.Get(ctx, guardedReq)
	pin2.Close()
	if !errors.Is(viewErr, ErrReadView) {
		t.Fatalf("expected earlier ReadView to detect newer commit with ErrReadView, got %v", viewErr)
	}
	pin3, err := secondary.PinCurrentRead(ctx, readReq)
	requireNoError(t, err)
	defer pin3.Close()
	fresh, err := pin3.Get(ctx, readReq)
	requireNoError(t, err)
	if string(fresh.GetResponse().GetRecord().GetValue()) != "wave" {
		t.Fatalf("expected fresh read to observe committed wave value, got %v", fresh)
	}
}

// Lose the coordinator after FinishPrimary. A secondary held by the same
// shard must survive restart in the manifest and accept delayed pushes even
// after recovery and a subsequent guarded write.
func TestRecoveryOfPrimaryBatchSecondary(t *testing.T) {
	for _, mode := range []string{"guards", "mutations", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			m := openTestMachine(t, dir)
			a, b := []byte("a"), []byte("b")
			applyTestPut(t, m, 1, "default", b, []byte("original"), 1)
			txn := transaction(m, "default", a, 10)
			revision := func(ts uint64) *kv.Check {
				return &kv.Check{Key: b, Condition: &kv.Check_Revision{Revision: Revision(txn.ClusterIncarnation, ts)}}
			}
			set := &cluster.TxnWriteSet{Checks: []*cluster.IndexedCheck{
				{RequestIndex: 0, Check: revision(2)},
				{RequestIndex: 1, Check: &kv.Check{Key: a, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
			}}
			if mode != "guards" {
				set.Mutations = []*kv.Mutation{put(b, []byte("prepared"))}
			}
			prepareTest(t, m, 2, txn, [][]byte{a, b}, set)
			write := func(at, observed uint64) (*kv.ApplyResponse, error) {
				t.Helper()
				request := singlePut(m, "default", b, []byte("updated"), at)
				request.Request.Checks = []*kv.Check{revision(observed)}
				command, err := ApplyCommand(request, at)
				requireNoError(t, err)
				result, err := m.Apply(m.Applied()+1, command)
				requireNoError(t, err)
				reply, err := DecodeApply(result)
				return reply.GetResponse(), err
			}
			if _, err := write(11, 2); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("competing write crossed a pending intent: %v", err)
			}
			finish := &cluster.FinishPrimaryRequest{Target: m.Target(), Transaction: txn,
				Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 20}}}
			if mode == "rollback" {
				finish.Decision = &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}}
			}
			terminal := finishTest(t, m, m.Applied()+1, finish, false)
			requireNoError(t, m.Close())
			m = openTestMachine(t, dir)
			work, err := m.FindRecoveryWork(t.Context(), m.Target(), txn)
			requireNoError(t, err)
			if work == nil || !proto.Equal(work.Status, terminal) || len(work.Keys) != 1 || !bytes.Equal(work.Keys[0], b) || m.AppliedIntents() != 1 {
				t.Fatalf("lost same-shard secondary after reopen: %v, intents=%d", work, m.AppliedIntents())
			}
			request := SingleResolveRequest(m.Target(), txn, work.Keys)
			resolve, err := ResolveCommand(request, work.Status)
			requireNoError(t, err)
			applyTopologyTest(t, m, m.Applied()+1, resolve)
			complete, err := RecoveryCompleteCommand(m.Target(), txn)
			requireNoError(t, err)
			applyTopologyTest(t, m, m.Applied()+1, complete)
			observed := uint64(2)
			if mode == "mutations" {
				observed = 20
			}
			if got, err := write(30, observed); err != nil || got.GetApplied() == nil {
				t.Fatalf("first guarded write after recovery: %v, %v", got, err)
			}
			applyTopologyTest(t, m, m.Applied()+1, resolve)
			if got, err := write(31, observed); err != nil || got.GetConditionFailed() == nil {
				t.Fatalf("duplicate resolution invalidated a newer write: %v, %v", got, err)
			}
			if got, err := write(32, 30); err != nil || got.GetApplied() == nil {
				t.Fatalf("expected revision 30 after delayed resolution: %v, %v", got, err)
			}
		})
	}
}
