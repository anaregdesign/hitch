package mvcc

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestReadSeesCommittedSecondaryBeforeMaterialization(t *testing.T) {
	machine := openTestMachine(t, filepath.Join(t.TempDir(), "store"))
	applyTestPut(t, machine, 1, 1, []byte("delete"), []byte("previous"), 1)
	applyTestPut(t, machine, 2, 1, []byte("guard"), []byte("unchanged"), 3)
	txn := transaction(machine, 1, []byte("remote-primary"), 5)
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
		KeyspaceId: 1, Keys: [][]byte{[]byte("delete"), []byte("insert"), []byte("guard"), []byte("insert")},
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
	query := &cluster.ScanRequest{Target: machine.Target(), KeyspaceId: 1, PhysicalRange: &cluster.PhysicalKeyRange{
		Start: PhysicalPosition(1, nil), End: PhysicalPosition(2, nil),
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
	first := transaction(machine, 1, []byte("a"), 1)
	second := transaction(machine, 1, []byte("b"), 2)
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
	done, err := ResolveCommand(&cluster.ResolveLocksRequest{
		Target: machine.Target(), Transaction: first, Keys: [][]byte{[]byte("x"), []byte("z")},
	}, terminal.Status)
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
			txn := transaction(machine, 1, key, 1)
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
