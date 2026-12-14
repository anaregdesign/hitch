package mvcc

import (
	"bytes"
	"errors"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestRecoveryReadsAppliedDecisionsWithoutFlushing(t *testing.T) {
	for _, name := range []string{"commit", "rollback"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			m := openTestMachine(t, t.TempDir())
			target := m.Target()
			a, b := []byte("a"), []byte("b")
			txn := transaction(m, "default", a, 1)
			missing := transaction(m, "default", []byte("other"), 3)
			txns := []*cluster.TxnRef{missing, txn}
			// Both the work marker and the secondary intent are in Tarp. Their
			// pending deletions must shadow the base without a synchronous wait.
			prepareTest(t, m, 1, txn, [][]byte{a, b}, &cluster.TxnWriteSet{
				Mutations: []*kv.Mutation{put(a, []byte("one")), put(b, []byte("two"))},
			})
			release, started, _ := suspendStorage(t, m, nil)
			// Release the writer if a regression blocks a synchronous lookup.
			watchdog := time.AfterFunc(5*time.Second, release)
			defer watchdog.Stop()
			apply := func(index uint64, command []byte, err error) {
				t.Helper()
				requireNoError(t, err)
				_, err = m.ApplyBatch([]BatchEntry{{Index: index, Data: command}})
				requireNoError(t, err)
			}
			commit := uint64(2)
			finish := &cluster.FinishPrimaryRequest{Target: target, Transaction: txn,
				Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commit}}}
			if name == "rollback" {
				commit = 0
				finish.Decision = &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}}
			}
			command, err := FinishPrimaryCommand(finish, false)
			apply(2, command, err)
			<-started
			status, err := m.TerminalPrimary(ctx, target, txn)
			requireNoError(t, err)
			if ts, ok := TerminalDecisionCommitTs(txn, status); !ok || ts != commit {
				t.Fatalf("terminal decision %v", status)
			}
			statuses, err := m.TerminalPrimaryBatch(ctx, target, txns)
			requireNoError(t, err)
			if len(statuses) != 2 || statuses[0] != nil || !proto.Equal(statuses[1], status) {
				t.Fatalf("batch decisions %v", statuses)
			}
			work, err := m.FindRecoveryWork(ctx, target, txn)
			requireNoError(t, err)
			if work == nil || !proto.Equal(work.Status, status) || len(work.Keys) != 1 || !bytes.Equal(work.Keys[0], b) {
				t.Fatalf("work %+v", work)
			}
			view, err := m.primaryBatchView(target, txns, true)
			requireNoError(t, err)
			defer view.base.Close()
			if len(view.pending) != 0 {
				t.Fatal("recovery pin retained unrelated frames")
			}
			request := SingleResolveRequest(target, txn, [][]byte{b})
			check := func(want bool) {
				t.Helper()
				got, err := m.AlreadyResolved(ctx, request, commit)
				requireNoError(t, err)
				group, err := m.AlreadyResolvedBatch(ctx, target, []*cluster.ResolveLocksEntry{ResolutionEntry(txn, [][]byte{b}, commit)})
				requireNoError(t, err)
				if got != want || len(group) != 1 || group[0] != want {
					t.Fatalf("resolved %v batch %v want %v", got, group, want)
				}
			}
			check(false)
			command, err = ResolveCommand(request, status)
			apply(3, command, err)
			check(true)
			command, err = RecoveryCompleteCommand(target, txn)
			apply(4, command, err)
			work, err = m.FindRecoveryWork(ctx, target, txn)
			requireNoError(t, err)
			group, err := m.FindRecoveryWorkBatch(ctx, target, txns)
			requireNoError(t, err)
			if work != nil || len(group) != 2 || group[0] != nil || group[1] != nil {
				t.Fatalf("completed work %+v %v", work, group)
			}
			if !watchdog.Stop() {
				t.Fatal("recovery lookup waited on persistence")
			}
			release()
			requireNoError(t, m.FlushApplied(4))
			check(true)
			work, err = findRecoveryWork(ctx, view, txn)
			requireNoError(t, err)
			if work == nil || !proto.Equal(work.Status, status) {
				t.Fatal("pinned work changed after retirement")
			}
		})
	}
}

func TestRecoveryReadsPropagatePersistenceFailure(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	ctx, target := t.Context(), m.Target()
	txn := transaction(m, "default", []byte("a"), 1)
	fault := errors.New("injected persistence failure")
	release, started, _ := suspendStorage(t, m, fault)
	_, err := m.ApplyBatch([]BatchEntry{{Index: 1}})
	requireNoError(t, err)
	<-started
	release()
	if !errors.Is(m.FlushApplied(1), fault) {
		t.Fatal("missing persistence error")
	}
	if _, err = m.TerminalPrimary(ctx, target, txn); !errors.Is(err, fault) {
		t.Fatalf("terminal: %v", err)
	}
	if _, err = m.FindRecoveryWorkBatch(ctx, target, []*cluster.TxnRef{txn}); !errors.Is(err, fault) {
		t.Fatalf("work: %v", err)
	}
	if _, err = m.AlreadyResolved(ctx, SingleResolveRequest(target, txn, [][]byte{[]byte("b")}), 2); !errors.Is(err, fault) {
		t.Fatalf("resolution: %v", err)
	}
	if err = m.Close(); !errors.Is(err, fault) {
		t.Fatalf("close: %v", err)
	}
}
