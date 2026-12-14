package mvcc

import (
	"errors"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestRangeGuardRejectsPhantomAfterInsertAndDelete(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	key := []byte("j")
	token, e := stateViewToken(m.state, m.Target(), "default", 100, nil)
	requireNoError(t, e)
	applyTestPut(t, m, 1, "default", key, []byte("phantom"), 1)
	del := singlePut(m, "default", key, nil, 3)
	del.Request.Mutations[0].Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
	cmd, e := ApplyCommand(del, 4)
	requireNoError(t, e)
	applyHistoryTest(t, m, cmd)
	req := singlePut(m, "default", []byte("a"), []byte("forbidden"), 5)
	req.Request.Checks = []*kv.Check{{Key: []byte("b"), ReadView: token}}
	if CanPrecheckApply(req) {
		t.Fatal("range check incorrectly discarded before ordered application")
	}
	cmd, e = ApplyCommand(req, 6)
	requireNoError(t, e)
	result, e := DecodeApply(applyHistoryTest(t, m, cmd))
	requireNoError(t, e)
	if result.GetResponse().GetConditionFailed() == nil || m.state.mutations != 2 {
		t.Fatalf("insert/delete escaped: %v", result)
	}
}

func TestRangeGuardSurvivesRestartUntilFinalResolution(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	key := []byte("a")
	token, e := stateViewToken(m.state, m.Target(), "default", 100, nil)
	requireNoError(t, e)
	txn := transaction(m, "default", key, 2)
	set := &cluster.TxnWriteSet{Checks: []*cluster.IndexedCheck{{Check: &kv.Check{Key: key, ReadView: token}}}}
	prepareTest(t, m, 1, txn, [][]byte{key}, set)
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	prepareTest(t, m, 2, txn, [][]byte{key}, set)
	if _, e := m.ProveSplit(t.Context(), testSplitStep(m, []byte("m"))); !errors.Is(e, ErrPending) {
		t.Fatalf("protected split %v", e)
	}
	req := singlePut(m, "default", []byte("z"), []byte("blocked"), 3)
	cmd, e := ApplyCommand(req, 4)
	requireNoError(t, e)
	result, e := m.Apply(3, cmd)
	requireNoError(t, e)
	if !errors.Is(CheckOutcome(result), ErrTxnConflict) {
		t.Fatalf("unrelated insertion escaped guard: %v", CheckOutcome(result))
	}
	other := transaction(m, "default", []byte("q"), 7)
	cmd, e = PrewriteCommand(&cluster.PrewriteRequest{Target: m.Target(), Transaction: other, Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{other.PrimaryKey}}, WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(other.PrimaryKey, []byte("blocked"))}}})
	requireNoError(t, e)
	result, e = m.Apply(4, cmd)
	requireNoError(t, e)
	if !errors.Is(CheckOutcome(result), ErrTxnConflict) {
		t.Fatal("competing 2PC escaped guard")
	}
	outcome := finishTest(t, m, 5, &cluster.FinishPrimaryRequest{Target: m.Target(), Transaction: txn, Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 9}}}, false)
	if outcome.GetCommitted() == nil || m.state.rangeGuard {
		t.Fatalf("guard not released at decision: %v", outcome)
	}
	applyTestPut(t, m, 6, "default", []byte("z"), []byte("after"), 10)
}
