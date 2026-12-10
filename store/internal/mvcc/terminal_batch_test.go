package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/terminalpb"
	"google.golang.org/protobuf/proto"
)

func TestTerminalBatchResolutionMatchesSerialAndSurvivesReplay(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "batch")
	batched := openTestMachine(t, dir)
	serial := openTestMachine(t, filepath.Join(root, "serial"))
	keyA, keyB := []byte("z/commit"), []byte("z/rollback")
	a := transaction(batched, "default", []byte("primary-a"), 2)
	b := transaction(batched, "default", []byte("primary-b"), 3)
	for _, m := range []*Machine{batched, serial} {
		prepareTest(t, m, 1, a, nil, &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(keyA, []byte("committed"))}})
		prepareTest(t, m, 2, b, nil, &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(keyB, []byte("rolled back"))}})
	}
	target := batched.Target()
	item := func(txn *cluster.TxnRef, key []byte, ts uint64) *terminalpb.TerminalResolution {
		return &terminalpb.TerminalResolution{Secondary: &terminalpb.SecondaryKeys{Transaction: txn, Keys: [][]byte{key}}, CommitTs: ts}
	}
	raw := &terminalpb.ApplyTerminalResolutions{Target: target, Items: []*terminalpb.TerminalResolution{
		item(a, keyA, 10), item(b, []byte("missing"), 11),
	}}
	cmd, err := BatchResolveCommand(raw)
	requireNoError(t, err)
	before := terminalBatchRows(t, batched)
	out, err := batched.Apply(3, cmd)
	requireNoError(t, err)
	if !errors.Is(CheckOutcome(out), ErrTxnConflict) || batched.AppliedIntents() != 2 ||
		!reflect.DeepEqual(before, terminalBatchRows(t, batched)) {
		t.Fatal("replicated rejection partially applied an earlier item")
	}

	raw.Items[1] = item(b, keyA, 0)
	if _, err := BatchResolveCommand(raw); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("different transactions on the same logical key entered one snapshot: %v", err)
	}
	raw.Items[1] = item(b, keyB, 0)
	cmd, err = BatchResolveCommand(raw)
	requireNoError(t, err)
	response, err := batched.Apply(4, cmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(response))
	for i, r := range raw.Items {
		status := abortedStatus()
		if r.CommitTs != 0 {
			status = committedStatus(r.CommitTs)
		}
		one, err := ResolveCommand(&cluster.ResolveLocksRequest{Target: serial.Target(),
			Transaction: r.Secondary.Transaction, Keys: r.Secondary.Keys}, status)
		requireNoError(t, err)
		applyTopologyTest(t, serial, uint64(3+i), one)
	}
	after := terminalBatchRows(t, serial)
	if batched.AppliedIntents() != 0 || !reflect.DeepEqual(after, terminalBatchRows(t, batched)) {
		t.Fatal("batched and serial outcomes differ on disk")
	}
	requireNoError(t, batched.Close())
	batched = openTestMachine(t, dir)
	applyTopologyTest(t, batched, batched.Applied()+1, cmd)
	if !reflect.DeepEqual(after, terminalBatchRows(t, batched)) {
		t.Fatal("idempotent batch replay after journal reopen changed rows")
	}

	seal, err := PhaseSealCommand(target, 12)
	requireNoError(t, err)
	applyHistoryTest(t, batched, seal)
	page, err := batched.PlanTerminalHistory(t.Context(), 12, nil)
	requireNoError(t, err)
	applyHistoryTest(t, batched, page.Command)
	if terminalBatchRows(t, batched)[string(decidedKey(b, keyB))] != nil {
		t.Fatal("terminal pruning did not remove the obsolete rollback marker")
	}
	step := testSplitStep(batched, []byte("m"))
	proof, err := batched.ProveSplit(t.Context(), step)
	requireNoError(t, err)
	applyHistoryTest(t, batched, proof.Command)
	seed, err := batched.SplitSeed(t.Context(), step.GetChild())
	requireNoError(t, err)
	child := openPhaseTestMachine(t, step.GetChild().Target, step.GetChild().Range)
	requireNoError(t, child.Restore(0, seed))
	stale, err := child.Apply(1, cmd)
	requireNoError(t, err)
	if err := CheckOutcome(stale); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("pre-split target was accepted on the child: %v", err)
	}
	raw.Target = child.Target()
	cmd, err = BatchResolveCommand(raw)
	requireNoError(t, err)
	applyTopologyTest(t, child, 2, cmd)
	pin, err := child.PinCurrentRead(t.Context(), getRequest(child, "default", keyA))
	requireNoError(t, err)
	defer pin.Close()
	got, err := pin.Get(t.Context(), getRequest(child, "default", keyA))
	requireNoError(t, err)
	if r := got.GetResponse().GetRecord(); !bytes.Equal(r.GetValue(), []byte("committed")) ||
		!bytes.Equal(r.GetRevision(), Revision(target.ClusterIncarnation, 10)) ||
		terminalBatchRows(t, child)[string(decidedKey(b, keyB))] != nil {
		t.Fatal("pruned split seed changed the commit or recreated an obsolete rollback fence")
	}
}

func TestTerminalBatchCompletionIsAtomicAndIdempotent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "primary")
	m := openTestMachine(t, dir)
	txns := []*cluster.TxnRef{transaction(m, "default", []byte("a"), 1), transaction(m, "default", []byte("b"), 2)}
	for i, txn := range txns {
		prepareTest(t, m, uint64(i+1), txn, [][]byte{txn.PrimaryKey, []byte("secondary")},
			&cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(txn.PrimaryKey, []byte("pending"))}})
	}
	rollback := func(txn *cluster.TxnRef) {
		t.Helper()
		cmd, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{Target: m.Target(), Transaction: txn,
			Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}}}, false)
		requireNoError(t, err)
		applyHistoryTest(t, m, cmd)
	}
	rollback(txns[0])
	cmd, err := BatchRecoveryCompleteCommand(m.Target(), txns)
	requireNoError(t, err)
	rejected, err := m.Apply(m.Applied()+1, cmd)
	requireNoError(t, err)
	pending, err := m.FindRecoveryWorkBatch(t.Context(), m.Target(), txns)
	requireNoError(t, err)
	if !errors.Is(CheckOutcome(rejected), ErrTxnConflict) || pending[0].Status.GetRolledBack() == nil ||
		pending[1].Status.GetPending() == nil || terminalBatchRows(t, m)[string(resolutionKey(txns[0]))] != nil {
		t.Fatal("mixed terminal/pending completion published partial progress")
	}
	rollback(txns[1])
	saved := applyHistoryTest(t, m, cmd)
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	replay, err := m.Apply(m.Applied(), cmd)
	requireNoError(t, err)
	if !bytes.Equal(saved, replay) {
		t.Fatal("completion's durable outcome changed on restart")
	}
	applyHistoryTest(t, m, cmd)
	work, err := m.FindRecoveryWorkBatch(t.Context(), m.Target(), txns)
	requireNoError(t, err)
	durable := terminalBatchRows(t, m)
	for i, txn := range txns {
		if work[i] != nil || !bytes.Equal(durable[string(resolutionKey(txn))], []byte{1}) {
			t.Fatal("recovery marker or cleared work did not survive idempotent replay")
		}
	}
}

func TestTerminalBatchRejectsRepeatedRefsAndOversizedCommands(t *testing.T) {
	m := openTestMachine(t, filepath.Join(t.TempDir(), "limits"))
	a, b := transaction(m, "default", []byte("a"), 1), transaction(m, "default", []byte("b"), 2)
	collision := proto.CloneOf(a)
	collision.CoordinatorId = "different-coordinator"
	if _, err := BatchRecoveryCompleteCommand(m.Target(), []*cluster.TxnRef{a, collision}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("two references to the same durable primary row were batched: %v", err)
	}
	msg := &terminalpb.ApplyTerminalResolutions{Target: m.Target(), Items: []*terminalpb.TerminalResolution{
		{Secondary: &terminalpb.SecondaryKeys{Transaction: a}},
		{Secondary: &terminalpb.SecondaryKeys{Transaction: b, Keys: [][]byte{[]byte("extra")}}},
	}}
	for i := range MaxOperations {
		msg.Items[0].Secondary.Keys = append(msg.Items[0].Secondary.Keys, []byte(fmt.Sprintf("key-%d", i)))
	}
	if _, err := BatchResolveCommand(msg); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("more than the total operation count was encoded: %v", err)
	}
}

func terminalBatchRows(t *testing.T, m *Machine) map[string][]byte {
	t.Helper()
	snapshot, err := m.db.Snapshot()
	requireNoError(t, err)
	defer snapshot.Close()
	evidence := make(map[string][]byte)
	for row, err := range snapshot.Scan(t.Context()) {
		requireNoError(t, err)
		if !bytes.Equal(row.Key, stateKey) {
			evidence[string(row.Key)] = bytes.Clone(row.Value)
		}
	}
	return evidence
}
