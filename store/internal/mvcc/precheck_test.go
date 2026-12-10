package mvcc

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestPrecheckApplyShortCircuitsAndGuards(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "machine")
	machine := openTestMachine(t, dir)
	defer machine.Close()

	makeAttempt := func(id byte, primary []byte, checks []*kv.Check, mutations []*kv.Mutation) *cluster.ApplyRequest {
		return &cluster.ApplyRequest{
			Target: machine.target,
			Transaction: &cluster.TxnRef{
				Keyspace:           "default",
				PrimaryKey:         primary,
				AttemptId:          bytes.Repeat([]byte{id}, 16),
				ClusterIncarnation: machine.target.ClusterIncarnation,
				CoordinatorId:      "test-coordinator",
			},
			Request: &kv.ApplyRequest{
				Keyspace:  "default",
				Checks:    checks,
				Mutations: mutations,
			},
		}
	}

	// 1. Unconditional Put without Checks is ineligible for pre-check.
	putOnly := singlePut(machine, "default", []byte("k1"), []byte("v1"), 1)
	if CanPrecheckApply(putOnly) {
		t.Fatal("unconditional Put should not be eligible for pre-check")
	}

	// 2. Absent Delete short-circuits with Applied{} and nil Revision.
	absentDel := makeAttempt(2, []byte("missing"), nil, []*kv.Mutation{{
		Key:       []byte("missing"),
		Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}},
	}})
	if !CanPrecheckApply(absentDel) {
		t.Fatal("unconditional Delete should be eligible for pre-check")
	}
	res, err := machine.PrecheckApply(t.Context(), absentDel, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckNoopDelete || res.Response.GetResponse().GetApplied() == nil ||
		len(res.Response.GetResponse().GetApplied().GetRevision()) != 0 {
		t.Fatalf("unexpected absent delete pre-check outcome: %+v", res)
	}

	// 3. Seed k1="v1" at commitTs=10 and advance readFence=10.
	putCmd, err := ApplyCommand(putOnly, 10)
	requireNoError(t, err)
	_, err = machine.Apply(1, putCmd)
	requireNoError(t, err)
	fenceCmd, err := ReadFenceCommand(10, getRequest(machine, "default", []byte("k1")))
	requireNoError(t, err)
	_, err = machine.Apply(2, fenceCmd)
	requireNoError(t, err)

	// 4. Multi-check evaluates in 0..N-1 order and reports exact failing CheckIndex.
	casFailSecond := makeAttempt(3, []byte("k1"), []*kv.Check{
		{Key: []byte("k1"), Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}},
		{Key: []byte("k2"), Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}},
	}, []*kv.Mutation{{
		Key:       []byte("k1"),
		Operation: &kv.Mutation_PutValue{PutValue: []byte("v2")},
	}})
	res, err = machine.PrecheckApply(t.Context(), casFailSecond, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckConditionFailed || res.Response.GetResponse().GetConditionFailed().GetCheckIndex() != 1 {
		t.Fatalf("expected ConditionFailed at CheckIndex=1, got %+v", res)
	}

	// 5. Passing CAS check with Put mutation returns ApplyPrecheckPass.
	casPass := makeAttempt(4, []byte("k1"), []*kv.Check{
		{Key: []byte("k1"), Condition: &kv.Check_Revision{Revision: Revision(machine.target.ClusterIncarnation, 10)}},
	}, []*kv.Mutation{{
		Key:       []byte("k1"),
		Operation: &kv.Mutation_PutValue{PutValue: []byte("v2")},
	}})
	res, err = machine.PrecheckApply(t.Context(), casPass, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckPass || res.Response != nil {
		t.Fatalf("expected ApplyPrecheckPass, got %+v", res)
	}

	// 6. Delete of a live key returns ApplyPrecheckPass; after deleting k1, Delete short-circuits again.
	delLive := makeAttempt(5, []byte("k1"), nil, []*kv.Mutation{{
		Key:       []byte("k1"),
		Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}},
	}})
	res, err = machine.PrecheckApply(t.Context(), delLive, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckPass {
		t.Fatalf("live key delete must pass through to Raft, got %+v", res)
	}
	delCmd, err := ApplyCommand(delLive, 12)
	requireNoError(t, err)
	_, err = machine.Apply(3, delCmd)
	requireNoError(t, err)

	delTombstoned := makeAttempt(6, []byte("k1"), nil, []*kv.Mutation{{
		Key:       []byte("k1"),
		Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}},
	}})
	res, err = machine.PrecheckApply(t.Context(), delTombstoned, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckNoopDelete {
		t.Fatalf("already-deleted key must short-circuit as noop_delete, got %+v", res)
	}

	// 7. Terminal receipt / Coordinator fence guard must fall through.
	fencedDel := makeAttempt(7, []byte("never-existed"), nil, []*kv.Mutation{{
		Key:       []byte("never-existed"),
		Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}},
	}})
	finishFence, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{
		Target:      machine.target,
		Transaction: fencedDel.Transaction,
		Decision: &cluster.FinishPrimaryRequest_Rollback{
			Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR},
		},
	}, false)
	requireNoError(t, err)
	_, err = machine.Apply(4, finishFence)
	requireNoError(t, err)
	res, err = machine.PrecheckApply(t.Context(), fencedDel, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckFallthroughTerminal || res.Response != nil {
		t.Fatalf("fenced attempt must fall through to Raft, got %+v", res)
	}

	// 8. MinAfterTs causal lower-bound guard.
	causalOK := makeAttempt(8, []byte("absent-2"), nil, []*kv.Mutation{{
		Key:       []byte("absent-2"),
		Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}},
	}})
	causalOK.MinAfterTs = 10
	res, err = machine.PrecheckApply(t.Context(), causalOK, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckNoopDelete {
		t.Fatalf("satisfied MinAfterTs=10 should allow noop_delete, got %+v", res)
	}
	causalPending := makeAttempt(9, []byte("absent-2"), nil, []*kv.Mutation{{
		Key:       []byte("absent-2"),
		Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}},
	}})
	causalPending.MinAfterTs = 11 // readFence is 10 < 11
	res, err = machine.PrecheckApply(t.Context(), causalPending, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckFallthroughMinAfterTs {
		t.Fatalf("unsatisfied MinAfterTs=11 must fall through, got %+v", res)
	}

	// 9. Secondary vs Primary active 2PC intent guards.
	secTxn := &cluster.TxnRef{
		Keyspace:           "default",
		StartTs:            20,
		PrimaryKey:         []byte("primary-elsewhere"),
		ClusterIncarnation: machine.target.ClusterIncarnation,
		CoordinatorId:      "test-coordinator",
	}
	secPrewrite, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target:      machine.target,
		Transaction: secTxn,
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{
				Key:       []byte("sec-key"),
				Operation: &kv.Mutation_PutValue{PutValue: []byte("pending")},
			}},
		},
	})
	requireNoError(t, err)
	_, err = machine.Apply(5, secPrewrite)
	requireNoError(t, err)

	secCheck := makeAttempt(10, []byte("sec-key"), []*kv.Check{{
		Key:       []byte("sec-key"),
		Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT},
	}}, []*kv.Mutation{{
		Key:       []byte("sec-key"),
		Operation: &kv.Mutation_PutValue{PutValue: []byte("next")},
	}})
	var overlap *ReadIntentOverlap
	_, err = machine.PrecheckApply(t.Context(), secCheck, true)
	if !errors.As(err, &overlap) || len(overlap.Intents) != 1 {
		t.Fatalf("expected ReadIntentOverlap for secondary intent with collect=true, got err=%v", err)
	}
	res, err = machine.PrecheckApply(t.Context(), secCheck, false)
	requireNoError(t, err)
	if res.Outcome != ApplyPrecheckFallthroughIntent {
		t.Fatalf("expected ApplyPrecheckFallthroughIntent with collect=false, got %+v", res)
	}
}

func TestRedundantTombstoneElisionAcrossOnePhaseBatchAndTwoPhase(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "machine")
	machine := openTestMachine(t, dir)
	defer machine.Close()

	countVersions := func() int {
		snapshot, err := machine.db.Snapshot()
		requireNoError(t, err)
		defer snapshot.Close()
		count := 0
		for _, err := range snapshot.KeysRange(context.Background(), []byte{versionFamily}, []byte{versionFamily + 1}) {
			requireNoError(t, err)
			count++
		}
		return count
	}

	// 1. 1PC mixed Put("live") + Delete("absent"): only 1 version ("live") may be written.
	mixed1PC := &cluster.ApplyRequest{
		Target: machine.target,
		Transaction: &cluster.TxnRef{
			Keyspace:           "default",
			PrimaryKey:         []byte("absent"),
			AttemptId:          bytes.Repeat([]byte{0x01}, 16),
			ClusterIncarnation: machine.target.ClusterIncarnation,
			CoordinatorId:      "test-coordinator",
		},
		Request: &kv.ApplyRequest{
			Keyspace: "default",
			Mutations: []*kv.Mutation{
				{Key: []byte("absent"), Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}},
				{Key: []byte("live"), Operation: &kv.Mutation_PutValue{PutValue: []byte("v1")}},
			},
		},
	}
	cmd1, err := ApplyCommand(mixed1PC, 2)
	requireNoError(t, err)
	_, err = machine.Apply(1, cmd1)
	requireNoError(t, err)
	if got := countVersions(); got != 1 {
		t.Fatalf("versions after mixed Put+absent Delete = %d, want 1", got)
	}

	// 2. Intra-batch concurrent Delete("live") + second Delete("live") in ApplyBatch:
	// first writes 1 tombstone, second observes deleted=true in overlay and elides redundant tombstone.
	makeDel := func(attempt byte, commitTs uint64) []byte {
		req := &cluster.ApplyRequest{
			Target: machine.target,
			Transaction: &cluster.TxnRef{
				Keyspace:           "default",
				PrimaryKey:         []byte("live"),
				AttemptId:          bytes.Repeat([]byte{attempt}, 16),
				ClusterIncarnation: machine.target.ClusterIncarnation,
				CoordinatorId:      "test-coordinator",
			},
			Request: &kv.ApplyRequest{
				Keyspace:  "default",
				Mutations: []*kv.Mutation{{Key: []byte("live"), Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}}},
			},
		}
		raw, err := ApplyCommand(req, commitTs)
		requireNoError(t, err)
		return raw
	}
	_, err = machine.ApplyBatch([]BatchEntry{
		{Index: 2, Data: makeDel(0x02, 4)},
		{Index: 3, Data: makeDel(0x03, 5)},
	})
	requireNoError(t, err)
	if got := countVersions(); got != 2 {
		t.Fatalf("versions after Put + two intra-batch Deletes = %d, want 2 (1 Put + 1 Tombstone)", got)
	}

	// 3. 2PC mixed Put("p2") + Delete("live" already deleted) + Delete("never-2pc"):
	// commit + resolve must write only 1 version ("p2") and 0 redundant tombstones.
	txn := &cluster.TxnRef{
		Keyspace:           "default",
		StartTs:            10,
		PrimaryKey:         []byte("p2"),
		ClusterIncarnation: machine.target.ClusterIncarnation,
		CoordinatorId:      "test-coordinator",
	}
	preCmd, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target:      machine.target,
		Transaction: txn,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("live"), []byte("never-2pc"), []byte("p2")}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{
				{Key: []byte("p2"), Operation: &kv.Mutation_PutValue{PutValue: []byte("val2")}},
				{Key: []byte("live"), Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}},
				{Key: []byte("never-2pc"), Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}},
			},
		},
	})
	requireNoError(t, err)
	_, err = machine.Apply(4, preCmd)
	requireNoError(t, err)

	finCmd, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{
		Target:      machine.target,
		Transaction: txn,
		Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 15}},
	}, false)
	requireNoError(t, err)
	finOut, err := machine.Apply(5, finCmd)
	requireNoError(t, err)
	finResp, err := DecodeFinishPrimary(finOut)
	requireNoError(t, err)

	resCmd, err := ResolveCommand(&cluster.ResolveLocksRequest{
		Target:      machine.target,
		Transaction: txn,
		Keys:        [][]byte{[]byte("live"), []byte("never-2pc")},
	}, finResp.GetStatus())
	requireNoError(t, err)
	_, err = machine.Apply(6, resCmd)
	requireNoError(t, err)

	if got := countVersions(); got != 3 {
		t.Fatalf("versions after 2PC mixed Put + 2 redundant Deletes = %d, want 3", got)
	}
}
