package mvcc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/pb/contract"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestOperationFencesDelayedReplayAndLateRollbackAfterCollection(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "commit", true: "condition"}[fail], func(t *testing.T) {
			dir := t.TempDir()
			m := openTestMachine(t, dir)
			key := []byte("m")
			r := singlePut(m, "default", key, []byte("first"), 1)
			if fail {
				r.Request.Checks = []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}}}
			}
			issued := uint64(time.Now().UnixMilli())
			id, err := contract.NewOperationID(r.Request, r.Transaction.CoordinatorId, m.target.ClusterIncarnation, issued, 0)
			requireNoError(t, err)
			r.Request.OperationId = id
			r.Transaction.OperationId = id
			r.Transaction.AttemptId = id[32:48]
			cmd, err := ApplyCommand(r, 2)
			requireNoError(t, err)
			apply := func(c []byte, want error) []byte {
				t.Helper()
				out, e := m.Apply(m.Applied()+1, c)
				requireNoError(t, e)
				if got := CheckOutcome(out); !errors.Is(got, want) {
					t.Fatalf("apply = %v, want %v", got, want)
				}
				return out
			}
			first := apply(cmd, nil)
			resp, e := DecodeApply(first)
			requireNoError(t, e)
			if (resp.GetResponse().GetConditionFailed() != nil) != fail {
				t.Fatalf("unexpected result: %v", resp)
			}
			seal, e := PhaseSealCommand(m.Target(), 10)
			requireNoError(t, e)
			apply(seal, nil)
			sweep := func(now uint64, change bool) {
				t.Helper()
				page, e := m.planTerminalHistoryAt(t.Context(), 10, nil, now)
				requireNoError(t, e)
				if (len(page.Command) > 0) != change {
					t.Fatalf("sweep %d changed = %t, want %t", now, len(page.Command) > 0, change)
				}
				if change {
					apply(page.Command, nil)
				}
			}
			observed := issued + 2*receiptMillis
			sweep(observed, true)
			sweep(observed+receiptMillis-1, false)
			retry, e := ApplyCommand(r, 11)
			requireNoError(t, e)
			binary.BigEndian.PutUint64(retry[2:], observed+receiptMillis-1)
			if !bytes.Equal(first, apply(retry, nil)) {
				t.Fatal("terminal replay changed")
			}
			sweep(observed+receiptMillis, true)
			// A stale leader cannot reopen the admission window by replaying
			// the original command, even when its new commit timestamp is fresh.
			binary.BigEndian.PutUint64(retry[2:], issued)
			apply(retry, ErrOperationExpired)
			requireNoError(t, m.Close())
			m = openTestMachine(t, dir)
			apply(retry, ErrOperationExpired)
			req := &cluster.FinishPrimaryRequest{Target: m.Target(), Transaction: r.Transaction, Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}}}
			rollback, e := FinishPrimaryCommand(req, false)
			requireNoError(t, e)
			apply(rollback, ErrOperationExpired)
			sweep(observed+2*receiptMillis, false)
		})
	}
}

func TestUncertainClockCannotRetireReceipt(t *testing.T) {
	const expected = 1_000_000
	for _, delta := range []int64{-5001, -5000, 0, 5000, 5001} {
		now, err := retirementMillis(expected+delta, expected)
		if delta < -5000 || delta > 5000 {
			if now != 0 || !errors.Is(err, errClockUncertain) {
				t.Fatalf("unsafe drift %d returned %d %v", delta, now, err)
			}
		} else if err != nil || now != uint64(expected+delta) {
			t.Fatalf("bounded drift %d returned %d %v", delta, now, err)
		}
	}
}

func TestSavedTwoPhaseConflictReplaysFirstDecision(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		t.Run(map[bool]string{false: "unprepared", true: "pending"}[prepared], func(t *testing.T) {
			dir := t.TempDir()
			m := openTestMachine(t, dir)
			a, z := []byte("a"), []byte("z")
			txn := transaction(m, "default", a, 10)
			input := &kv.ApplyRequest{Keyspace: txn.Keyspace, Mutations: []*kv.Mutation{put(a, a), put(z, z)}}
			id, err := contract.NewOperationID(input, txn.CoordinatorId, txn.ClusterIncarnation, uint64(time.Now().UnixMilli()), txn.StartTs)
			requireNoError(t, err)
			txn.OperationId = id
			if prepared {
				prepareTest(t, m, 1, txn, [][]byte{a, z}, &cluster.TxnWriteSet{Mutations: input.Mutations[:1]})
			}
			rollback := &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR, TransactionConflict: true}
			req := &cluster.FinishPrimaryRequest{Target: m.Target(), Transaction: txn, Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: rollback}}
			assertConflict := func(status *cluster.PrimaryStatus) {
				t.Helper()
				if !status.GetRolledBack().GetTransactionConflict() || status.GetRolledBack().GetConditionFailed() != nil {
					t.Fatalf("expected the original conflict, got %v", status)
				}
			}
			assertConflict(finishTest(t, m, m.Applied()+1, req, false))
			rollback.TransactionConflict = false
			assertConflict(finishTest(t, m, m.Applied()+1, req, false))
			requireNoError(t, m.Close())
			m = openTestMachine(t, dir)
			status, err := m.TerminalPrimary(t.Context(), m.Target(), txn)
			requireNoError(t, err)
			assertConflict(status)
			rollback.ConditionFailed = &kv.ConditionFailed{}
			assertConflict(finishTest(t, m, m.Applied()+1, req, false))
		})
	}
}

func TestRejectInvalidConflictRollback(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	key := []byte("a")
	rollback := &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR, TransactionConflict: true}
	req := &cluster.FinishPrimaryRequest{Target: m.Target(), Transaction: transaction(m, "default", key, 10), Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: rollback}}
	rollback.ConditionFailed = &kv.ConditionFailed{}
	if _, err := FinishPrimaryCommand(req, false); !errors.Is(err, ErrInvalid) {
		t.Fatalf("conflict and condition failure: %v", err)
	}
	rollback.ConditionFailed = nil
	rollback.Mode = cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED
	if _, err := FinishPrimaryCommand(req, true); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expiry with conflict: %v", err)
	}
	rollback.Mode = cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR
	req.Transaction = singlePut(m, "default", key, key, 1).Transaction
	if _, err := FinishPrimaryCommand(req, false); !errors.Is(err, ErrInvalid) {
		t.Fatalf("one-phase rollback with conflict: %v", err)
	}
}

func TestExpiredFirstDispatchFencesSlowerLeader(t *testing.T) {
	for _, batched := range []bool{false, true} {
		for _, prewrite := range []bool{false, true} {
			name := map[bool]string{true: "batch", false: "single"}[batched] + "/" + map[bool]string{true: "primary", false: "onePhase"}[prewrite]
			t.Run(name, func(t *testing.T) {
				const issued = 1_000_000
				dir := t.TempDir()
				m := openTestMachine(t, dir)
				key := []byte("expired")
				req := singlePut(m, "default", key, []byte("must not appear"), 1)
				if prewrite {
					req.Transaction = transaction(m, "default", key, 1)
				}
				txn := req.Transaction
				id, err := contract.NewOperationID(req.Request, txn.CoordinatorId, m.target.ClusterIncarnation, issued, txn.StartTs)
				requireNoError(t, err)
				txn.OperationId = id
				req.Request.OperationId = id
				if !prewrite {
					txn.AttemptId = id[32:48]
				}
				entry := func(index, now uint64) BatchEntry {
					var cmd []byte
					var err error
					if prewrite {
						cmd, err = PrewriteCommand(&cluster.PrewriteRequest{
							Target: m.Target(), Transaction: txn,
							WriteSet: &cluster.TxnWriteSet{Mutations: req.Request.Mutations},
							Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{key, []byte("secondary")}},
						})
					} else {
						cmd, err = ApplyCommand(req, index+1)
					}
					requireNoError(t, err)
					binary.BigEndian.PutUint64(cmd[2:], now)
					return BatchEntry{Index: index, Data: cmd}
				}
				dispatch := func(entries ...BatchEntry) {
					t.Helper()
					var outcomes [][]byte
					if batched {
						m.EnablePersistence()
						outcomes, err = m.ApplyBatch(entries)
						requireNoError(t, err)
					} else {
						for _, entry := range entries {
							out, err := m.Apply(entry.Index, entry.Data)
							requireNoError(t, err)
							outcomes = append(outcomes, out)
						}
					}
					for i, out := range outcomes {
						if !errors.Is(CheckOutcome(out), ErrOperationExpired) {
							t.Fatalf("index %d outcome %v", entries[i].Index, CheckOutcome(out))
						}
					}
					if m.state.replayTime != issued+admissionMillis || m.state.intents != 0 || m.state.mutations != 0 {
						t.Fatalf("rejected command changed state or lost clock %+v", m.state)
					}
				}
				const deadline = issued + admissionMillis
				dispatch(entry(1, deadline), entry(2, deadline-1000))
				requireNoError(t, m.Close())
				m = openTestMachine(t, dir)
				dispatch(entry(3, deadline-1000))
			})
		}
	}
}
