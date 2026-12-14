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
