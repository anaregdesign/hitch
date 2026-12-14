package mvcc

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func preparePair(t *testing.T, primary *Machine) (*Machine, *cluster.PrewriteRequest, *cluster.PrewriteRequest) {
	t.Helper()
	target := proto.CloneOf(primary.Target())
	target.ShardId++
	secondary := openPhaseTestMachine(t, target, &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", []byte("ca"))})
	messagesForTest(t, primary)
	messagesForTest(t, secondary)
	local, remote := put([]byte("c"), []byte("primary")), put([]byte("cz"), []byte("secondary"))
	txn := transaction(primary, "default", local.Key, 10)
	prepare := &cluster.PrewriteRequest{Transaction: txn, Target: target, PrimaryPutDigest: contract.PutDigest(local), WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{remote}}}
	command, err := PrewriteCommand(prepare)
	requireNoError(t, err)
	if command[1] != combinedPrewrite {
		t.Fatal("ordinary opcode for combined secondary")
	}
	resp, err := DecodePrewrite(applyHistoryTest(t, secondary, command))
	requireNoError(t, err)
	proof := resp.GetPrepared().GetReceipt()
	if !contract.CheckSecondaryReceipt(txn, local, proof) || secondary.AppliedIntents() != 1 {
		t.Fatalf("missing durable reservation: %v", resp)
	}
	final := &cluster.PrewriteRequest{Transaction: txn, Target: primary.Target(), WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{local}},
		Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{local.Key, remote.Key}, Combined: &cluster.CombinedDecision{CommitTs: 20, Receipt: proof}}}
	return secondary, prepare, final
}

func TestCombinedDecisionRecoversWithoutCoordinator(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "primary")
	p := openTestMachine(t, dir)
	s, prepare, final := preparePair(t, p)
	ref := final.Transaction
	raw, err := PrewriteCommand(final)
	requireNoError(t, err)
	if raw[1] != combinedPrewrite {
		t.Fatal("ordinary opcode for combined primary")
	}
	if err := decodePrewriteCommand(prewrite, raw[10:], new(cluster.PrewriteRequest)); !errors.Is(err, errCorrupt) {
		t.Fatalf("accepted mismatched opcode: %v", err)
	}
	// No primary prepared row. A read encountering the secondary must wait.
	key := prepare.WriteSet.Mutations[0].Key
	req := getRequest(s, "default", key)
	pin := pinTestRead(t, s, 2, 30, req)
	defer pin.Close()
	if _, err := pin.Get(ctx, req); !errors.Is(err, ErrPending) {
		t.Fatalf("provisional read: %v", err)
	}
	p.EnablePersistence()
	res, err := p.ApplyBatch([]BatchEntry{{Index: 1, Data: raw}, {Index: 2, Data: raw}})
	requireNoError(t, err)
	for _, out := range res {
		reply, err := DecodePrewrite(out)
		requireNoError(t, err)
		if reply.GetDecision().GetCommitted().GetCommitTs() != 20 || p.AppliedIntents() != 0 {
			t.Fatalf("missing terminal response: %v", reply)
		}
	}
	work, err := p.FindRecoveryWork(ctx, p.Target(), ref)
	requireNoError(t, err)
	if work == nil || len(work.Keys) != 1 || !bytes.Equal(work.Keys[0], key) {
		t.Fatalf("missing recovery manifest: %v", work)
	}
	requireNoError(t, p.Close())
	p = openTestMachine(t, dir)
	messagesForTest(t, p)
	status, err := p.TerminalPrimary(ctx, p.Target(), ref)
	requireNoError(t, err)
	if status.GetCommitted().GetCommitTs() != 20 {
		t.Fatalf("lost commit: %v", status)
	}
	rollback := &cluster.FinishPrimaryRequest{Target: p.Target(), Transaction: ref, Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}}}
	if got := finishTest(t, p, 3, rollback, false); !proto.Equal(got, status) {
		t.Fatalf("rollback overwrote decision: %v", got)
	}
	visible := WithPrimaryResolver(ctx, func(_ context.Context, tx *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		return p.TerminalPrimary(ctx, p.Target(), tx)
	})
	got, err := pin.Get(visible, req)
	requireNoError(t, err)
	want := Revision(ref.ClusterIncarnation, 20)
	if !bytes.Equal(got.GetResponse().GetRecord().GetRevision(), want) {
		t.Fatalf("late secondary was invisible: %v", got)
	}
	requireNoError(t, pin.Close())
	resolve, err := ResolveCommand(SingleResolveRequest(s.Target(), ref, work.Keys), status)
	requireNoError(t, err)
	for range 2 {
		applyHistoryTest(t, s, resolve)
	}
	for _, owner := range []struct {
		m  *Machine
		mu *kv.Mutation
	}{{p, final.WriteSet.Mutations[0]}, {s, prepare.WriteSet.Mutations[0]}} {
		r := getRequest(owner.m, "default", owner.mu.Key)
		point, err := owner.m.PinCurrentRead(ctx, r)
		requireNoError(t, err)
		reply, err := point.Get(ctx, r)
		requireNoError(t, err)
		requireNoError(t, point.Close())
		record := reply.GetResponse().GetRecord()
		if !bytes.Equal(record.GetRevision(), want) || !bytes.Equal(record.GetValue(), owner.mu.GetPutValue()) {
			t.Fatalf("wrong durable record: %v", record)
		}
		q, _ := queued(t, owner.m, owner.mu.Key)
		if len(q.Events) != 1 {
			t.Fatalf("CDC count %d", len(q.Events))
		}
	}
}

func TestCombinedDecisionRejectsLostRaces(t *testing.T) {
	for _, race := range []string{"expiry", "read fence", "newer put", "seal", "ordinary pending"} {
		t.Run(race, func(t *testing.T) {
			p := openTestMachine(t, t.TempDir())
			s, _, final := preparePair(t, p)
			ref := final.Transaction
			command, err := PrewriteCommand(final)
			requireNoError(t, err)
			switch race {
			case "expiry":
				expiry := &cluster.FinishPrimaryRequest{Target: p.Target(), Transaction: ref, Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED}}}
				if early := finishTest(t, p, 1, expiry, true); early.GetRolledBack() == nil {
					t.Fatal("orphan not aborted")
				}
			case "read fence":
				pin := pinTestRead(t, p, 1, 20, getRequest(p, "default", ref.PrimaryKey))
				requireNoError(t, pin.Close())
			case "newer put":
				applyTestPut(t, p, 1, "default", ref.PrimaryKey, []byte("other"), 15)
			case "seal":
				raw, err := PhaseSealCommand(p.Target(), ref.StartTs)
				requireNoError(t, err)
				applyHistoryTest(t, p, raw)
			case "ordinary pending":
				prepareTest(t, p, 1, ref, final.Primary.ParticipantKeys, final.WriteSet)
			}
			out, err := p.Apply(p.Applied()+1, command)
			requireNoError(t, err)
			res, err := DecodePrewrite(out)
			if race == "expiry" {
				requireNoError(t, err)
				if res.GetDecision().GetRolledBack() == nil {
					t.Fatalf("expiry lost: %v", res)
				}
				resolve, err := ResolveCommand(SingleResolveRequest(s.Target(), ref, final.Primary.ParticipantKeys[1:]), res.GetDecision())
				requireNoError(t, err)
				applyHistoryTest(t, s, resolve)
				if s.AppliedIntents() != 0 {
					t.Fatal("intent survived rollback")
				}
			} else if !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("unexpected result: %v %v", res, err)
			}
			if st, err := p.TerminalPrimary(t.Context(), p.Target(), ref); err != nil || st.GetCommitted() != nil {
				t.Fatalf("unexpected commit %v: %v", st, err)
			}
		})
	}
}

func TestCombinedDecisionBindsBothPuts(t *testing.T) {
	p := openTestMachine(t, t.TempDir())
	s, prepare, final := preparePair(t, p)
	prepare.PrimaryPutDigest[0] ^= 1
	raw, err := PrewriteCommand(prepare)
	requireNoError(t, err)
	out, err := s.Apply(s.Applied()+1, raw)
	requireNoError(t, err)
	if !errors.Is(CheckOutcome(out), ErrTxnConflict) {
		t.Fatal("changed primary reused a secondary reservation")
	}
	for _, edit := range []func(*cluster.PrewriteRequest){
		func(r *cluster.PrewriteRequest) { r.Primary.Combined.Receipt = nil },
		func(r *cluster.PrewriteRequest) { r.Primary.Combined.CommitTs = r.Transaction.StartTs },
		func(r *cluster.PrewriteRequest) { r.Primary.Combined.Receipt.MinCommitTs++ },
		func(r *cluster.PrewriteRequest) { r.Primary.Combined.Receipt.SecondaryPutDigest[0] ^= 1 },
		func(r *cluster.PrewriteRequest) {
			r.WriteSet.Mutations[0] = put(r.Transaction.PrimaryKey, []byte("substitute"))
		},
		func(r *cluster.PrewriteRequest) { r.Primary.ParticipantKeys[1] = []byte("wrong") },
		func(r *cluster.PrewriteRequest) {
			r.Primary.ParticipantKeys = append(r.Primary.ParticipantKeys, []byte("extra"))
		},
	} {
		bad := proto.CloneOf(final)
		edit(bad)
		if _, err := PrewriteCommand(bad); !errors.Is(err, ErrInvalid) {
			t.Fatalf("malformed decision accepted: %v", bad)
		}
	}
}
