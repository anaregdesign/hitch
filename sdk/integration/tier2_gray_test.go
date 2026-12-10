package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

const tierGrayFailoverBudget = 4 * time.Second

func TestTier2GrayFailure(t *testing.T) {
	tierRun(t, "gate2-gray-failure", func(ctx context.Context, t *testing.T, dir string, evidence map[string]any) {
		f := newTierFixture(ctx, t, dir, true, false, false, true)
		key := []byte{0x10, 'g'}
		put(t, ctx, f.direct, key, key)
		_, route := f.placement(ctx, key)
		old := f.leader(ctx, route, key, 0)
		base, err := f.rawGet(ctx, old, route, key)
		if err != nil || len(base.GetRecord().GetRevision()) == 0 {
			t.Fatalf("old leader before partition: %v, %v", base, err)
		}
		guard := &kv.Check{Key: key, Condition: &kv.Check_Revision{Revision: base.Record.Revision}}
		minority, majority := []byte("minority"), []byte("majority")
		oldReceipt := []byte{0x10, 'g', 'm'}
		attemptID := make([]byte, 16)
		if _, err := rand.Read(attemptID); err != nil {
			t.Fatal(err)
		}
		ref := &cluster.TxnRef{Keyspace: sdk.DefaultKeyspace, PrimaryKey: key, AttemptId: attemptID,
			ClusterIncarnation: route.Target.ClusterIncarnation, CoordinatorId: "test-coordinator"}
		proposal := &cluster.ApplyRequest{Target: route.Target, Transaction: ref,
			Request: &kv.ApplyRequest{Keyspace: sdk.DefaultKeyspace, Checks: []*kv.Check{guard},
				Mutations: []*kv.Mutation{tierMutation(key, minority), tierMutation(oldReceipt, minority)}}}

		cut := &tierLinkFault{store: old, outOnly: true}
		start := time.Now()
		f.links.Store(cut)
		defer f.links.Store(nil)
		type rpc struct {
			reply   *cluster.ApplyResponse
			err     error
			elapsed time.Duration
		}
		oldCall := make(chan rpc, 1)
		go func() {
			hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			begin := time.Now()
			oldKV := clusterv1connect.NewStoreKVServiceClient(f.coord, f.storeOrigin(old))
			reply, err := oldKV.Apply(hop, connect.NewRequest(proposal))
			var msg *cluster.ApplyResponse
			if err == nil {
				msg = reply.Msg
			}
			oldCall <- rpc{msg, err, time.Since(begin)}
		}()
		majorityCtx, finishMajority := context.WithDeadline(ctx, start.Add(tierGrayFailoverBudget))
		defer finishMajority()
		newLeader := f.leader(majorityCtx, route, key, old)
		// A readable shard is insufficient for SDK Apply, which also needs
		// a quorum-backed Catalog timestamp before sending the write.
		catalogAfter, _ := f.lookupPlacement(majorityCtx, key, false)
		failover := time.Since(start)
		oldResult := <-oldCall
		write, err := f.direct.Apply(majorityCtx, &kv.ApplyRequest{Checks: []*kv.Check{guard},
			Mutations: []*kv.Mutation{tierMutation(key, majority)}})
		majorityElapsed := time.Since(start)
		finishMajority()
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		_, oldReadErr := f.rawGet(hop, old, route, key)
		cancel()
		evidence["asymmetric_partition"] = map[string]any{
			"old_leader": old, "new_leader": newLeader, "catalog_store": catalogAfter, "failover_ms": failover.Milliseconds(),
			"majority_elapsed_ms": majorityElapsed.Milliseconds(),
			"outbound_dropped":    cut.out.Load(), "inbound_left_open": cut.in.Load(),
			"old_apply_ms": oldResult.elapsed.Milliseconds(), "old_apply_code": connect.CodeOf(oldResult.err).String(),
			"old_read_code_after_failover": connect.CodeOf(oldReadErr).String(), "majority_ack": write.GetApplied() != nil,
		}
		if cut.out.Load() == 0 || cut.in.Load() == 0 || oldResult.reply.GetResponse().GetApplied() != nil ||
			oldResult.elapsed > 750*time.Millisecond || majorityElapsed > tierGrayFailoverBudget || oldReadErr == nil ||
			err != nil || write.GetApplied() == nil {
			t.Errorf("invalid asymmetric failover: minority result %v/%v, old read %v, majority result %v/%v",
				oldResult.reply, oldResult.err, oldReadErr, write, err)
		}
		f.links.Store(nil)
		f.waitStoreReady(ctx, f.stores[old])
		got, err := f.gateway.Get(ctx, &kv.GetRequest{Key: key})
		receipt, receiptErr := f.direct.Get(ctx, &kv.GetRequest{Key: oldReceipt})
		if err != nil || receiptErr != nil || !bytes.Equal(got.GetRecord().GetValue(), majority) ||
			!bytes.Equal(got.GetRecord().GetRevision(), write.GetApplied().GetRevision()) || receipt.GetRecord() != nil {
			t.Fatalf("minority write or lost majority ACK: majority %v/%v minority receipt %v/%v", got, err, receipt, receiptErr)
		}

		leader := f.leader(ctx, route, key, 0)
		follower := leader%3 + 1
		slow := &tierLinkFault{store: follower, peer: leader, delay: 250 * time.Millisecond}
		f.links.Store(slow)
		var attempts []tierAttempt
		for i := range 12 {
			entry := f.pair("slow-follower", i, i%2 == 0)
			kind := "1pc"
			if i%2 == 0 {
				kind = "2pc"
			}
			attempts = append(attempts, tierAttemptOne(ctx, start, f.gateway, "Gateway", kind, nil, &entry, entry.request()))
			tierSleep(ctx, 70*time.Millisecond)
		}
		f.links.Store(nil)
		s := tierCountsFor(len(attempts), attempts)
		progress := make(map[string]int)
		for _, a := range attempts {
			if a.Outcome == "ACK" {
				progress[a.Operation]++
			}
		}
		evidence["delayed_follower"] = map[string]any{"store": follower, "delay_ms": slow.delay.Milliseconds(),
			"delayed_raft_rpcs": slow.delayed.Load(), "counts": s, "acks_by_protocol": progress}
		if slow.delayed.Load() == 0 || progress["1pc"] == 0 || progress["2pc"] == 0 || s.MaxMS > 2250 ||
			s.Outcomes["unexpected"] != 0 {
			t.Errorf("slow follower caused no observable delay or prevented bounded progress: %+v", s)
		}

		leader = f.leader(ctx, route, key, 0)
		p := f.stores[leader]
		wal := filepath.Join(f.dir, p.name, "raft-store-wal")
		if info, err := os.Stat(wal); err != nil || !info.IsDir() {
			wal = filepath.Join(f.dir, p.name, fmt.Sprintf("raft-%d", route.Target.ShardId), "log")
		}
		if info, err := os.Stat(wal); err != nil || !info.IsDir() {
			t.Fatalf("selected Raft journal not present: %v", err)
		}
		if resolved, err := filepath.EvalSymlinks(wal); err == nil {
			wal = resolved
		}
		arm := f.walArm(leader)
		if err := os.WriteFile(arm, []byte(wal), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.Remove(arm); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Error(err)
			}
		})
		writes := make([]tierAttempt, 18)
		var load sync.WaitGroup
		for i := range writes {
			load.Go(func() {
				tierSleep(ctx, time.Duration(i)*120*time.Millisecond)
				entry := f.pair("wal-stall", i, i%3 == 0)
				kind := "1pc"
				if i%3 == 0 {
					kind = "2pc"
				}
				writes[i] = tierAttemptOne(ctx, start, f.direct, "Direct", kind, nil, &entry, entry.request())
			})
		}
		load.Wait()
		if err := os.Remove(arm); err != nil {
			t.Fatal(err)
		}
		newLeader = f.leader(ctx, route, key, 0)
		waitGet(t, ctx, f.gateway, key)
		raw, err := os.ReadFile(p.log)
		if err != nil {
			t.Fatal(err)
		}
		var stalls []int
		for _, match := range regexp.MustCompile(`tier2 raft journal data\.sync stall end ms=(\d+)`).FindAllSubmatch(raw, -1) {
			ms, err := strconv.Atoi(string(match[1]))
			if err != nil {
				t.Fatal(err)
			}
			stalls = append(stalls, ms)
		}
		s = tierCountsFor(len(writes), writes)
		evidence["wal_stall"] = map[string]any{"stalled_leader": leader, "serving_leader_after": newLeader, "fsync_stalls_ms": stalls, "counts": s}
		if len(stalls) == 0 || s.MaxMS > 2250 || s.Outcomes["unexpected"] != 0 {
			t.Errorf("WAL stall was not observed or caused an unbounded/unexpected result: %v, %+v", stalls, s)
		}
		for _, ms := range stalls {
			if ms < 200 || ms > 500 {
				t.Errorf("WAL stall outside the 200-500 ms injection envelope: %d ms", ms)
			}
		}
		attempts = append(attempts, writes...)
		for i, space := range []kvKeyspace{f.direct, f.gateway} {
			entry := f.pair("after-wal-stall", i, true)
			a := tierAttemptOne(ctx, start, space, "recovered", "2pc", nil, &entry, entry.request())
			attempts = append(attempts, a)
			if a.Outcome != "ACK" {
				t.Errorf("2PC did not resume after WAL delay on client path %d: %+v", i, a)
			}
		}
		lost, partial, unresolved := f.verifyPairs(ctx, attempts)
		evidence["lost_ack_reads"], evidence["partial_pair_reads"], evidence["unresolved"] = lost, partial, unresolved
		evidence["attempts"] = attempts
	})
}

func (f *tierFixture) allocateRef(ctx context.Context, catalog uint64, route *cluster.ShardRoute, key []byte) *cluster.TxnRef {
	f.t.Helper()
	client := clusterv1connect.NewPlacementServiceClient(f.coord, f.storeOrigin(catalog))
	reply, err := client.AllocateTimestamp(ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	if err != nil || reply.Msg.GetFirstTimestamp() == 0 {
		f.t.Fatalf("fixture timestamp allocation: %v, %v", reply, err)
	}
	return &cluster.TxnRef{Keyspace: sdk.DefaultKeyspace, PrimaryKey: key, StartTs: reply.Msg.GetFirstTimestamp(),
		ClusterIncarnation: route.Target.ClusterIncarnation, CoordinatorId: "test-coordinator"}
}
