package node

import (
	"bytes"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestPillar5CrossShardCheckOnlyPrewritePreventsWriteSkewWithoutRevisionBump(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", false, "default:6d")
	f.balanceLeaders()

	keyA := []byte("a-doctor")
	keyZ := []byte("z-doctor")
	routeA := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", keyA))
	routeZ := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", keyZ))
	if routeA.Target.ShardId == routeZ.Target.ShardId {
		t.Fatalf("expected distinct shards for %q and %q, both on %d", keyA, keyZ, routeA.Target.ShardId)
	}

	revA := f.apply(routeA.Target.ShardId, f.onePhase(routeA.Target, keyA, []byte("on")))
	revZ := f.apply(routeZ.Target.ShardId, f.onePhase(routeZ.Target, keyZ, []byte("on")))

	alloc := func(minAfter uint64) uint64 {
		leader := f.leader(catalogGroupID)
		c := clusterv1connect.NewPlacementServiceClient(f.client(leader, f.writer), leader.origin)
		res, err := c.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{
			Count:      1,
			MinAfterTs: minAfter,
		}))
		if err != nil {
			t.Fatalf("AllocateTimestamp: %v", err)
		}
		return res.Msg.FirstTimestamp
	}

	txnClient := func(shardID uint64) (clusterv1connect.TransactionServiceClient, *cluster.ShardTarget) {
		ldr := f.leader(shardID)
		target := ldr.node.localReplica(shardID).shardState.Target()
		return clusterv1connect.NewTransactionServiceClient(f.client(ldr, f.writer), ldr.origin), target
	}

	// Run two concurrent cross-shard 2PC transactions simulating the classic on-call write skew:
	// T1 reads doctor-z="on" (check-only on Shard Z) and sets doctor-a="off" (mutation on Shard A).
	// T2 reads doctor-a="on" (check-only on Shard A) and sets doctor-z="off" (mutation on Shard Z).
	start1 := alloc(0)
	start2 := alloc(start1)

	runDoctorLeave := func(startTs uint64, mutateKey, checkKey, checkRev []byte, mutateShard, checkShard uint64) bool {
		pClient, pTarget := txnClient(mutateShard)
		sClient, sTarget := txnClient(checkShard)
		ref := &cluster.TxnRef{
			ClusterIncarnation: pTarget.ClusterIncarnation,
			Keyspace:           "default",
			PrimaryKey:         mutateKey,
			StartTs:            startTs,
			CoordinatorId:      "test-coordinator",
		}
		pRes, pErr := pClient.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
			Target:      pTarget,
			Transaction: ref,
			Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{mutateKey, checkKey}},
			WriteSet: &cluster.TxnWriteSet{
				Mutations: []*kv.Mutation{{Key: mutateKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("off")}}},
			},
		}))
		if pErr != nil || pRes.Msg.GetPrepared() == nil {
			_, _ = pClient.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
				Target: pTarget, Transaction: ref,
				Decision: &cluster.FinishPrimaryRequest_Rollback{
					Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR},
				},
			}))
			return false
		}
		sRes, sErr := sClient.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
			Target:      sTarget,
			Transaction: ref,
			WriteSet: &cluster.TxnWriteSet{
				Checks: []*cluster.IndexedCheck{{
					RequestIndex: 0,
					Check: &kv.Check{
						Key:       checkKey,
						Condition: &kv.Check_Revision{Revision: checkRev},
					},
				}},
			},
		}))
		if sErr != nil || sRes.Msg.GetPrepared() == nil {
			rb, rbErr := pClient.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
				Target: pTarget, Transaction: ref,
				Decision: &cluster.FinishPrimaryRequest_Rollback{
					Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR},
				},
			}))
			if rbErr == nil && rb.Msg.GetStatus() != nil {
				_, _ = pClient.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
					Target: pTarget,
					Entries: []*cluster.ResolveLocksEntry{{
						Transaction:         ref,
						Keys:                [][]byte{mutateKey},
						PushedPrimaryStatus: rb.Msg.GetStatus(),
					}},
				}))
			}
			return false
		}
		minCommit := max(pRes.Msg.GetPrepared().GetMinCommitTs(), sRes.Msg.GetPrepared().GetMinCommitTs())
		commitTs := alloc(minCommit - 1)
		fin, fErr := pClient.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
			Target:      pTarget,
			Transaction: ref,
			Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTs}},
		}))
		if fErr != nil || fin.Msg.GetStatus().GetCommitted() == nil {
			return false
		}
		status := fin.Msg.GetStatus()
		_, _ = pClient.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
			Target:  pTarget,
			Entries: []*cluster.ResolveLocksEntry{{Transaction: ref, Keys: [][]byte{mutateKey}, PushedPrimaryStatus: status}},
		}))
		_, _ = sClient.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
			Target:  sTarget,
			Entries: []*cluster.ResolveLocksEntry{{Transaction: ref, Keys: [][]byte{checkKey}, PushedPrimaryStatus: status}},
		}))
		return true
	}

	var wg sync.WaitGroup
	var ok1, ok2 atomic.Bool
	wg.Add(2)
	go func() {
		defer wg.Done()
		ok1.Store(runDoctorLeave(start1, keyA, keyZ, revZ, routeA.Target.ShardId, routeZ.Target.ShardId))
	}()
	go func() {
		defer wg.Done()
		ok2.Store(runDoctorLeave(start2, keyZ, keyA, revA, routeZ.Target.ShardId, routeA.Target.ShardId))
	}()
	wg.Wait()

	if ok1.Load() && ok2.Load() {
		t.Fatal("cross-shard write skew occurred: both doctors went off-call concurrently")
	}

	readKey := func(shardID uint64, key []byte) *kv.Record {
		ldr := f.leader(shardID)
		target := ldr.node.localReplica(shardID).shardState.Target()
		c := clusterv1connect.NewStoreKVServiceClient(f.client(ldr, f.writer), ldr.origin)
		res, err := c.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
			Target:  target,
			Request: &kv.GetRequest{Keyspace: "default", Key: key},
		}))
		if err != nil {
			t.Fatalf("Get(%s): %v", key, err)
		}
		return res.Msg.GetResponse().GetRecord()
	}

	recA := readKey(routeA.Target.ShardId, keyA)
	recZ := readKey(routeZ.Target.ShardId, keyZ)
	if string(recA.GetValue()) != "on" && string(recZ.GetValue()) != "on" {
		t.Fatalf("write skew invariant violated: doctor-a=%q, doctor-z=%q", recA.GetValue(), recZ.GetValue())
	}
	// Whichever doctor remained "on" must retain its exact initial revision (zero synthetic mutation)!
	if string(recA.GetValue()) == "on" && !bytes.Equal(recA.GetRevision(), revA) {
		t.Fatalf("check-only prewrite bumped doctor-a revision from %x to %x", revA, recA.GetRevision())
	}
	if string(recZ.GetValue()) == "on" && !bytes.Equal(recZ.GetRevision(), revZ) {
		t.Fatalf("check-only prewrite bumped doctor-z revision from %x to %x", revZ, recZ.GetRevision())
	}
}

func TestPillar5PrimaryPushedBatchResolveZeroPullRPCsAndGuardEnforcement(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", false, "default:6d")

	var primaryPulls atomic.Int64
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].cfg.ResolveTerminalIntentsOnRead = true
		f.stores[id].cfg.BatchTerminalResolution = true
		f.startWith(id, nil, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case clusterv1connect.TransactionServiceGetPrimaryStatusProcedure,
					clusterv1connect.TransactionServiceGetTerminalPrimaryStatusProcedure:
					primaryPulls.Add(1)
				}
				next.ServeHTTP(w, r)
			})
		})
	}

	routeP := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", []byte("a-pk")))
	routeS := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", []byte("z-sk")))
	pLeader := f.leader(routeP.Target.ShardId)
	sLeader := f.leader(routeS.Target.ShardId)
	pTarget := pLeader.node.localReplica(routeP.Target.ShardId).shardState.Target()
	sTarget := sLeader.node.localReplica(routeS.Target.ShardId).shardState.Target()

	pTxn := clusterv1connect.NewTransactionServiceClient(f.client(pLeader, f.writer), pLeader.origin)
	sTxn := clusterv1connect.NewTransactionServiceClient(f.client(sLeader, f.writer), sLeader.origin)
	sKV := clusterv1connect.NewStoreKVServiceClient(f.client(sLeader, f.writer), sLeader.origin)
	clock := clusterv1connect.NewPlacementServiceClient(f.client(f.leader(catalogGroupID), f.writer), f.leader(catalogGroupID).origin)

	alloc := func(minAfter uint64) uint64 {
		res, err := clock.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{
			Count:      1,
			MinAfterTs: minAfter,
		}))
		if err != nil {
			t.Fatal(err)
		}
		return res.Msg.FirstTimestamp
	}

	// Advance readFence on secondary shard so secondary prepared min_commit_ts > start_ts + 1.
	seedKey := []byte("z-seed")
	f.apply(routeS.Target.ShardId, f.onePhase(sTarget, seedKey, []byte("seed")))

	prepareAndCommit := func(pk, sk, val []byte) (*cluster.TxnRef, uint64, *cluster.PrimaryStatus) {
		startTs := alloc(0)
		// Advance secondary durable readFence above startTs via readWithFence so secondary prepared min_commit_ts > start_ts + 1!
		_ = alloc(startTs + 10)
		read := &cluster.GetRequest{Target: sTarget, Request: &kv.GetRequest{Keyspace: "default", Key: seedKey}}
		pin, err := sLeader.node.readWithFence(f.ctx, sLeader.node.localReplica(routeS.Target.ShardId), read, "get")
		if err != nil {
			t.Fatalf("advance secondary readFence: %v", err)
		}
		pin.Close()

		ref := &cluster.TxnRef{
			ClusterIncarnation: pTarget.ClusterIncarnation,
			Keyspace:           "default",
			PrimaryKey:         pk,
			StartTs:            startTs,
			CoordinatorId:      "test-coordinator",
		}
		pPrep, err := pTxn.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
			Target:      pTarget,
			Transaction: ref,
			Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pk, sk}},
			WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: pk, Operation: &kv.Mutation_PutValue{PutValue: val}}}},
		}))
		if err != nil {
			t.Fatal(err)
		}
		sPrep, err := sTxn.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
			Target:      sTarget,
			Transaction: ref,
			WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: sk, Operation: &kv.Mutation_PutValue{PutValue: val}}}},
		}))
		if err != nil {
			t.Fatal(err)
		}
		secMin := sPrep.Msg.GetPrepared().GetMinCommitTs()
		minCommit := max(pPrep.Msg.GetPrepared().GetMinCommitTs(), secMin)
		commitTs := alloc(minCommit)
		fin, err := pTxn.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
			Target:      pTarget,
			Transaction: ref,
			Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTs}},
		}))
		if err != nil {
			t.Fatal(err)
		}
		return ref, secMin, fin.Msg.GetStatus()
	}

	ref1, secMin1, status1 := prepareAndCommit([]byte("a-pk-1"), []byte("z-sk-1"), []byte("val-1"))
	ref2, _, status2 := prepareAndCommit([]byte("a-pk-2"), []byte("z-sk-2"), []byte("val-2"))

	// Guard 1: Pushed commit_ts <= start_ts must fail immediately with CodeInvalidArgument.
	_, err := sTxn.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
		Target: sTarget,
		Entries: []*cluster.ResolveLocksEntry{{
			Transaction: ref1,
			Keys:        [][]byte{[]byte("z-sk-1")},
			PushedPrimaryStatus: &cluster.PrimaryStatus{
				State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: ref1.StartTs}},
			},
		}},
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("pushed commit_ts <= start_ts returned %v, want CodeInvalidArgument", err)
	}

	// Guard 2: Forged pushed commit_ts in (start_ts, secondary_min_commit_ts) must fail with CodeAborted.
	if secMin1 <= ref1.StartTs+1 {
		t.Fatalf("expected secondary min_commit_ts (%d) > start_ts+1 (%d)", secMin1, ref1.StartTs+1)
	}
	_, err = sTxn.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
		Target: sTarget,
		Entries: []*cluster.ResolveLocksEntry{{
			Transaction: ref1,
			Keys:        [][]byte{[]byte("z-sk-1")},
			PushedPrimaryStatus: &cluster.PrimaryStatus{
				State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: secMin1 - 1}},
			},
		}},
	}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("pushed commit_ts < min_commit_ts returned %v, want CodeAborted", err)
	}

	// Reset pull counter and resolve both transactions in a single batched ResolveLocks RPC with pushed statuses.
	primaryPulls.Store(0)
	_, err = sTxn.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
		Target: sTarget,
		Entries: []*cluster.ResolveLocksEntry{
			{Transaction: ref1, Keys: [][]byte{[]byte("z-sk-1")}, PushedPrimaryStatus: status1},
			{Transaction: ref2, Keys: [][]byte{[]byte("z-sk-2")}, PushedPrimaryStatus: status2},
		},
	}))
	if err != nil {
		t.Fatalf("batched Primary-pushed ResolveLocks failed: %v", err)
	}
	if pulls := primaryPulls.Load(); pulls != 0 {
		t.Fatalf("batched Primary-pushed ResolveLocks issued %d primary status pull RPCs, want 0", pulls)
	}
	for _, tc := range []struct {
		key    []byte
		val    []byte
		commit uint64
	}{
		{[]byte("z-sk-1"), []byte("val-1"), status1.GetCommitted().GetCommitTs()},
		{[]byte("z-sk-2"), []byte("val-2"), status2.GetCommitted().GetCommitTs()},
	} {
		got, err := sKV.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
			Target:  sTarget,
			Request: &kv.GetRequest{Keyspace: "default", Key: tc.key},
		}))
		if err != nil {
			t.Fatal(err)
		}
		want := &kv.Record{
			Key:      tc.key,
			Value:    tc.val,
			Revision: mvcc.Revision(sTarget.ClusterIncarnation, tc.commit),
		}
		if !proto.Equal(got.Msg.GetResponse().GetRecord(), want) {
			t.Fatalf("secondary record mismatch: got %v, want %v", got.Msg.GetResponse().GetRecord(), want)
		}
	}

	// Fallback check: simulate coordinator crash after FinishPrimary (no pushed status); read resolves via GetTerminalPrimaryStatus pull!
	ref3, _, status3 := prepareAndCommit([]byte("a-pk-3"), []byte("z-sk-3"), []byte("val-3"))
	_ = ref3
	primaryPulls.Store(0)
	got3, err := sKV.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
		Target:  sTarget,
		Request: &kv.GetRequest{Keyspace: "default", Key: []byte("z-sk-3")},
	}))
	if err != nil {
		t.Fatalf("crash-recovery read resolution failed: %v", err)
	}
	want3 := &kv.Record{
		Key:      []byte("z-sk-3"),
		Value:    []byte("val-3"),
		Revision: mvcc.Revision(sTarget.ClusterIncarnation, status3.GetCommitted().GetCommitTs()),
	}
	if !proto.Equal(got3.Msg.GetResponse().GetRecord(), want3) {
		t.Fatalf("crash-recovery read returned %v, want %v", got3.Msg.GetResponse().GetRecord(), want3)
	}
}
