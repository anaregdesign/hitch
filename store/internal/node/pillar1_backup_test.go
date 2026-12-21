package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func pillar1Seeds(f *qualificationCluster) map[uint64]string {
	seeds := make(map[uint64]string, 3)
	for id := uint64(1); id <= 3; id++ {
		seeds[id] = f.stores[id].origin
	}
	return seeds
}

func pillar1RestoreAndVerify(t *testing.T, cut *backup.Manifest, destination string, sourceIncarnation []byte) *qualificationCluster {
	t.Helper()
	restored := newQualificationCluster(t, "off", false, "")
	for _, p := range restored.stores[1:4] {
		p.cfg.RestoreBackupDir = destination
		restored.start(p.ID)
	}
	cat := restored.leader(catalogGroupID)
	live, err := backup.VerifyLive(restored.ctx, *cut, cat.cfg.Incarnation, cat.cfg.SeedStores,
		func(context.Context) (backup.LiveLayout, error) {
			var out backup.LiveLayout
			restored.call(restored.leader(catalogGroupID), restored.operator, "GET", backup.InspectionLayoutPath, nil, &out, 200)
			return out, nil
		},
		func(_ context.Context, route *cluster.ShardRoute) (mvcc.LogicalDigest, error) {
			var out mvcc.LogicalDigest
			restored.call(restored.leader(route.Target.ShardId), restored.operator, "POST", backup.InspectionDigestPath,
				backup.DigestRequest{Target: route.Target, Range: route.Range}, &out, 200)
			return out, nil
		})
	if err != nil {
		t.Fatalf("VerifyLive on restored cluster: %v", err)
	}
	if bytes.Equal(live.Incarnation, sourceIncarnation) {
		t.Fatal("restored cluster reused the source incarnation")
	}
	return restored
}

func pillar1Get(t *testing.T, f *qualificationCluster, keyspace string, key []byte) *kv.Record {
	t.Helper()
	cat := f.leader(catalogGroupID)
	route := cat.node.catalog.Lookup(mvcc.PhysicalPosition(keyspace, key))
	if route == nil {
		t.Fatalf("no route for %s:%x", keyspace, key)
	}
	leader := f.leader(route.Target.ShardId)
	api := clusterv1connect.NewStoreKVServiceClient(f.client(leader, f.writer), leader.origin)
	resp, err := api.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
		Target:  route.Target,
		Request: &kv.GetRequest{Keyspace: keyspace, Key: key},
	}))
	if err != nil {
		t.Fatalf("Get(%s:%x): %v", keyspace, key, err)
	}
	return resp.Msg.GetResponse().GetRecord()
}

func TestPillar1OnlineBackupConcurrentWritesAndFreshRestore(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", true, "default:80")
	f.balanceLeaders()
	incarnation := bytes.Clone(f.stores[1].node.cfg.Incarnation)

	// Warm the Catalog timestamp window and populate multiple keyspaces and shards.
	expectedPreCut := make(map[string][]byte)
	for i := range 24 {
		ks := "default"
		if i%3 == 1 {
			ks = "accounts"
		}
		var key []byte
		if i%2 == 0 {
			key = []byte{0x10, byte(i)}
		} else {
			key = []byte{0xa0, byte(i)}
		}
		val := []byte(fmt.Sprintf("pre-cut-val-%02d", i))
		if i == 0 {
			val = []byte{} // Verify empty value preservation.
		}
		route := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition(ks, key))
		req := f.onePhase(route.Target, key, val)
		req.Request.Keyspace = ks
		req.Transaction.Keyspace = ks
		f.apply(route.Target.ShardId, req)
		expectedPreCut[fmt.Sprintf("%s|%x", ks, key)] = val
	}

	// Continuously execute concurrent 1PC and cross-shard 2PC writes throughout online backup.
	type liveCommit struct {
		key      []byte
		val      []byte
		commitTs uint64
	}
	var (
		mu          sync.Mutex
		liveCommits []liveCommit
		stopWriters = make(chan struct{})
		writersWG   sync.WaitGroup
	)
	allocTS := func(minAfter uint64) uint64 {
		cat := f.leader(catalogGroupID)
		pl := clusterv1connect.NewPlacementServiceClient(f.client(cat, f.writer), cat.origin)
		res, err := pl.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{Count: 1, MinAfterTs: minAfter}))
		if err != nil {
			t.Errorf("AllocateTimestamp: %v", err)
			return 0
		}
		return res.Msg.GetFirstTimestamp()
	}

	writersWG.Add(2)
	go func() {
		defer writersWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stopWriters:
				return
			default:
			}
			key := []byte(fmt.Sprintf("live-1pc-%04d", i))
			val := []byte(fmt.Sprintf("v-%04d", i))
			route := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", key))
			rev := f.apply(route.Target.ShardId, f.onePhase(route.Target, key, val))
			ts := binary.BigEndian.Uint64(rev[16:])
			mu.Lock()
			liveCommits = append(liveCommits, liveCommit{key: key, val: val, commitTs: ts})
			mu.Unlock()
			time.Sleep(2 * time.Millisecond)
		}
	}()
	go func() {
		defer writersWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stopWriters:
				return
			default:
			}
			pKey := []byte{0x20, '2', byte(i >> 8), byte(i)}
			sKey := []byte{0xb0, '2', byte(i >> 8), byte(i)}
			val := []byte(fmt.Sprintf("2pc-%04d", i))
			startTs := allocTS(0)
			if startTs == 0 {
				return
			}
			ref := &cluster.TxnRef{
				ClusterIncarnation: incarnation,
				Keyspace:           "default",
				PrimaryKey:         pKey,
				StartTs:            startTs,
				CoordinatorId:      "test-coordinator",
			}
			pRoute := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", pKey))
			sRoute := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", sKey))
			pLeader := f.leader(pRoute.Target.ShardId)
			sLeader := f.leader(sRoute.Target.ShardId)
			pTxn := clusterv1connect.NewTransactionServiceClient(f.client(pLeader, f.writer), pLeader.origin)
			sTxn := clusterv1connect.NewTransactionServiceClient(f.client(sLeader, f.writer), sLeader.origin)

			pw1, err := pTxn.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
				Target:      pRoute.Target,
				Transaction: ref,
				Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pKey, sKey}},
				WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: pKey, Operation: &kv.Mutation_PutValue{PutValue: val}}}},
			}))
			if err != nil || pw1.Msg.GetPrepared() == nil {
				t.Errorf("concurrent 2PC primary prewrite: %v, %v", pw1, err)
				return
			}
			pw2, err := sTxn.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
				Target:      sRoute.Target,
				Transaction: ref,
				WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: sKey, Operation: &kv.Mutation_PutValue{PutValue: val}}}},
			}))
			if err != nil || pw2.Msg.GetPrepared() == nil {
				t.Errorf("concurrent 2PC secondary prewrite: %v, %v", pw2, err)
				return
			}
			minCommit := max(pw1.Msg.GetPrepared().GetMinCommitTs(), pw2.Msg.GetPrepared().GetMinCommitTs())
			commitTs := allocTS(max(startTs, minCommit-1))
			fp, err := pTxn.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
				Target:      pRoute.Target,
				Transaction: ref,
				Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTs}},
			}))
			if err != nil || fp.Msg.GetStatus().GetCommitted() == nil {
				t.Errorf("concurrent 2PC FinishPrimary: %v, %v", fp, err)
				return
			}
			_, _ = sTxn.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
				Target: sRoute.Target,
				Entries: []*cluster.ResolveLocksEntry{{
					Transaction:         ref,
					Keys:                [][]byte{sKey},
					PushedPrimaryStatus: fp.Msg.GetStatus(),
				}},
			}))
			mu.Lock()
			liveCommits = append(liveCommits,
				liveCommit{key: pKey, val: val, commitTs: commitTs},
				liveCommit{key: sKey, val: val, commitTs: commitTs},
			)
			mu.Unlock()
			time.Sleep(3 * time.Millisecond)
		}
	}()

	dest := filepath.Join(t.TempDir(), "online-concurrent-cut")
	cut, err := backup.CaptureOnline(f.ctx, backup.OnlineConfig{
		Seeds:         pillar1Seeds(f),
		Incarnation:   incarnation,
		Credentials:   f.operator,
		Destination:   dest,
		CutID:         "pillar1-concurrent",
		MaxChunkBytes: 512,
	})
	if err != nil {
		close(stopWriters)
		writersWG.Wait()
		t.Fatalf("CaptureOnline under concurrent writes: %v", err)
	}
	// Let writers commit additional post-cut records before stopping.
	time.Sleep(25 * time.Millisecond)
	close(stopWriters)
	writersWG.Wait()

	// Verify active backup pin was released cleanly.
	cat := f.leader(catalogGroupID)
	bAdmin := clusterv1connect.NewBackupAdminServiceClient(f.client(cat, f.operator), cat.origin)
	pinState, err := bAdmin.GetOnlineBackup(f.ctx, connect.NewRequest(&cluster.GetOnlineBackupRequest{}))
	if err != nil || len(pinState.Msg.GetActivePins()) != 0 || pinState.Msg.GetMinActiveBackupTs() != 0 {
		t.Fatalf("expected zero active pins after CaptureOnline, got %v (err=%v)", pinState, err)
	}

	restored := pillar1RestoreAndVerify(t, cut, dest, incarnation)
	for composite, wantVal := range expectedPreCut {
		var ks, hexKey string
		_, _ = fmt.Sscanf(composite, "%s", &ks)
		parts := bytes.SplitN([]byte(composite), []byte("|"), 2)
		ks = string(parts[0])
		key := make([]byte, len(parts[1])/2)
		_, _ = fmt.Sscanf(string(parts[1]), "%x", &key)
		_ = hexKey
		rec := pillar1Get(t, restored, ks, key)
		if rec == nil || !bytes.Equal(rec.GetValue(), wantVal) {
			t.Fatalf("restored pre-cut %s:%x = %v, want %q", ks, key, rec, wantVal)
		}
	}

	var preCutCount, postCutCount int
	for _, lc := range liveCommits {
		rec := pillar1Get(t, restored, "default", lc.key)
		if lc.commitTs <= cut.Timestamp {
			preCutCount++
			if rec == nil || !bytes.Equal(rec.GetValue(), lc.val) {
				t.Fatalf("live write committed at %d <= backup_ts %d missing in restore: %v", lc.commitTs, cut.Timestamp, rec)
			}
		} else {
			postCutCount++
			if rec != nil {
				t.Fatalf("live write committed at %d > backup_ts %d leaked into restore: %v", lc.commitTs, cut.Timestamp, rec)
			}
		}
	}
	if postCutCount == 0 {
		t.Fatal("expected post-cut concurrent commits to exercise non-blocking cut isolation")
	}
	t.Logf("verified online backup at backup_ts=%d with %d pre-cut and %d post-cut live commits", cut.Timestamp, preCutCount, postCutCount)
}

func TestPillar1OnlineBackupSelectivePreCut2PCResolution(t *testing.T) {
	ensureTestPKI(t)
	// Disable background recovery so unresolved secondary intents remain in place for ExportBackupRange.
	f := openQualificationCluster(t, "off", false, "default:80")
	f.balanceLeaders()
	incarnation := bytes.Clone(f.stores[1].node.cfg.Incarnation)

	allocTS := func(minAfter uint64) uint64 {
		cat := f.leader(catalogGroupID)
		pl := clusterv1connect.NewPlacementServiceClient(f.client(cat, f.writer), cat.origin)
		res, err := pl.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{Count: 1, MinAfterTs: minAfter}))
		if err != nil {
			t.Fatal(err)
		}
		return res.Msg.GetFirstTimestamp()
	}

	pRoute := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", []byte{0x10}))
	sRoute := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", []byte{0x90}))
	pLeader := f.leader(pRoute.Target.ShardId)
	sLeader := f.leader(sRoute.Target.ShardId)
	pTxn := clusterv1connect.NewTransactionServiceClient(f.client(pLeader, f.writer), pLeader.origin)
	sTxn := clusterv1connect.NewTransactionServiceClient(f.client(sLeader, f.writer), sLeader.origin)

	prewritePair := func(pKey, sKey, val []byte, startTs uint64) *cluster.TxnRef {
		ref := &cluster.TxnRef{
			ClusterIncarnation: incarnation,
			Keyspace:           "default",
			PrimaryKey:         pKey,
			StartTs:            startTs,
			CoordinatorId:      "test-coordinator",
		}
		if pw, err := pTxn.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
			Target:      pRoute.Target,
			Transaction: ref,
			Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pKey, sKey}},
			WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: pKey, Operation: &kv.Mutation_PutValue{PutValue: val}}}},
		})); err != nil || pw.Msg.GetPrepared() == nil {
			t.Fatalf("primary prewrite %x: %v, %v", pKey, pw, err)
		}
		if pw, err := sTxn.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
			Target:      sRoute.Target,
			Transaction: ref,
			WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: sKey, Operation: &kv.Mutation_PutValue{PutValue: val}}}},
		})); err != nil || pw.Msg.GetPrepared() == nil {
			t.Fatalf("secondary prewrite %x: %v, %v", sKey, pw, err)
		}
		return ref
	}

	// Txn A: committed BEFORE backup_ts, secondary intent left unresolved!
	refA := prewritePair([]byte{0x10, 'A'}, []byte{0x90, 'A'}, []byte("committed-before-cut"), allocTS(0))
	commitA := allocTS(refA.StartTs)
	if fp, err := pTxn.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target:      pRoute.Target,
		Transaction: refA,
		Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitA}},
	})); err != nil || fp.Msg.GetStatus().GetCommitted() == nil {
		t.Fatalf("FinishPrimary A: %v, %v", fp, err)
	}

	// Txn B: prewritten BEFORE backup_ts, committed AFTER backup_ts (secondary intent left unresolved!).
	refB := prewritePair([]byte{0x10, 'B'}, []byte{0x90, 'B'}, []byte("committed-after-cut"), allocTS(0))

	// Txn C: prewritten BEFORE backup_ts with an elapsed primary lease so ExportBackupRange expires and rolls it back.
	refC := prewritePair([]byte{0x10, 'C'}, []byte{0x90, 'C'}, []byte("abandoned-before-cut"), allocTS(0))
	pRep := pLeader.node.localReplica(pRoute.Target.ShardId)
	pTerm, err := pRep.raft.QuorumLeaderTerm(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	pLeader.node.txnRecovery.mu.Lock()
	if pLeader.node.txnRecovery.observed == nil {
		pLeader.node.txnRecovery.observed = make(map[leaseKey]leaseObservation)
	}
	pLeader.node.txnRecovery.observed[leaseKey{replica: pRep, startTs: refC.StartTs}] = leaseObservation{
		term:       pTerm,
		rangeEpoch: pRoute.Target.RangeEpoch,
		expiresAt:  time.Now().Add(-time.Millisecond),
	}
	pLeader.node.txnRecovery.mu.Unlock()

	// Begin online backup to fix backup_ts!
	backupID := bytes.Repeat([]byte{0x77}, 16)
	cat := f.leader(catalogGroupID)
	bAdmin := clusterv1connect.NewBackupAdminServiceClient(f.client(cat, f.operator), cat.origin)
	beginResp, err := bAdmin.BeginOnlineBackup(f.ctx, connect.NewRequest(&cluster.BeginOnlineBackupRequest{
		ClusterIncarnation: incarnation,
		BackupId:           backupID,
		TtlMs:              60000,
	}))
	if err != nil {
		t.Fatalf("BeginOnlineBackup: %v", err)
	}
	backupTs := beginResp.Msg.GetPin().GetBackupTs()

	// Commit Txn B at commitB > backupTs!
	commitB := allocTS(max(refB.StartTs, backupTs))
	if commitB <= backupTs {
		t.Fatalf("expected commitB %d > backupTs %d", commitB, backupTs)
	}
	if fp, err := pTxn.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target:      pRoute.Target,
		Transaction: refB,
		Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitB}},
	})); err != nil || fp.Msg.GetStatus().GetCommitted() == nil {
		t.Fatalf("FinishPrimary B: %v, %v", fp, err)
	}

	// Txn D: prewritten AFTER backup_ts with an active lease — must NOT block or be aborted by backup!
	startD := allocTS(backupTs)
	refD := prewritePair([]byte{0x10, 'D'}, []byte{0x90, 'D'}, []byte("in-flight-after-cut"), startD)

	// CaptureOnline with the same BackupID idempotently reuses backupTs and exports the entire cluster!
	dest := filepath.Join(t.TempDir(), "selective-2pc-cut")
	cut, err := backup.CaptureOnline(f.ctx, backup.OnlineConfig{
		Seeds:       pillar1Seeds(f),
		Incarnation: incarnation,
		Credentials: f.operator,
		Destination: dest,
		CutID:       "pillar1-2pc-selective",
		BackupID:    backupID,
	})
	if err != nil {
		t.Fatalf("CaptureOnline: %v", err)
	}
	if cut.Timestamp != backupTs {
		t.Fatalf("idempotent BackupID changed timestamp: %d != %d", cut.Timestamp, backupTs)
	}

	// Verify Txn D (start_ts > backup_ts) is STILL pending and untouched!
	stD, err := pTxn.GetPrimaryStatus(f.ctx, connect.NewRequest(&cluster.GetPrimaryStatusRequest{
		Target:      pRoute.Target,
		Transaction: refD,
	}))
	if err != nil || stD.Msg.GetStatus().GetPending() == nil {
		t.Fatalf("Txn D (start_ts > backup_ts) should remain PENDING, got %v (err=%v)", stD, err)
	}
	// Verify Txn C (abandoned pre-cut) was expired and rolled back!
	stC, err := pTxn.GetPrimaryStatus(f.ctx, connect.NewRequest(&cluster.GetPrimaryStatusRequest{
		Target:      pRoute.Target,
		Transaction: refC,
	}))
	if err != nil || stC.Msg.GetStatus().GetRolledBack() == nil {
		t.Fatalf("Txn C (abandoned pre-cut) should be ROLLED_BACK, got %v (err=%v)", stC, err)
	}

	restored := pillar1RestoreAndVerify(t, cut, dest, incarnation)
	for _, key := range [][]byte{{0x10, 'A'}, {0x90, 'A'}} {
		rec := pillar1Get(t, restored, "default", key)
		if rec == nil || string(rec.GetValue()) != "committed-before-cut" {
			t.Fatalf("Txn A key %x = %v, want committed-before-cut", key, rec)
		}
	}
	for _, key := range [][]byte{
		{0x10, 'B'}, {0x90, 'B'},
		{0x10, 'C'}, {0x90, 'C'},
		{0x10, 'D'}, {0x90, 'D'},
	} {
		if rec := pillar1Get(t, restored, "default", key); rec != nil {
			t.Fatalf("excluded key %x unexpectedly present in restored snapshot: %v", key, rec)
		}
	}
}

func TestPillar1OnlineBackupAcrossMidStreamSplitAndMerge(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", true, "default:40,default:80")
	f.balanceLeaders()
	incarnation := bytes.Clone(f.stores[1].node.cfg.Incarnation)

	keys := [][]byte{
		{0x10, 'a'}, {0x30, 'b'},
		{0x50, 'c'}, {0x70, 'd'},
		{0x90, 'e'}, {0xb0, 'f'},
	}
	for _, k := range keys {
		route := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", k))
		f.apply(route.Target.ShardId, f.onePhase(route.Target, k, append([]byte("val-"), k...)))
	}

	dest := filepath.Join(t.TempDir(), "split-merge-cut")
	cut, err := backup.CaptureOnline(f.ctx, backup.OnlineConfig{
		Seeds:       pillar1Seeds(f),
		Incarnation: incarnation,
		Credentials: f.operator,
		Destination: dest,
		CutID:       "pillar1-split-merge",
		OnRangeExported: func(_ context.Context, rangeIndex int, coveredEnd []byte) error {
			switch rangeIndex {
			case 0:
				// After ["", "default\x00\x40") finishes, split ["default\x00\x40", "default\x00\x80") at "default\x00\x60".
				middle := f.leader(catalogGroupID).node.catalog.Lookup(coveredEnd)
				splitID := qualificationChangeID(incarnation, 0x91)
				f.topology(&cluster.SubmitTopologyChangeRequest{
					Id: splitID,
					Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
						Target:           middle.Target,
						PhysicalSplitKey: mvcc.PhysicalPosition("default", []byte{0x60}),
					}},
				})
				f.wait("all voters finished split child bootstrap", func() bool {
					retained, err := f.leader(catalogGroupID).node.catalog.SeedRetained(splitID)
					return err == nil && !retained
				})
			case 1:
				// After ["default\x00\x40", "default\x00\x60") finishes, merge ["default\x00\x60", "default\x00\x80") with ["default\x00\x80", +inf).
				left := f.leader(catalogGroupID).node.catalog.Lookup(coveredEnd)
				right := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", []byte{0x80}))
				mergeID := qualificationChangeID(incarnation, 0x92)
				f.topology(&cluster.SubmitTopologyChangeRequest{
					Id: mergeID,
					Change: &cluster.SubmitTopologyChangeRequest_MergeShard{MergeShard: &cluster.MergeShard{
						LeftTarget:  left.Target,
						RightTarget: right.Target,
					}},
				})
				f.wait("all voters retired merged source", func() bool {
					op, err := f.leader(catalogGroupID).node.catalog.Operation(mergeID)
					return err == nil && op.GetDetail() == ""
				})
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("CaptureOnline across SplitShard and MergeShard: %v", err)
	}
	if len(cut.Shards) != 3 {
		t.Fatalf("expected 3 dynamically assembled subranges across split+merge, got %d", len(cut.Shards))
	}

	restored := pillar1RestoreAndVerify(t, cut, dest, incarnation)
	for _, k := range keys {
		rec := pillar1Get(t, restored, "default", k)
		want := append([]byte("val-"), k...)
		if rec == nil || !bytes.Equal(rec.GetValue(), want) {
			t.Fatalf("restored key %x = %v, want %q", k, rec, want)
		}
	}
}

func TestPillar1OnlineBackupReusedIDFencesPublicationAndCleanup(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", true, "default:80")
	cat := f.leader(catalogGroupID)
	admin := clusterv1connect.NewBackupAdminServiceClient(f.client(cat, f.operator), cat.origin)
	incarnation := cat.node.cfg.Incarnation
	id := bytes.Repeat([]byte{0xa5}, 16)
	dest := filepath.Join(t.TempDir(), "stale-cut")
	var replacement *cluster.OnlineBackupPin
	cut, err := backup.CaptureOnline(f.ctx, backup.OnlineConfig{
		Seeds:       pillar1Seeds(f),
		Incarnation: incarnation,
		BackupID:    id,
		Credentials: f.operator,
		Destination: dest,
		CutID:       "stale-cut",
		OnRangeExported: func(ctx context.Context, _ int, end []byte) error {
			if len(end) != 0 {
				return nil
			}
			status, err := admin.GetOnlineBackup(ctx, connect.NewRequest(&cluster.GetOnlineBackupRequest{
				ClusterIncarnation: incarnation, BackupId: id,
			}))
			if err != nil || len(status.Msg.ActivePins) != 1 {
				t.Fatalf("original pin: %v, %v", status, err)
			}
			original := status.Msg.ActivePins[0]
			if _, err := admin.ReleaseOnlineBackup(ctx, connect.NewRequest(&cluster.ReleaseOnlineBackupRequest{
				ClusterIncarnation: incarnation, BackupId: id, ExpectedBackupTs: original.BackupTs,
			})); err != nil {
				return err
			}
			began, err := admin.BeginOnlineBackup(ctx, connect.NewRequest(&cluster.BeginOnlineBackupRequest{
				ClusterIncarnation: incarnation, BackupId: id, TtlMs: 60_000,
			}))
			if err != nil {
				return err
			}
			replacement = began.Msg.Pin
			if replacement.GetBackupTs() <= original.BackupTs {
				t.Fatalf("replacement cut %v must exceed original cut %d", replacement, original.BackupTs)
			}
			return nil
		},
	})
	if replacement == nil || cut != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("capture across pin replacement returned %v, %v", cut, err)
	}
	if _, err := os.Stat(filepath.Join(dest, "manifest.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected manifest after pin replacement: %v", err)
	}
	status, err := admin.GetOnlineBackup(f.ctx, connect.NewRequest(&cluster.GetOnlineBackupRequest{
		ClusterIncarnation: incarnation, BackupId: id,
	}))
	if err != nil || len(status.Msg.ActivePins) != 1 || status.Msg.ActivePins[0].BackupTs != replacement.BackupTs ||
		status.Msg.ActivePins[0].ExpiresUnixMs != replacement.ExpiresUnixMs {
		t.Fatalf("stale capture changed replacement pin: %v, %v", status, err)
	}
	leader := f.leader(2)
	shard := leader.node.localReplica(2)
	client := clusterv1connect.NewStoreBackupServiceClient(f.client(leader, f.operator), leader.origin)
	for _, wrong := range []*cluster.ExportBackupRangeRequest{
		{Target: shard.shardState.Target(), BackupId: id, BackupTs: replacement.BackupTs + 1},
		{Target: shard.shardState.Target(), BackupId: bytes.Repeat([]byte{0xf1}, 16), BackupTs: replacement.BackupTs},
	} {
		stream, callErr := client.ExportBackupRange(f.ctx, connect.NewRequest(wrong))
		if callErr == nil {
			if stream.Receive() {
				t.Fatal("uncertified cut returned a frame")
			}
			callErr = stream.Err()
		}
		if connect.CodeOf(callErr) != connect.CodeFailedPrecondition {
			t.Fatalf("export of unpinned cut returned %v", callErr)
		}
	}
}

func TestPillar1OnlineBackupLeaseExpiryReclaimsMVCCReadFloor(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", true, "default:80")
	f.balanceLeaders()
	incarnation := bytes.Clone(f.stores[1].node.cfg.Incarnation)

	key := []byte{0x15, 'g'}
	route := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", key))
	shardID := route.Target.ShardId
	f.apply(shardID, f.onePhase(route.Target, key, []byte("v1-held-by-pin")))

	// Simulate a backup coordinator that calls BeginOnlineBackup with a 1.2s TTL and then crashes!
	backupID := bytes.Repeat([]byte{0xee}, 16)
	cat := f.leader(catalogGroupID)
	bAdmin := clusterv1connect.NewBackupAdminServiceClient(f.client(cat, f.operator), cat.origin)
	beginResp, err := bAdmin.BeginOnlineBackup(f.ctx, connect.NewRequest(&cluster.BeginOnlineBackupRequest{
		ClusterIncarnation: incarnation,
		BackupId:           backupID,
		TtlMs:              1200,
	}))
	if err != nil {
		t.Fatalf("BeginOnlineBackup: %v", err)
	}
	backupTs := beginResp.Msg.GetPin().GetBackupTs()

	// Overwrite key with v2 at commit_ts > backupTs.
	f.apply(shardID, f.onePhase(route.Target, key, []byte("v2-latest")))

	// Trigger Store reconciliation and shard pruning while the backup lease is active!
	shardLeader := f.leader(shardID)
	shardLeader.node.reconcileWithCatalog(f.ctx, nil)
	var sweep historySweep
	rep := shardLeader.node.localReplica(shardID)
	sweep, _ = shardLeader.node.operations.pruneShard(rep, rep.shardState.MaintenanceStats(), sweep)
	if gotFloor := rep.shardState.MaintenanceStats().ReadFloor; gotFloor > backupTs {
		t.Fatalf("MVCC readFloor %d advanced past active backupTs %d", gotFloor, backupTs)
	}

	// Verify ExportBackupRange at backupTs still succeeds and returns v1!
	sbClient := clusterv1connect.NewStoreBackupServiceClient(f.client(shardLeader, f.operator), shardLeader.origin)
	stream, err := sbClient.ExportBackupRange(f.ctx, connect.NewRequest(&cluster.ExportBackupRangeRequest{
		Target:        shardLeader.node.localReplica(shardID).shardState.Target(),
		BackupId:      backupID,
		BackupTs:      backupTs,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: route.Range.GetStart()},
	}))
	if err != nil {
		t.Fatalf("ExportBackupRange while lease active: %v", err)
	}
	var gotV1 bool
	for stream.Receive() {
		for _, rec := range stream.Msg().GetBatch().GetRecords() {
			if bytes.Equal(rec.GetLogicalKey(), key) && string(rec.GetValue()) == "v1-held-by-pin" {
				gotV1 = true
			}
		}
	}
	if err := stream.Err(); err != nil || !gotV1 {
		t.Fatalf("active ExportBackupRange did not return v1-held-by-pin: got=%v err=%v", gotV1, err)
	}

	// Wait for lease TTL to expire with zero coordinator contact, then reconcile and prune with zero new mutations!
	time.Sleep(1400 * time.Millisecond)
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].node.reconcileWithCatalog(f.ctx, nil)
	}
	f.wait("expired backup pin reclaimed in Catalog", func() bool {
		cat := f.leader(catalogGroupID)
		bAdmin := clusterv1connect.NewBackupAdminServiceClient(f.client(cat, f.operator), cat.origin)
		st, err := bAdmin.GetOnlineBackup(f.ctx, connect.NewRequest(&cluster.GetOnlineBackupRequest{}))
		return err == nil && len(st.Msg.GetActivePins()) == 0 && st.Msg.GetMinActiveBackupTs() == 0
	})

	shardLeader = f.leader(shardID)
	shardLeader.node.reconcileWithCatalog(f.ctx, nil)
	f.wait("MVCC readFloor advances past expired backupTs", func() bool {
		rep := shardLeader.node.localReplica(shardID)
		sweep, _ = shardLeader.node.operations.pruneShard(rep, rep.shardState.MaintenanceStats(), sweep)
		return rep.shardState.MaintenanceStats().ReadFloor > backupTs
	})

	// RenewOnlineBackup on the expired pin must fail with CodeFailedPrecondition.
	cat = f.leader(catalogGroupID)
	bAdmin = clusterv1connect.NewBackupAdminServiceClient(f.client(cat, f.operator), cat.origin)
	if _, err := bAdmin.RenewOnlineBackup(f.ctx, connect.NewRequest(&cluster.RenewOnlineBackupRequest{
		ClusterIncarnation: incarnation,
		BackupId:           backupID,
		TtlMs:              10000,
		ExpectedBackupTs:   backupTs,
	})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("RenewOnlineBackup on expired pin = %v, want CodeFailedPrecondition", err)
	}

	// ExportBackupRange at the expired backupTs < readFloor must fail with CodeFailedPrecondition!
	expiredStream, err := sbClient.ExportBackupRange(f.ctx, connect.NewRequest(&cluster.ExportBackupRangeRequest{
		Target:        shardLeader.node.localReplica(shardID).shardState.Target(),
		BackupId:      backupID,
		BackupTs:      backupTs,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: route.Range.GetStart()},
	}))
	var streamErr error
	if err != nil {
		streamErr = err
	} else {
		for expiredStream.Receive() {
		}
		streamErr = expiredStream.Err()
	}
	if connect.CodeOf(streamErr) != connect.CodeFailedPrecondition {
		t.Fatalf("ExportBackupRange at expired backupTs < readFloor = %v, want CodeFailedPrecondition", streamErr)
	}
}

// Start one cut below the last restorable timestamp. Exercise both sides
// of the boundary on the same restored cluster, without touching the output.
func TestOnlineBackupTimestampExhaustion(t *testing.T) {
	ensureTestPKI(t)
	source := t.TempDir()
	writeOnlineCut(t, source, 2, 8)
	cut, err := backup.Load(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	cut.Manifest.Timestamp = math.MaxUint64 - 3
	data, err := json.Marshal(cut.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "manifest.json"), data, 0600); err != nil {
		t.Fatal(err)
	}

	f := newQualificationCluster(t, "off", false, "")
	for _, p := range f.stores[1:4] {
		p.cfg.RestoreBackupDir = source
		f.start(p.ID)
	}
	ctx, cancel := context.WithTimeout(f.ctx, 30*time.Second)
	defer cancel()
	cfg := backup.OnlineConfig{
		Seeds: pillar1Seeds(f), Credentials: f.operator,
		Incarnation: f.leader(catalogGroupID).node.cfg.Incarnation,
		Destination: filepath.Join(t.TempDir(), "last"), CutID: "last",
	}
	if _, err := backup.CaptureOnline(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	loaded, err := backup.Load(ctx, cfg.Destination)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Manifest.Timestamp != math.MaxUint64-2 {
		t.Fatalf("last loadable cut = %d", loaded.Manifest.Timestamp)
	}

	cfg.CutID, cfg.Destination = "exhausted", filepath.Join(t.TempDir(), "exhausted")
	if _, err := backup.CaptureOnline(ctx, cfg); connect.CodeOf(err) != connect.CodeOutOfRange || ctx.Err() != nil {
		t.Fatalf("expected terminal timestamp exhaustion, got %v", err)
	}
	if _, err := os.Stat(cfg.Destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("exhausted capture left destination: %v", err)
	}
}
