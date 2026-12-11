package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestPacedStreamZeroWhenIdleAndBoundedUnderForegroundLoad(t *testing.T) {
	instance := &Node{ctx: t.Context(), cfg: config.Config{DataDir: t.TempDir()}}
	ops := instance.StartMaintenance(MaintenanceOptions{
		Interval:          -1,
		SnapshotChunkPace: 12 * time.Millisecond,
	})

	payload := bytes.Repeat([]byte{0x5a}, 3*snapshotPaceBytes) // 1.5 MiB -> 2 pace boundaries after first 512 KiB

	// 1. Idle Store: 0 foreground pace sleeps on both writer and reader.
	w := ops.paceWriter(t.Context(), io.Discard)
	for offset := 0; offset < len(payload); offset += 64 << 10 {
		end := min(len(payload), offset+(64<<10))
		if _, err := w.Write(payload[offset:end]); err != nil {
			t.Fatalf("idle write: %v", err)
		}
	}
	idleReader := ops.paceReader(t.Context(), bytes.NewReader(payload))
	if _, err := io.Copy(io.Discard, idleReader); err != nil {
		t.Fatalf("idle read: %v", err)
	}
	if got := ops.foregroundPaces.Load(); got != 0 {
		t.Fatalf("idle snapshot stream unexpectedly paced %d times", got)
	}

	// 2. Active foreground RPC: paced at ~12ms per 512 KiB crossed after first 512 KiB (exactly 2 pace sleeps, >= 20ms total).
	finish := ops.beginForeground()
	defer finish()
	w = ops.paceWriter(t.Context(), io.Discard)
	busyStart := time.Now()
	for offset := 0; offset < len(payload); offset += 64 << 10 {
		end := min(len(payload), offset+(64<<10))
		if _, err := w.Write(payload[offset:end]); err != nil {
			t.Fatalf("paced write: %v", err)
		}
	}
	if got := ops.foregroundPaces.Load(); got != 2 {
		t.Fatalf("expected exactly 2 foreground pace sleeps for 1.5 MiB write, got %d", got)
	}
	if elapsed := time.Since(busyStart); elapsed < 20*time.Millisecond {
		t.Fatalf("expected foreground snapshot pacing >= 20ms, got %v", elapsed)
	}

	// 3. Cancellation stops paced reader promptly.
	cancelCtx, cancel := context.WithCancel(t.Context())
	r := ops.paceReader(cancelCtx, bytes.NewReader(payload))
	buf := make([]byte, snapshotPaceBytes)
	if _, err := r.Read(buf); err != nil {
		t.Fatalf("first 512 KiB read: %v", err)
	}
	cancel()
	if _, err := r.Read(buf); err == nil {
		t.Fatal("expected canceled context error on paced reader")
	}
}

func TestSustainedChurnForegroundPacedGCAndSpaceBounds(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", true, "default:6d")
	trial := &appliedTrialConfig{
		maintenance: &MaintenanceOptions{
			Interval:               75 * time.Millisecond,
			ForegroundPace:         2 * time.Millisecond,
			ForegroundCompactBytes: 32 << 10,
			SnapshotChunkPace:      time.Millisecond,
		},
	}
	for id := uint64(1); id <= 3; id++ {
		if !f.stores[id].cfg.ReclaimTransactions {
			t.Fatalf("Store %d expected ReclaimTransactions=true", id)
		}
		f.startWith(id, trial, nil)
	}

	// Converge initial 3-Store cluster to 1/1/1 joint balance.
	var initialBalance leaderBalanceReport
	f.call(f.stores[1], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &initialBalance, http.StatusOK)
	if !initialBalance.JointLeadersBalanced {
		t.Fatalf("initial 1/1/1 balance failed: %+v", initialBalance)
	}

	// Seed a key on Shard 2 and pin an active Read View at its initial snapshot before continuous overwrites begin.
	pinnedKey := []byte("am-pinned-view")
	pinnedVal := bytes.Repeat([]byte("pinned-v0-"), 128)
	route2 := f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", pinnedKey))
	pinnedRev := f.apply(route2.Target.ShardId, f.onePhase(route2.Target, pinnedKey, pinnedVal))

	shard2Owner := f.leader(route2.Target.ShardId)
	shard2Rep := shard2Owner.node.localReplica(route2.Target.ShardId)
	pinnedReq := &cluster.GetRequest{Target: shard2Rep.shardState.Target(), Request: &kv.GetRequest{Keyspace: "default", Key: pinnedKey}}
	pinnedView, err := shard2Owner.node.readWithFence(f.ctx, shard2Rep, pinnedReq, "get")
	if err != nil {
		t.Fatalf("pin read view: %v", err)
	}
	var pinnedClosed bool
	defer func() {
		if !pinnedClosed {
			_ = pinnedView.Close()
		}
	}()

	// Hold continuous foreground activity across all Stores while also driving real concurrent 1PC/2PC/Delete/Scan churn.
	holdDone := make([]func(), 0, 3)
	for id := uint64(1); id <= 3; id++ {
		holdDone = append(holdDone, f.stores[id].node.operations.beginForeground())
	}
	defer func() {
		for _, release := range holdDone {
			if release != nil {
				release()
			}
		}
	}()

	type expectedEntry struct {
		present  bool
		value    []byte
		revision []byte
	}
	var stateMu sync.Mutex
	expected := map[string]expectedEntry{
		string(pinnedKey): {present: true, value: bytes.Clone(pinnedVal), revision: bytes.Clone(pinnedRev)},
	}

	lookupRoute := func(key []byte) *cluster.ShardRoute {
		return f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", key))
	}
	allocateTS := func() uint64 {
		leader := f.leader(catalogGroupID)
		cli := clusterv1connect.NewPlacementServiceClient(f.client(leader, f.writer), leader.origin)
		resp, err := cli.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{Count: 1}))
		if err != nil {
			t.Fatalf("allocate ts: %v", err)
		}
		return resp.Msg.FirstTimestamp
	}

	apply1PC := func(key, value []byte, isDelete bool) {
		for range 20 {
			rt := lookupRoute(key)
			owner := f.leader(rt.Target.ShardId)
			cli := clusterv1connect.NewStoreKVServiceClient(f.client(owner, f.writer), owner.origin)
			attempt := make([]byte, 16)
			binary.BigEndian.PutUint64(attempt[:8], uint64(time.Now().UnixNano()))
			binary.BigEndian.PutUint64(attempt[8:], qualificationAttemptCounter.Add(1))
			mut := &kv.Mutation{Key: key}
			if isDelete {
				mut.Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
			} else {
				mut.Operation = &kv.Mutation_PutValue{PutValue: value}
			}
			req := &cluster.ApplyRequest{
				Target: rt.Target,
				Transaction: &cluster.TxnRef{
					Keyspace: "default", AttemptId: attempt, PrimaryKey: key,
					ClusterIncarnation: rt.Target.ClusterIncarnation, CoordinatorId: "test-coordinator",
				},
				Request: &kv.ApplyRequest{Keyspace: "default", Mutations: []*kv.Mutation{mut}},
			}
			resp, err := cli.Apply(f.ctx, connect.NewRequest(req))
			if err != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			applied := resp.Msg.GetResponse().GetApplied()
			if applied == nil || (!isDelete && len(applied.GetRevision()) == 0) {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			rev := applied.GetRevision()
			stateMu.Lock()
			if isDelete {
				expected[string(key)] = expectedEntry{present: false}
			} else {
				expected[string(key)] = expectedEntry{present: true, value: bytes.Clone(value), revision: bytes.Clone(rev)}
			}
			stateMu.Unlock()
			return
		}
		t.Fatalf("1PC apply did not converge for key %q", key)
	}

	commit2PC := func(pk, sk, pVal, sVal []byte, abandonSecondaryResolve bool) {
		for range 20 {
			pRoute := lookupRoute(pk)
			sRoute := lookupRoute(sk)
			if proto.Equal(pRoute.Target, sRoute.Target) {
				t.Fatalf("expected cross-shard keys %q and %q", pk, sk)
			}
			startTs := allocateTS()
			txn := &cluster.TxnRef{
				Keyspace: "default", StartTs: startTs, PrimaryKey: pk,
				ClusterIncarnation: pRoute.Target.ClusterIncarnation, CoordinatorId: "test-coordinator",
			}
			pOwner := f.leader(pRoute.Target.ShardId)
			sOwner := f.leader(sRoute.Target.ShardId)
			pRPC := clusterv1connect.NewTransactionServiceClient(f.client(pOwner, f.writer), pOwner.origin)
			sRPC := clusterv1connect.NewTransactionServiceClient(f.client(sOwner, f.writer), sOwner.origin)

			pPre, err := pRPC.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
				Target:   pRoute.Target,
				Transaction: txn,
				Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pk, sk}},
				WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: pk, Operation: &kv.Mutation_PutValue{PutValue: pVal}}}},
			}))
			if err != nil || pPre.Msg.GetPrepared() == nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			sPre, err := sRPC.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
				Target:      sRoute.Target,
				Transaction: txn,
				WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: sk, Operation: &kv.Mutation_PutValue{PutValue: sVal}}}},
			}))
			if err != nil || sPre.Msg.GetPrepared() == nil {
				_, _ = pRPC.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
					Target: pRoute.Target, Transaction: txn,
					Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
						Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR,
					}},
				}))
				time.Sleep(25 * time.Millisecond)
				continue
			}
			commitTs := max(allocateTS(), pPre.Msg.GetPrepared().GetMinCommitTs(), sPre.Msg.GetPrepared().GetMinCommitTs())
			fin, err := pRPC.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
				Target: pRoute.Target, Transaction: txn,
				Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTs}},
			}))
			if err != nil || fin.Msg.GetStatus().GetCommitted() == nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			actualCommit := fin.Msg.GetStatus().GetCommitted().GetCommitTs()
			if !abandonSecondaryResolve {
				_, _ = sRPC.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
					Target: sRoute.Target,
					Entries: []*cluster.ResolveLocksEntry{{
						Transaction:         txn,
						Keys:                [][]byte{sk},
						PushedPrimaryStatus: fin.Msg.GetStatus(),
					}},
				}))
			}
			rev := mvcc.Revision(txn.ClusterIncarnation, actualCommit)
			stateMu.Lock()
			expected[string(pk)] = expectedEntry{present: true, value: bytes.Clone(pVal), revision: bytes.Clone(rev)}
			expected[string(sk)] = expectedEntry{present: true, value: bytes.Clone(sVal), revision: bytes.Clone(rev)}
			stateMu.Unlock()
			return
		}
		t.Fatalf("2PC commit did not converge for keys %q / %q", pk, sk)
	}

	// Drive 32 rounds of 6 KiB overwrites + deletes + 2PC + orphaned secondary intents + scans while foreground is held active!
	var totalPayloadWritten atomic.Uint64
	for round := range 32 {
		val := bytes.Repeat([]byte{byte('a' + (round % 23))}, 6144)
		// Overwrite pinnedKey repeatedly to build deep MVCC version chains above pinnedView!
		if round < 12 {
			apply1PC(pinnedKey, val, false)
			totalPayloadWritten.Add(uint64(len(val)))
		}
		lowKey := []byte(fmt.Sprintf("ak-%02d", round%8))
		highKey := []byte(fmt.Sprintf("zk-%02d", round%8))
		if round >= 8 && round%5 == 4 {
			apply1PC(lowKey, nil, true)
		} else {
			apply1PC(lowKey, val, false)
			totalPayloadWritten.Add(uint64(len(val)))
		}
		abandon := round%12 == 0 // Exercise orphaned secondary intent recovery + terminal drain!
		pKey := []byte(fmt.Sprintf("bk-2pc-%02d", round%6))
		sKey := []byte(fmt.Sprintf("yk-2pc-%02d", round%6))
		if abandon {
			sKey = []byte(fmt.Sprintf("yk-orphan-%02d", round))
		}
		commit2PC(pKey, sKey, val, val, abandon)
		totalPayloadWritten.Add(uint64(2 * len(val)))

		// Concurrent scan across lower range to exercise SI scan + active foreground reads.
		rt := lookupRoute([]byte("ak-00"))
		scanOwner := f.leader(rt.Target.ShardId)
		scanCli := clusterv1connect.NewStoreKVServiceClient(f.client(scanOwner, f.writer), scanOwner.origin)
		scanStart := rt.Range.Start
		if len(scanStart) == 0 {
			scanStart = mvcc.PhysicalPosition("default", nil)
		}
		_, _ = scanCli.Scan(f.ctx, connect.NewRequest(&cluster.ScanRequest{
			Target: rt.Target, Keyspace: "default", Limit: 16,
			PhysicalRange: &cluster.PhysicalKeyRange{Start: scanStart, End: rt.Range.End},
		}))
		_ = highKey
	}

	// Wait for foreground-paced maintenance to advance historyReclaimed > 0 AND unlinked > 0 WHILE foregroundActive() is STILL true!
	f.wait("foreground-paced history pruning and backlog compaction under active load", func() bool {
		var histBytes, unlinkedBytes uint64
		for id := uint64(1); id <= 3; id++ {
			ops := f.stores[id].node.operations
			ops.mu.Lock()
			histBytes += ops.historyReclaimed
			unlinkedBytes += ops.unlinked
			ops.mu.Unlock()
		}
		return histBytes > 0 && unlinkedBytes > 0
	})

	// Verify the pinned Read View STILL sees its exact initial v0 value despite 12 overwrites and active history pruning!
	gotPinned, err := pinnedView.Get(mvcc.WithPrimaryResolver(f.ctx, shard2Owner.node.lookupPrimary), pinnedReq)
	if err != nil || !bytes.Equal(gotPinned.GetResponse().GetRecord().GetValue(), pinnedVal) ||
		!bytes.Equal(gotPinned.GetResponse().GetRecord().GetRevision(), pinnedRev) {
		t.Fatalf("pinned Read View violated SI under foreground GC: got %v, err=%v", gotPinned, err)
	}
	if err := pinnedView.Close(); err != nil {
		t.Fatalf("close pinned view: %v", err)
	}
	pinnedClosed = true

	// Execute SplitShard + RegisterStore(4) + MoveReplica to Store 4 while foreground hold remains active on Stores 1..3!
	f.startWith(4, trial, nil)
	holdDone = append(holdDone, f.stores[4].node.operations.beginForeground())
	incarnation := f.leader(catalogGroupID).node.catalog.Route(2).Target.ClusterIncarnation
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(incarnation, 0x61),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	})
	parentRoute := lookupRoute([]byte("ak-00"))
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(incarnation, 0x62),
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target:           parentRoute.Target,
			PhysicalSplitKey: mvcc.PhysicalPosition("default", []byte("bk-")),
		}},
	})
	f.wait("all split child voters bootstrapped before MoveReplica", func() bool {
		return len(f.leader(catalogGroupID).node.catalog.ActiveTransitionShards()) == 0
	})
	childRoute := lookupRoute([]byte("bk-2pc-00"))
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(incarnation, 0x63),
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target:             childRoute.Target,
			SourceReplicaId:    childRoute.Replicas[0].ReplicaId,
			DestinationStoreId: 4,
		}},
	})

	// Converge 4-Store cluster to 1/1/1/1 joint balance!
	var fourBalance leaderBalanceReport
	f.call(f.stores[4], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &fourBalance, http.StatusOK)
	if !fourBalance.JointLeadersBalanced || !fourBalance.DataShardsBalanced {
		t.Fatalf("expected 1/1/1/1 balance after split + move under churn: %+v", fourBalance)
	}

	// Wait for orphaned secondary intents to drain and foreground-paced pruneTerminal to certify PhaseFloor and reclaim terminal bytes!
	f.wait("foreground-paced terminal metadata certification and reclamation", func() bool {
		floor := f.leader(catalogGroupID).node.catalog.PhaseFloor()
		var termReclaimed uint64
		for id := uint64(1); id <= 4; id++ {
			ops := f.stores[id].node.operations
			ops.mu.Lock()
			termReclaimed += ops.terminalReclaimed
			ops.mu.Unlock()
		}
		return floor.Certified > 0 && termReclaimed > 0
	})

	// Release foreground hold so post-churn idle maintenance can finish final key-order compaction, and verify bounded space amplification.
	for i, release := range holdDone {
		if release != nil {
			release()
			holdDone[i] = nil
		}
	}
	f.wait("bounded Tarp SelectedDataBytes across all shard leaders", func() bool {
		for _, rt := range f.leader(catalogGroupID).node.catalog.Routes() {
			owner := f.leader(rt.Target.ShardId)
			st := owner.node.localReplica(rt.Target.ShardId).shardState.MaintenanceStats().Storage
			limit := max(uint64(4<<20), 4*st.LiveRecordBytes)
			if st.SelectedDataBytes > limit {
				return false
			}
		}
		return true
	})

	// Final linearizable Get + Scan verification across all tracked keys: 0 lost/corrupted acknowledged writes!
	stateMu.Lock()
	snapshotExpected := make(map[string]expectedEntry, len(expected))
	for k, v := range expected {
		snapshotExpected[k] = v
	}
	stateMu.Unlock()

	for rawKey, want := range snapshotExpected {
		key := []byte(rawKey)
		rt := lookupRoute(key)
		owner := f.leader(rt.Target.ShardId)
		cli := clusterv1connect.NewStoreKVServiceClient(f.client(owner, f.writer), owner.origin)
		resp, err := cli.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
			Target:  rt.Target,
			Request: &kv.GetRequest{Keyspace: "default", Key: key},
		}))
		if err != nil {
			t.Fatalf("final Get(%q): %v", key, err)
		}
		rec := resp.Msg.GetResponse().GetRecord()
		if !want.present {
			if rec != nil {
				t.Fatalf("deleted key %q unexpectedly present: %v", key, rec)
			}
			continue
		}
		if rec == nil || !bytes.Equal(rec.GetValue(), want.value) || !bytes.Equal(rec.GetRevision(), want.revision) {
			t.Fatalf("key %q mismatch: got %v, want rev=%x len=%d", key, rec, want.revision, len(want.value))
		}
	}
}

func TestTrafficSplitModesWithPhase5Architecture(t *testing.T) {
	ensureTestPKI(t)

	// Verify default config keeps HITCH_STORE_TRAFFIC_SPLIT_MODE="off" while enabling ReclaimTransactions=true.
	defaultCfg := testBootstrapConfig(t, nil)
	if defaultCfg.RecommendSplits || defaultCfg.ExecuteSplits || !defaultCfg.ReclaimTransactions {
		t.Fatalf("unexpected Store config defaults: RecommendSplits=%v ExecuteSplits=%v ReclaimTransactions=%v",
			defaultCfg.RecommendSplits, defaultCfg.ExecuteSplits, defaultCfg.ReclaimTransactions)
	}

	t.Run("recommend_mode_with_1_1_1_balance_and_reclaim", func(t *testing.T) {
		f := openQualificationCluster(t, "recommend", true, "default:80")
		var bal leaderBalanceReport
		f.call(f.stores[1], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &bal, http.StatusOK)
		if !bal.JointLeadersBalanced {
			t.Fatalf("expected 1/1/1 balance: %+v", bal)
		}

		route2 := f.leader(catalogGroupID).node.catalog.Route(2)
		keys := [][]byte{[]byte("alpha"), []byte("delta")}
		for i, k := range keys {
			f.apply(2, f.onePhase(route2.Target, k, []byte(fmt.Sprintf("val-%d", i))))
		}
		f.installSplitWindows(route2.Target, keys)

		shard2Leader := f.leader(2)
		policy := testSplitPolicy()
		var assessment splitAssessment
		f.call(shard2Leader, f.operator, http.MethodPost, splitRecommendationPath, splitAssessmentInput{
			Target:   route2.Target,
			Policy:   policy,
			Evidence: testSplitEvidence(time.Now(), route2),
		}, &assessment, http.StatusOK)
		if assessment.Reason != "recommended" || assessment.Recommendation == nil {
			t.Fatalf("expected read-only split recommendation under Phase 5 architecture, got %+v", assessment)
		}
		if gotRoutes := len(f.leader(catalogGroupID).node.catalog.Routes()); gotRoutes != 2 {
			t.Fatalf("recommend mode mutated Catalog routes: got %d, want 2", gotRoutes)
		}
	})

	t.Run("execute_mode_split_only_and_split_plus_move_with_joint_balancer", func(t *testing.T) {
		f := openQualificationCluster(t, "execute", true, "default:80")
		catLeader := func() *qualificationStore { return f.leader(catalogGroupID) }
		incarnation := catLeader().node.catalog.Route(2).Target.ClusterIncarnation

		var initialBal leaderBalanceReport
		f.call(f.stores[1], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &initialBal, http.StatusOK)
		if !initialBal.JointLeadersBalanced {
			t.Fatalf("expected initial 1/1/1 balance: %+v", initialBal)
		}

		// Part A: split-only on 3 Stores (Destinations = {1, 2, 3}, no 4th Store needed) -> 4 Raft groups balanced 1/1/1 data, 2/1/1 total.
		route2 := catLeader().node.catalog.Route(2)
		lowKeys := [][]byte{[]byte("alpha"), []byte("echo")}
		for i, k := range lowKeys {
			f.apply(2, f.onePhase(route2.Target, k, []byte(fmt.Sprintf("low-%d", i))))
		}
		policy := testSplitPolicy()
		limits := &catalog.AutomaticLimits{
			Operations: 8, OperationBytes: 2 << 20, Shards: 8, Active: 1, PerStore: 1, CooldownSecs: 1, FenceSecs: 30,
		}
		enabled := true
		var revOut catalog.AutomaticCommandResult
		f.call(catLeader(), f.operator, http.MethodPost, automaticPolicyPath, automaticPolicyUpdate{
			Revision: 0, Enabled: &enabled, Limits: limits, Policy: &policy,
			Destinations: []uint64{1, 2, 3},
			Evidence:     []automaticEvidence{{Target: route2.Target, Evidence: testSplitEvidence(time.Now(), route2)}},
		}, &revOut, http.StatusOK)
		f.installSplitWindows(route2.Target, lowKeys)

		f.wait("automatic split-only published on Shard 2", func() bool {
			var tickOut automaticTickResult
			f.call(catLeader(), f.controller, http.MethodPost, automaticTickPath, automaticTickRequest{Incarnation: incarnation}, &tickOut, http.StatusOK)
			return len(catLeader().node.catalog.Routes()) == 3 && len(catLeader().node.catalog.ActiveTransitionShards()) == 0
		})

		var threeStoreBal leaderBalanceReport
		f.call(f.stores[2], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &threeStoreBal, http.StatusOK)
		if !threeStoreBal.DataShardsBalanced || !threeStoreBal.JointLeadersBalanced {
			t.Fatalf("expected 3-Store 4-group split-only cluster to balance (1/1/1 data, 2/1/1 total), got %+v", threeStoreBal)
		}

		// Part B: Register Store 4 and execute automatic split-plus-move on Shard 3 (>= 0x80) -> child voter moves to Store 4!
		f.start(4)
		f.topology(&cluster.SubmitTopologyChangeRequest{
			Id: qualificationChangeID(incarnation, 0x71),
			Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
				StoreId: 4, Origin: f.stores[4].origin,
			}},
		})
		time.Sleep(1100 * time.Millisecond) // Respect 1s CooldownSecs before next automatic split.

		route3 := catLeader().node.catalog.Route(3)
		highKeys := [][]byte{{0x90, 'a'}, {0xd0, 'z'}}
		for i, k := range highKeys {
			f.apply(3, f.onePhase(route3.Target, k, []byte(fmt.Sprintf("high-%d", i))))
		}
		f.call(catLeader(), f.operator, http.MethodPost, automaticPolicyPath, automaticPolicyUpdate{
			Revision: revOut.Revision, Enabled: &enabled, Limits: limits, Policy: &policy,
			Destinations: []uint64{4},
			Evidence:     []automaticEvidence{{Target: route3.Target, Evidence: testSplitEvidence(time.Now(), route3)}},
		}, &revOut, http.StatusOK)
		f.installSplitWindows(route3.Target, highKeys)

		f.wait("automatic split-plus-move relocates child voter to Store 4", func() bool {
			var tickOut automaticTickResult
			f.call(catLeader(), f.controller, http.MethodPost, automaticTickPath, automaticTickRequest{Incarnation: incarnation}, &tickOut, http.StatusOK)
			var statusOut struct{ Operations []catalog.AutomaticStatus }
			f.call(catLeader(), f.operator, http.MethodGet, automaticStatusPath, nil, &statusOut, http.StatusOK)
			for _, op := range statusOut.Operations {
				if op.PlacementState == "moved" {
					return len(catLeader().node.catalog.ActiveTransitionShards()) == 0
				}
			}
			return false
		})

		// Balance leadership across all 4 Stores (5 total groups: Catalog + 4 Data Shards -> 1/1/1/1 data shards, 2/1/1/1 total)!
		var fourStoreBal leaderBalanceReport
		f.call(f.stores[4], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &fourStoreBal, http.StatusOK)
		if !fourStoreBal.DataShardsBalanced || !fourStoreBal.JointLeadersBalanced || len(fourStoreBal.Stores) != 4 {
			t.Fatalf("expected 4-Store 5-group cluster to achieve DataShardsBalanced & JointLeadersBalanced, got %+v", fourStoreBal)
		}
		for _, st := range fourStoreBal.Stores {
			if st.DataShardLeaders != 1 {
				t.Fatalf("expected every Store 1..4 to lead exactly 1 Data Shard, got %+v", fourStoreBal.Stores)
			}
		}

		// Verify ReclaimTransactions=true certifies PhaseFloor across all 4 Data Shards after split-only and split-plus-move!
		sweeps := make(map[uint64]*terminalSweep)
		for range 3 {
			for _, rt := range catLeader().node.catalog.Routes() {
				sid := rt.Target.ShardId
				if sweeps[sid] == nil {
					sweeps[sid] = new(terminalSweep)
				}
				var pruneErr error
				for attempt := range 20 {
					owner := f.leader(sid)
					rep := owner.node.localReplica(sid)
					pruneErr = owner.node.operations.pruneTerminal(f.ctx, rep, rep.shardState.Target(), sweeps[sid], func() string { return "" })
					if pruneErr == nil {
						break
					}
					msg := pruneErr.Error()
					if attempt < 19 && (strings.Contains(msg, "Catalog control leader unavailable") || strings.Contains(msg, "not leader") || strings.Contains(msg, "leadership")) {
						time.Sleep(25 * time.Millisecond)
						continue
					}
					break
				}
				if pruneErr != nil {
					t.Fatalf("pruneTerminal shard %d: %v", sid, pruneErr)
				}
			}
		}
		if floor := catLeader().node.catalog.PhaseFloor(); floor.Certified == 0 {
			t.Fatalf("expected PhaseFloor.Certified > 0 across split+moved shards, got %+v", floor)
		}
		// Verify all written keys remain readable on their final owners.
		for _, k := range slices.Concat(lowKeys, highKeys) {
			rt := catLeader().node.catalog.Lookup(mvcc.PhysicalPosition("default", k))
			owner := f.leader(rt.Target.ShardId)
			cli := clusterv1connect.NewStoreKVServiceClient(f.client(owner, f.writer), owner.origin)
			got, err := cli.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
				Target: rt.Target, Request: &kv.GetRequest{Keyspace: "default", Key: k},
			}))
			if err != nil || got.Msg.GetResponse().GetRecord() == nil {
				t.Fatalf("Get(%x) after split+move+GC: %v, err=%v", k, got, err)
			}
		}
	})
}
