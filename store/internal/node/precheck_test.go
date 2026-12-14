package node

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestCheckBeforeProposeZeroRaftAndSafety(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", true, "default:6d")
	for _, peer := range f.stores[1:4] {
		peer.cfg.CheckBeforePropose = true
		f.start(peer.ID)
	}
	catLeader := f.leader(catalogGroupID)
	shard2Leader := f.leader(2)
	shard3Leader := f.leader(3)

	target2 := shard2Leader.node.localReplica(2).shardState.Target()
	target3 := shard3Leader.node.localReplica(3).shardState.Target()
	placement := clusterv1connect.NewPlacementServiceClient(f.client(catLeader, f.writer), catLeader.origin)
	kv2 := clusterv1connect.NewStoreKVServiceClient(f.client(shard2Leader, f.writer), shard2Leader.origin)
	txn2 := clusterv1connect.NewTransactionServiceClient(f.client(shard2Leader, f.writer), shard2Leader.origin)
	txn3 := clusterv1connect.NewTransactionServiceClient(f.client(shard3Leader, f.writer), shard3Leader.origin)

	appliedState := func() (cat uint64, data2 uint64) {
		cat = catLeader.node.localReplica(catalogGroupID).raft.OperationalState().Applied
		data2 = shard2Leader.node.localReplica(2).raft.OperationalState().Applied
		return cat, data2
	}

	// Initial capability reports also propose to Catalog. Exclude those
	// background writes before checking for zero proposals from Apply.
	f.wait("initial Store capabilities reconciled", func() bool {
		for _, peer := range f.stores[1:] {
			if peer.node != nil && catLeader.node.catalog.StoreCapabilities(peer.ID) == nil {
				return false
			}
		}
		return true
	})
	// Read barriers cover the gap between publishing the last state
	// machine update and advancing the replica's Applied watermark.
	if err := catLeader.node.catalogBarrier(f.ctx); err != nil {
		t.Fatalf("warmup catalog: %v", err)
	}
	if _, err := kv2.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
		Target:  target2,
		Request: &kv.GetRequest{Keyspace: "default", Key: []byte("alpha")},
	})); err != nil {
		t.Fatalf("warmup get: %v", err)
	}

	catBefore, data2Before := appliedState()

	// 1. Violated precondition (EXISTENCE_PRESENT on absent key) short-circuits with 0 TSO and 0 Raft commits.
	failCheckReq := f.onePhase(target2, []byte("alpha"), []byte("should-not-write"))
	failCheckReq.Request.Checks = []*kv.Check{{
		Key:       []byte("alpha"),
		Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT},
	}}
	failResp, err := kv2.Apply(f.ctx, connect.NewRequest(failCheckReq))
	if err != nil || failResp.Msg.GetResponse().GetConditionFailed() == nil ||
		failResp.Msg.GetResponse().GetConditionFailed().GetCheckIndex() != 0 {
		t.Fatalf("expected ConditionFailed(0), got %v, err=%v", failResp, err)
	}

	// 2. Unconditional Delete on already-absent key short-circuits with Applied{} and 0 TSO / 0 Raft commits.
	absentDelReq := &cluster.ApplyRequest{
		Target: target2,
		Transaction: &cluster.TxnRef{
			Keyspace:           "default",
			PrimaryKey:         []byte("beta-absent"),
			AttemptId:          bytes.Repeat([]byte{0x41}, 16),
			ClusterIncarnation: target2.ClusterIncarnation,
			CoordinatorId:      "test-coordinator",
		},
		Request: &kv.ApplyRequest{
			Keyspace:  "default",
			Mutations: []*kv.Mutation{{Key: []byte("beta-absent"), Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}}},
		},
	}
	delResp, err := kv2.Apply(f.ctx, connect.NewRequest(absentDelReq))
	if err != nil || delResp.Msg.GetResponse().GetApplied() == nil ||
		len(delResp.Msg.GetResponse().GetApplied().GetRevision()) != 0 {
		t.Fatalf("expected Applied{} with nil revision on absent delete, got %v, err=%v", delResp, err)
	}

	catAfter, data2After := appliedState()
	if catAfter != catBefore || data2After != data2Before {
		t.Fatalf("short-circuited pre-checks proposed to Raft: catalog %d->%d, shard2 %d->%d",
			catBefore, catAfter, data2Before, data2After)
	}

	// 3. Coordinator fence safety: if FinishPrimary(ROLLBACK_MODE_COORDINATOR) fenced an AttemptId,
	// a delayed absent Delete carrying that AttemptId must fall through and return Retry, NOT Applied{}.
	fencedTxn := &cluster.TxnRef{
		Keyspace:           "default",
		PrimaryKey:         []byte("fenced-absent"),
		AttemptId:          bytes.Repeat([]byte{0x42}, 16),
		ClusterIncarnation: target2.ClusterIncarnation,
		CoordinatorId:      "test-coordinator",
	}
	if _, err := txn2.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target:      target2,
		Transaction: fencedTxn,
		Decision: &cluster.FinishPrimaryRequest_Rollback{
			Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR},
		},
	})); err != nil {
		t.Fatalf("coordinator fence: %v", err)
	}
	fencedDelResp, err := kv2.Apply(f.ctx, connect.NewRequest(&cluster.ApplyRequest{
		Target:      target2,
		Transaction: fencedTxn,
		Request: &kv.ApplyRequest{
			Keyspace:  "default",
			Mutations: []*kv.Mutation{{Key: []byte("fenced-absent"), Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}}},
		},
	}))
	if err != nil || fencedDelResp.Msg.GetRetry() == nil {
		t.Fatalf("fenced absent delete did not fall through to Retry: %v, err=%v", fencedDelResp, err)
	}

	// 4. MinAfterTs causal lower-bound guard falls through and allocates commitTs > MinAfterTs.
	causalReq := f.onePhase(target2, []byte("causal-key"), []byte("causal-val"))
	causalReq.MinAfterTs = 50_000
	causalReq.Request.Checks = []*kv.Check{{
		Key:       []byte("causal-key"),
		Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
	}}
	causalResp, err := kv2.Apply(f.ctx, connect.NewRequest(causalReq))
	if err != nil || causalResp.Msg.GetResponse().GetApplied() == nil {
		t.Fatalf("causal apply failed: %v, err=%v", causalResp, err)
	}
	if ts := binary.BigEndian.Uint64(causalResp.Msg.GetResponse().GetApplied().GetRevision()[16:]); ts <= 50_000 {
		t.Fatalf("causal apply committed at %d <= 50000", ts)
	}

	// 5. Unresolved active 2PC primary intent on shard 2 forces fallthrough -> CodeAborted conflict.
	tsAlloc, err := placement.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	if err != nil {
		t.Fatal(err)
	}
	activeKey := []byte("active-intent")
	if _, err := txn2.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
		Target: target2,
		Transaction: &cluster.TxnRef{
			Keyspace: "default", StartTs: tsAlloc.Msg.FirstTimestamp, PrimaryKey: activeKey,
			ClusterIncarnation: target2.ClusterIncarnation, CoordinatorId: "test-coordinator",
		},
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{activeKey}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: activeKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("held")}}}},
	})); err != nil {
		t.Fatalf("prewrite active intent: %v", err)
	}
	conflictDel := &cluster.ApplyRequest{
		Target: target2,
		Transaction: &cluster.TxnRef{
			Keyspace: "default", PrimaryKey: activeKey, AttemptId: bytes.Repeat([]byte{0x43}, 16),
			ClusterIncarnation: target2.ClusterIncarnation, CoordinatorId: "test-coordinator",
		},
		Request: &kv.ApplyRequest{
			Keyspace:  "default",
			Mutations: []*kv.Mutation{{Key: activeKey, Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}}},
		},
	}
	if _, err := kv2.Apply(f.ctx, connect.NewRequest(conflictDel)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("absent delete overlapping active 2PC intent returned %v, want CodeAborted", err)
	}

	// 6. Terminal secondary 2PC intent on shard 2 (primary committed on shard 3) is resolved during pre-check.
	ts2, err := placement.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	if err != nil {
		t.Fatal(err)
	}
	primaryKey3 := []byte("primary-on-3") // >= "m" so owned by shard 3
	secondaryKey2 := []byte("charlie-sec")
	crossTxn := &cluster.TxnRef{
		Keyspace: "default", StartTs: ts2.Msg.FirstTimestamp, PrimaryKey: primaryKey3,
		ClusterIncarnation: target2.ClusterIncarnation, CoordinatorId: "test-coordinator",
	}
	p3, err := txn3.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
		Target:      target3,
		Transaction: crossTxn,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{secondaryKey2, primaryKey3}},
		WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: primaryKey3, Operation: &kv.Mutation_PutValue{PutValue: []byte("p")}}}},
	}))
	if err != nil || p3.Msg.GetPrepared() == nil {
		t.Fatalf("prewrite primary on shard 3: %v, %v", p3, err)
	}
	s2, err := txn2.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
		Target:      target2,
		Transaction: crossTxn,
		WriteSet:    &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: secondaryKey2, Operation: &kv.Mutation_PutValue{PutValue: []byte("s")}}}},
	}))
	if err != nil || s2.Msg.GetPrepared() == nil {
		t.Fatalf("prewrite secondary on shard 2: %v, %v", s2, err)
	}
	commitAlloc, err := placement.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	if err != nil {
		t.Fatal(err)
	}
	commitTs := max(commitAlloc.Msg.FirstTimestamp, p3.Msg.GetPrepared().GetMinCommitTs(), s2.Msg.GetPrepared().GetMinCommitTs())
	if _, err := txn3.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target:      target3,
		Transaction: crossTxn,
		Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTs}},
	})); err != nil {
		t.Fatalf("commit primary on shard 3: %v", err)
	}
	// Now secondaryKey2 has a committed-but-unresolved secondary intent on shard 2:
	// EXISTENCE_ABSENT check on secondaryKey2 must resolve the secondary intent and then short-circuit ConditionFailed!
	checkSecAbsent := f.onePhase(target2, secondaryKey2, []byte("overwrite"))
	checkSecAbsent.Request.Checks = []*kv.Check{{
		Key:       secondaryKey2,
		Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
	}}
	secResp, err := kv2.Apply(f.ctx, connect.NewRequest(checkSecAbsent))
	if err != nil || secResp.Msg.GetResponse().GetConditionFailed() == nil {
		t.Fatalf("expected ConditionFailed after resolving committed secondary intent, got %v, err=%v", secResp, err)
	}

	metricsText := string(shard2Leader.node.operations.renderMetrics())
	for _, want := range []string{
		`hitch_store_apply_precheck_total{outcome="condition_failed"}`,
		`hitch_store_apply_precheck_total{outcome="noop_delete"}`,
		`hitch_store_apply_precheck_total{outcome="fallthrough_terminal"}`,
		`hitch_store_apply_precheck_total{outcome="fallthrough_min_after_ts"}`,
		`hitch_store_apply_precheck_total{outcome="fallthrough_intent"}`,
		`hitch_store_read_barrier_duration_seconds_count{operation="apply_precheck",outcome="ok"}`,
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metricsText)
		}
	}
}
