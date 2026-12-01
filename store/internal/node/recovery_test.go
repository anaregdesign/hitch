package node

import (
	"bytes"
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func TestRecoveryBatchesOnlyKeysOwnedByCurrentRange(t *testing.T) {
	keys := [][]byte{[]byte("b"), []byte("m"), []byte("z")}
	before := &cluster.PhysicalKeyRange{Start: mvcc.Address(7, []byte("b")), End: mvcc.Address(8, nil)}
	batch, remaining := recoveryRangeKeys(7, before, keys)
	if !reflect.DeepEqual(batch, keys) || len(remaining) != 0 {
		t.Fatalf("original range did not group the manifest: %q, %q", batch, remaining)
	}
	left := &cluster.PhysicalKeyRange{Start: before.Start, End: mvcc.Address(7, []byte("m"))}
	batch, remaining = recoveryRangeKeys(7, left, keys)
	if !reflect.DeepEqual(batch, keys[:1]) || !reflect.DeepEqual(remaining, keys[1:]) {
		t.Fatalf("changed bounds did not separate the manifest at its split key: %q, %q", batch, remaining)
	}
}

func TestRecoveryQueueBoundsAndShardFairness(t *testing.T) {
	var recovery recoveryState
	recovery.prepare()
	first, second := new(shard), new(shard)
	for i := 1; i <= recoveryShardLimit; i++ {
		recovery.schedule(recoveryTask{group: first, txn: &cluster.TxnRef{StartTs: uint64(i)}, source: recoveryDecision})
	}
	recovery.schedule(recoveryTask{group: first, txn: &cluster.TxnRef{StartTs: 1}, source: recoveryScan})
	recovery.schedule(recoveryTask{group: first, txn: &cluster.TxnRef{StartTs: recoveryShardLimit}, source: recoveryScan})
	recovery.schedule(recoveryTask{group: second, txn: &cluster.TxnRef{StartTs: 10}, source: recoveryScan})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var running []recoveryTask
	for i, want := range append(make([]*shard, recoveryShardWorkers), second) {
		if want == nil {
			want = first
		}
		task, ok := recovery.next(ctx)
		if !ok || task.group != want {
			t.Fatalf("dispatch %d: got %+v, expected shard %p", i, task, want)
		}
		running = append(running, task)
	}
	recovery.release(running[0])
	if task, ok := recovery.next(ctx); !ok || task.group != first || task.txn.StartTs != recoveryShardWorkers+1 {
		t.Fatalf("first shard did not resume in order: %+v", task)
	}
	var published bytes.Buffer
	recovery.writeMetrics(&published)
	for _, line := range []string{
		`hitch_store_recovery_admissions_total{source="decision",outcome="queued"} 7`,
		`hitch_store_recovery_admissions_total{source="decision",outcome="full"} 1`,
		`hitch_store_recovery_admissions_total{source="scan",outcome="duplicate"} 1`,
		`hitch_store_recovery_admissions_total{source="scan",outcome="queued"} 2`,
	} {
		if !strings.Contains(published.String(), line+"\n") {
			t.Errorf("missing queue metric %q", line)
		}
	}
	for i := 0; i < recoveryQueueLimit; i++ {
		recovery.schedule(recoveryTask{group: new(shard), txn: &cluster.TxnRef{StartTs: 99}, source: recoveryDecision})
	}
	if len(recovery.active) != recoveryQueueLimit-recoveryWorkers {
		t.Fatalf("prompt notifications did not leave room for a scan: active=%d", len(recovery.active))
	}
	for i := 0; i <= recoveryWorkers; i++ {
		recovery.schedule(recoveryTask{group: new(shard), txn: &cluster.TxnRef{StartTs: 99}, source: recoveryScan})
	}
	if len(recovery.active) != recoveryQueueLimit || len(recovery.queue)+len(running) != recoveryQueueLimit ||
		recovery.queued[recoveryScan][recoveryFull] == 0 {
		t.Fatalf("unbounded Store queue: active=%d queue=%d running=%d", len(recovery.active), len(recovery.queue), len(running))
	}
}

func TestRecoveryTerminalStatusUsesExactAppliedDecision(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	dir := t.TempDir()
	target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("test incarnation")}
	db, err := mvcc.Open(filepath.Join(dir, "data"), target, &cluster.PhysicalKeyRange{}, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	group, err := consensus.Open(consensus.Config{
		ID: 1, Peers: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: db.Apply, RecoverApplied: func() (uint64, error) { return db.Applied(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	campaignForMetricsTest(t, ctx, group)
	local := &shard{group: group, data: db, replicaID: 1}
	instance := &Node{ctx: ctx, cfg: config.Config{StoreID: 1, Incarnation: target.ClusterIncarnation}, groups: map[uint64]*shard{2: local}}
	store := instance.storeCaller(ctx)
	gateway := context.WithValue(ctx, peerKey{}, identity.Identity{Role: identity.GatewayRole})
	txn := &cluster.TxnRef{ClusterIncarnation: target.ClusterIncarnation, KeyspaceId: 1, StartTs: 1,
		PrimaryKey: []byte("primary"), CoordinatorId: "gateway"}
	request := &cluster.GetPrimaryStatusRequest{Target: target, Transaction: txn}
	prepare, err := mvcc.PrewriteCommand(&cluster.PrewriteRequest{
		Target: target, Transaction: txn,
		Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("primary"), []byte("secondary")}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: []byte("primary"),
			Operation: &kv.Mutation_PutValue{PutValue: []byte("value")}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := group.Propose(ctx, prepare)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := mvcc.DecodePrewrite(result)
	if err != nil || prepared.GetPrepared() == nil {
		t.Fatalf("did not prepare primary: %v, %v", prepared, err)
	}
	if _, err := instance.GetPrimaryStatus(store, connect.NewRequest(request)); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("pending primary bypassed the missing catalog: %v", err)
	}
	commit, err := mvcc.FinishPrimaryCommand(&cluster.FinishPrimaryRequest{Target: target, Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 2}}}, false)
	if err != nil {
		t.Fatal(err)
	}
	result, err = group.Propose(ctx, commit)
	if err != nil {
		t.Fatal(err)
	}
	finished, err := mvcc.DecodeFinishPrimary(result)
	if err != nil || finished.GetStatus().GetCommitted() == nil {
		t.Fatalf("did not commit primary: %v, %v", finished, err)
	}
	if reply, err := instance.GetPrimaryStatus(store, connect.NewRequest(request)); err != nil || reply.Msg.GetStatus().GetCommitted().GetCommitTs() != 2 {
		t.Fatalf("exact terminal primary required the missing catalog: %v, %v", reply, err)
	}
	if _, err := instance.GetPrimaryStatus(gateway, connect.NewRequest(request)); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("gateway unexpectedly skipped the catalog: %v", err)
	}
	changed := proto.CloneOf(request)
	changed.Transaction.CoordinatorId = "different gateway"
	if _, err := instance.GetPrimaryStatus(store, connect.NewRequest(changed)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("looked up a mismatched transaction as terminal: %v", err)
	}
	if instance.txnRecovery.statusTerminal.Load() != 1 || instance.txnRecovery.statusFenced.Load() != 1 {
		t.Fatal("recovery status path counters did not distinguish the real lookup paths")
	}
}
