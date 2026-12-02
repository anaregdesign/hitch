package node

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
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
	before := &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition(7, []byte("b")), End: mvcc.PhysicalPosition(8, nil)}
	batch, remaining := recoveryRangeKeys(7, before, keys)
	if !reflect.DeepEqual(batch, keys) || len(remaining) != 0 {
		t.Fatalf("original range did not group the manifest: %q, %q", batch, remaining)
	}
	left := &cluster.PhysicalKeyRange{Start: before.Start, End: mvcc.PhysicalPosition(7, []byte("m"))}
	batch, remaining = recoveryRangeKeys(7, left, keys)
	if !reflect.DeepEqual(batch, keys[:1]) || !reflect.DeepEqual(remaining, keys[1:]) {
		t.Fatalf("changed bounds did not separate the manifest at its split key: %q, %q", batch, remaining)
	}
}

func TestRecoveryQueueBoundsAndShardFairness(t *testing.T) {
	var recovery recoveryState
	recovery.prepare()
	first, second := new(raftReplica), new(raftReplica)
	for i := 1; i <= recoveryShardLimit; i++ {
		recovery.schedule(recoveryTask{replica: first, txn: &cluster.TxnRef{StartTs: uint64(i)}, source: recoveryDecision})
	}
	recovery.schedule(recoveryTask{replica: first, txn: &cluster.TxnRef{StartTs: 1}, source: recoveryScan})
	recovery.schedule(recoveryTask{replica: first, txn: &cluster.TxnRef{StartTs: recoveryShardLimit}, source: recoveryScan})
	recovery.schedule(recoveryTask{replica: second, txn: &cluster.TxnRef{StartTs: 10}, source: recoveryScan})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var running []recoveryTask
	for i, want := range append(make([]*raftReplica, recoveryShardWorkers), second) {
		if want == nil {
			want = first
		}
		task, ok := recovery.next(ctx)
		if !ok || task.replica != want {
			t.Fatalf("dispatch %d: got %+v, expected shard %p", i, task, want)
		}
		running = append(running, task)
	}
	recovery.finishTurn(running[0], false, nil)
	if task, ok := recovery.next(ctx); !ok || task.replica != first || task.txn.StartTs != recoveryShardWorkers+1 {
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
		recovery.schedule(recoveryTask{replica: new(raftReplica), txn: &cluster.TxnRef{StartTs: 99}, source: recoveryDecision})
	}
	if len(recovery.active) != recoveryQueueLimit-recoveryWorkers {
		t.Fatalf("prompt notifications did not leave room for a scan: active=%d", len(recovery.active))
	}
	for i := 0; i <= recoveryWorkers; i++ {
		recovery.schedule(recoveryTask{replica: new(raftReplica), txn: &cluster.TxnRef{StartTs: 99}, source: recoveryScan})
	}
	if len(recovery.active) != recoveryQueueLimit || len(recovery.queue)+len(running) != recoveryQueueLimit ||
		recovery.queued[recoveryScan][recoveryFull] == 0 {
		t.Fatalf("unbounded Store queue: active=%d queue=%d running=%d", len(recovery.active), len(recovery.queue), len(running))
	}
}

func TestRecoveryYieldsBetweenRangesAndKeepsProgressAcrossRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	instance, primary, target := openRecoveryTestPrimary(t, ctx)
	txn := &cluster.TxnRef{ClusterIncarnation: target.ClusterIncarnation, KeyspaceId: 1, StartTs: 1,
		PrimaryKey: []byte("a"), CoordinatorId: "gateway"}
	keys := [][]byte{txn.PrimaryKey}
	for key := byte('b'); key <= 'z'; key++ {
		keys = append(keys, []byte{key})
	}
	prepareRecoveryTestPrimary(t, ctx, primary.raft, target, txn, keys)
	commitRecoveryTestPrimary(t, ctx, primary.raft, target, txn)
	endpoint := &cluster.StoreEndpoint{StoreId: 2, Origin: "https://recovery.test"}
	remote := &recoveryTestPeer{incarnation: target.ClusterIncarnation, endpoint: endpoint, calls: make(chan byte, 8)}
	remote.stall.Store(true)
	mux := http.NewServeMux()
	mux.Handle(clusterv1connect.NewPlacementServiceHandler(remote))
	mux.Handle(clusterv1connect.NewTransactionServiceHandler(remote))
	server := httptest.NewServer(mux)
	defer server.Close()
	fixturePeer := &storePeer{storeID: endpoint.StoreId, origin: endpoint.Origin,
		placement: clusterv1connect.NewPlacementServiceClient(server.Client(), server.URL),
		txn:       clusterv1connect.NewTransactionServiceClient(server.Client(), server.URL)}
	instance.storePeers = map[uint64]*storePeer{endpoint.StoreId: fixturePeer}
	instance.seedStores = []*storePeer{fixturePeer}

	r := &instance.txnRecovery
	r.prepare()
	other := new(raftReplica)
	schedule := func(replica *raftReplica, transaction *cluster.TxnRef) {
		r.schedule(recoveryTask{replica: replica, txn: transaction, source: recoveryDecision, queuedAt: time.Now()})
	}
	next := func(want *raftReplica) recoveryTask {
		t.Helper()
		task, ok := r.next(ctx)
		if !ok || task.replica != want {
			t.Fatalf("got %+v, expected shard %p", task, want)
		}
		return task
	}
	schedule(primary, txn)
	schedule(other, &cluster.TxnRef{StartTs: 2})
	task := next(primary)
	more, err := instance.recoverTransaction(&task)
	if !more || err != nil || task.progress.resolved != 1 {
		t.Fatalf("one turn did not stop after the first owning range: more=%t progress=%d err=%v", more, task.progress.resolved, err)
	}
	if len(remote.calls) != 1 || <-remote.calls != 'b' {
		t.Fatal("one turn advanced more than the first participant")
	}
	r.finishTurn(task, more, err)
	r.finishTurn(next(other), false, nil)
	task = next(primary)
	if task.progress.resolved != 1 {
		t.Fatal("requeued transaction lost its acknowledged prefix")
	}
	type result struct {
		task recoveryTask
		more bool
		err  error
	}
	stalled := make(chan result, 1)
	go func(task recoveryTask) {
		more, err := instance.recoverTransaction(&task)
		stalled <- result{task: task, more: more, err: err}
	}(task)
	select {
	case key := <-remote.calls:
		if key != 'c' {
			t.Fatalf("stalled turn retried an acknowledged key: %q", key)
		}
	case <-ctx.Done():
		t.Fatal("stalled participant was never contacted")
	}
	schedule(other, &cluster.TxnRef{StartTs: 3})
	r.finishTurn(next(other), false, nil)
	select {
	case result := <-stalled:
		if !result.more || connect.CodeOf(result.err) != connect.CodeDeadlineExceeded || result.task.progress.resolved != 1 {
			t.Fatalf("stalled range did not yield with its acknowledged prefix: %+v", result)
		}
		r.finishTurn(result.task, result.more, result.err)
	case <-ctx.Done():
		t.Fatal("stalled participant exhausted the Store recovery turn budget")
	}
	remote.stall.Store(false)
	task = next(primary)
	more, err = instance.recoverTransaction(&task)
	if !more || err != nil || task.progress.resolved != 2 {
		t.Fatalf("retry did not resume from its unresolved participant: more=%t progress=%d err=%v", more, task.progress.resolved, err)
	}
	newTarget := proto.CloneOf(task.progress.target)
	newTarget.RangeEpoch++
	task.progress.bind(task.progress.term, newTarget)
	if task.progress.resolved != 0 {
		t.Fatal("recovery progress survived a primary ownership change")
	}
}

type recoveryTestPeer struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	clusterv1connect.UnimplementedTransactionServiceHandler
	incarnation []byte
	endpoint    *cluster.StoreEndpoint
	stall       atomic.Bool
	calls       chan byte
}

func (p *recoveryTestPeer) LookupShard(_ context.Context, req *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
	key := req.Msg.PhysicalKey[4]
	route := &cluster.ShardRoute{
		Target:   &cluster.ShardTarget{ShardId: uint64(key), RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: p.incarnation},
		Range:    &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition(1, []byte{key}), End: mvcc.PhysicalPosition(1, []byte{key + 1})},
		Replicas: []*cluster.ShardReplica{{ReplicaId: 2, Store: p.endpoint}}, LeaderReplicaId: 2,
	}
	return connect.NewResponse(&cluster.LookupShardResponse{Route: route}), nil
}

func (p *recoveryTestPeer) ResolveLocks(ctx context.Context, req *connect.Request[cluster.ResolveLocksRequest]) (*connect.Response[cluster.ResolveLocksResponse], error) {
	if len(req.Msg.Keys) != 1 {
		return nil, rpcError(connect.CodeInvalidArgument, "wrong fixture participant range")
	}
	key := req.Msg.Keys[0][0]
	p.calls <- key
	if key == 'c' && p.stall.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return connect.NewResponse(&cluster.ResolveLocksResponse{}), nil
}

func TestRecoveryTerminalStatusUsesExactAppliedDecision(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	instance, local, target := openRecoveryTestPrimary(t, ctx)
	group := local.raft
	store := instance.storeCaller(ctx)
	coordinator := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: identity.CoordinatorRole, ID: "coordinator"})
	txn := &cluster.TxnRef{ClusterIncarnation: target.ClusterIncarnation, KeyspaceId: 1, StartTs: 1,
		PrimaryKey: []byte("primary"), CoordinatorId: "coordinator"}
	request := &cluster.GetPrimaryStatusRequest{Target: target, Transaction: txn}
	prepareRecoveryTestPrimary(t, ctx, group, target, txn, [][]byte{[]byte("primary"), []byte("secondary")})
	if _, err := instance.GetPrimaryStatus(store, connect.NewRequest(request)); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("pending primary bypassed the missing catalog: %v", err)
	}
	commitRecoveryTestPrimary(t, ctx, group, target, txn)
	if reply, err := instance.GetPrimaryStatus(store, connect.NewRequest(request)); err != nil || reply.Msg.GetStatus().GetCommitted().GetCommitTs() != 2 {
		t.Fatalf("exact terminal primary required the missing catalog: %v, %v", reply, err)
	}
	if _, err := instance.GetPrimaryStatus(coordinator, connect.NewRequest(request)); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("coordinator unexpectedly skipped the catalog: %v", err)
	}
	changed := proto.CloneOf(request)
	changed.Transaction.CoordinatorId = "different-coordinator"
	if _, err := instance.GetPrimaryStatus(coordinator, connect.NewRequest(changed)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("coordinator looked up a transaction bound to a different identity: %v", err)
	}
	if _, err := instance.GetPrimaryStatus(store, connect.NewRequest(changed)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("looked up a mismatched transaction as terminal: %v", err)
	}
	if instance.txnRecovery.statusTerminal.Load() != 1 || instance.txnRecovery.statusFenced.Load() != 1 {
		t.Fatal("recovery status path counters did not distinguish the real lookup paths")
	}
}

func openRecoveryTestPrimary(t *testing.T, ctx context.Context) (*Node, *raftReplica, *cluster.ShardTarget) {
	t.Helper()
	dir := t.TempDir()
	target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("test incarnation")}
	db, err := mvcc.Open(filepath.Join(dir, "data"), target, &cluster.PhysicalKeyRange{}, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	group, err := consensus.Open(consensus.Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: db.Apply, RecoverApplied: func() (uint64, error) { return db.Applied(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	campaignForMetricsTest(t, ctx, group)
	local := &raftReplica{raft: group, shardState: db, replicaID: 1}
	instance := &Node{ctx: ctx, cfg: config.Config{StoreID: 1, Incarnation: target.ClusterIncarnation}, replicas: map[uint64]*raftReplica{2: local}}
	return instance, local, target
}

func prepareRecoveryTestPrimary(t *testing.T, ctx context.Context, group *consensus.Replica,
	target *cluster.ShardTarget, txn *cluster.TxnRef, keys [][]byte,
) {
	t.Helper()
	prepare, err := mvcc.PrewriteCommand(&cluster.PrewriteRequest{
		Target: target, Transaction: txn,
		Primary: &cluster.PrimaryPrewrite{ParticipantKeys: keys},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: txn.PrimaryKey,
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
}

func commitRecoveryTestPrimary(t *testing.T, ctx context.Context, group *consensus.Replica, target *cluster.ShardTarget, txn *cluster.TxnRef) {
	t.Helper()
	commit, err := mvcc.FinishPrimaryCommand(&cluster.FinishPrimaryRequest{Target: target, Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 2}}}, false)
	if err != nil {
		t.Fatal(err)
	}
	result, err := group.Propose(ctx, commit)
	if err != nil {
		t.Fatal(err)
	}
	finished, err := mvcc.DecodeFinishPrimary(result)
	if err != nil || finished.GetStatus().GetCommitted() == nil {
		t.Fatalf("did not commit primary: %v, %v", finished, err)
	}
}
