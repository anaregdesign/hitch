package node

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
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
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func TestRecoveryBatchesOnlyKeysOwnedByCurrentRange(t *testing.T) {
	keys := [][]byte{[]byte("b"), []byte("m"), []byte("z")}
	before := &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("ks7", []byte("b")), End: mvcc.PhysicalPosition("ks8", nil)}
	batch, remaining := recoveryRangeKeys("ks7", before, keys)
	if !reflect.DeepEqual(batch, keys) || len(remaining) != 0 {
		t.Fatalf("original range did not group the manifest: %q, %q", batch, remaining)
	}
	left := &cluster.PhysicalKeyRange{Start: before.Start, End: mvcc.PhysicalPosition("ks7", []byte("m"))}
	batch, remaining = recoveryRangeKeys("ks7", left, keys)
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
		`hitch_store_recovery_admissions_total{source="decision",outcome="queued"} 16`,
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

func TestRecoveryCanQueueAFullBatchDuringResolution(t *testing.T) {
	var r recoveryState
	r.prepare()
	shard := new(raftReplica)
	now := time.Now()
	add := func(i int, source recoverySource) {
		r.schedule(recoveryTask{replica: shard, source: source, queuedAt: now,
			txn: &cluster.TxnRef{StartTs: uint64(i)}})
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for i := 1; i <= recoveryBatch; i++ {
		add(i, recoveryDecision)
	}
	first := r.nextBatch(ctx)
	if len(first) != recoveryBatch || needsRecoveryRefill(first) {
		t.Fatalf("first batch of %d should need no scan", len(first))
	}
	for i := recoveryBatch + 1; i <= 2*recoveryBatch; i++ {
		add(i, recoveryDecision)
	}
	if len(r.queue) != recoveryBatch || r.queued[recoveryDecision][recoveryFull] != 0 {
		t.Fatalf("second batch blocked with %d waiting", len(r.queue))
	}
	add(2*recoveryBatch+1, recoveryDecision)
	if !needsRecoveryRefill(first) || needsRecoveryRefill(first) {
		t.Fatal("overflow must request one refill")
	}
	add(2*recoveryBatch+1, recoveryScan)
	for _, task := range first {
		r.finishTurn(task, false, nil)
	}
	second := r.nextBatch(ctx)
	if len(second) != recoveryBatch || needsRecoveryRefill(second) {
		t.Fatal("lost second batch")
	}
	for _, task := range second {
		r.finishTurn(task, false, nil)
	}
	last := r.nextBatch(ctx)
	if len(last) != 1 || !needsRecoveryRefill(last) || last[0].txn.StartTs != 2*recoveryBatch+1 {
		t.Fatal("lost reserved scan or continuation")
	}
}

func TestRecoveryYieldsBetweenRangesAndKeepsProgressAcrossRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	instance, primary, target := openRecoveryTestPrimary(t, ctx)
	txn := &cluster.TxnRef{ClusterIncarnation: target.ClusterIncarnation, Keyspace: "default", StartTs: 1,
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
	ks, logical, ok := mvcc.SplitPhysicalPosition(req.Msg.PhysicalKey)
	if !ok || len(logical) == 0 {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid physical key")
	}
	key := logical[0]
	route := &cluster.ShardRoute{
		Target:   &cluster.ShardTarget{ShardId: uint64(key), RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: p.incarnation},
		Range:    &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition(ks, []byte{key}), End: mvcc.PhysicalPosition(ks, []byte{key + 1})},
		Replicas: []*cluster.ShardReplica{{ReplicaId: 2, Store: p.endpoint}}, LeaderReplicaId: 2,
	}
	return connect.NewResponse(&cluster.LookupShardResponse{Route: route}), nil
}

func (p *recoveryTestPeer) ResolveLocks(ctx context.Context, req *connect.Request[cluster.ResolveLocksRequest]) (*connect.Response[cluster.ResolveLocksResponse], error) {
	if len(req.Msg.GetEntries()) != 1 || len(req.Msg.Entries[0].GetKeys()) != 1 {
		return nil, rpcError(connect.CodeInvalidArgument, "wrong fixture participant range")
	}
	key := req.Msg.Entries[0].Keys[0][0]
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
	txn := &cluster.TxnRef{ClusterIncarnation: target.ClusterIncarnation, Keyspace: "default", StartTs: 1,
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

func TestRecoveryCompletionAfterProposalDeadline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
	}{
		{"single", 1},
		{"batch", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			type durableApply struct {
				index uint64
				err   error
			}
			armed, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			applied := make(chan durableApply, 1)
			var command []byte
			var observations []recoveryTrialEvent
			instance, primary, target := openRecoveryTestPrimaryWith(t, ctx, &appliedTrialConfig{
				observeApplied: func(_ uint64, index uint64, data, result []byte) {
					select {
					case <-armed:
					default:
						return
					}
					if bytes.Equal(data, command) {
						applied <- durableApply{index, mvcc.CheckOutcome(result)}
						// Hold the Raft reply, not the durable application.
						<-release
					}
				},
				observeRecovery: func(event recoveryTrialEvent) {
					if event.Operation == "recovery_completion" {
						observations = append(observations, event)
					}
				},
			})
			propose := func(data []byte, err error) []byte {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
				result, err := primary.raft.Propose(ctx, data)
				if err != nil {
					t.Fatal(err)
				}
				if err := mvcc.CheckOutcome(result); err != nil {
					t.Fatal(err)
				}
				return result
			}
			state, err := primary.raft.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			tasks, txns := make([]recoveryTask, tc.count), make([]*cluster.TxnRef, tc.count)
			for i := range tasks {
				txn := &cluster.TxnRef{ClusterIncarnation: target.ClusterIncarnation, Keyspace: "default", StartTs: uint64(1 + 2*i),
					PrimaryKey: []byte{byte('a' + i)}, CoordinatorId: "gateway"}
				key := []byte{byte('x' + i)}
				prepareRecoveryTestPrimary(t, ctx, primary.raft, target, txn, [][]byte{txn.PrimaryKey, key})
				result := propose(mvcc.PrewriteCommand(&cluster.PrewriteRequest{
					Target: target, Transaction: txn,
					WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: key,
						Operation: &kv.Mutation_PutValue{PutValue: []byte("value")}}}},
				}))
				if prepared, err := mvcc.DecodePrewrite(result); err != nil || prepared.GetPrepared() == nil {
					t.Fatalf("secondary prewrite not applied: %v, %v", prepared, err)
				}
				if i == 0 {
					commitRecoveryTestPrimary(t, ctx, primary.raft, target, txn)
				} else {
					propose(mvcc.FinishPrimaryCommand(&cluster.FinishPrimaryRequest{Target: target, Transaction: txn,
						Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{
							Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR,
						}}}, false))
				}
				status, err := primary.shardState.TerminalPrimary(ctx, target, txn)
				if err != nil {
					t.Fatal(err)
				}
				propose(mvcc.ResolveCommand(mvcc.SingleResolveRequest(target, txn, [][]byte{key}), status))
				work, err := primary.shardState.FindRecoveryWork(ctx, target, txn)
				if err != nil || work == nil || len(work.Keys) != 1 {
					t.Fatalf("missing recovery work before completion: %v, %v", work, err)
				}
				txns[i] = txn
				tasks[i] = recoveryTask{replica: primary, txn: txn, source: recoveryDecision, queuedAt: time.Now(),
					retryAfter: time.Now(), progress: recoveryProgress{term: state.GetTerm(), target: target, resolved: 1}}
			}
			if tc.count == 1 {
				command, err = mvcc.RecoveryCompleteCommand(target, txns[0])
			} else {
				command, err = mvcc.BatchRecoveryCompleteCommand(target, txns)
			}
			if err != nil {
				t.Fatal(err)
			}
			close(armed)
			recover := func(tasks []recoveryTask) []recoveryBatchResult {
				if tc.count > 1 {
					return instance.recoverTransactionBatch(tasks)
				}
				more, err := instance.recoverTransaction(&tasks[0])
				return []recoveryBatchResult{{more, err}}
			}
			returned := make(chan []recoveryBatchResult, 1)
			go func() { returned <- recover(tasks) }()
			var proof durableApply
			select {
			case proof = <-applied:
				if proof.err != nil || proof.index == 0 {
					t.Fatalf("completion did not durably apply: %+v", proof)
				}
			case <-ctx.Done():
				t.Fatal("completion never applied")
			}
			select {
			case results := <-returned:
				for _, got := range results {
					if !got.more || !errors.Is(got.err, context.DeadlineExceeded) {
						t.Fatalf("ambiguous apply did not earn a confirmation turn: %+v", got)
					}
				}
			case <-ctx.Done():
				t.Fatal("proposal did not return on its own deadline")
			}
			for _, txn := range txns {
				if work, err := primary.shardState.FindRecoveryWork(ctx, target, txn); err != nil || work != nil {
					t.Fatalf("durably completed work remains: %v, %v", work, err)
				}
			}
			if instance.RecoveryStats().Completed != 0 || primary.shardState.AppliedIntents() != 0 {
				t.Fatal("progress or completion changed before the confirmation turn")
			}
			unblock()
			stale := append([]recoveryTask(nil), tasks...)
			stale[0].progress.term++
			if tc.count > 1 {
				stale[1].progress.target = proto.CloneOf(target)
				stale[1].progress.target.RangeEpoch++
			}
			for _, got := range recover(stale) {
				if got.more || got.err != nil {
					t.Fatalf("stale completion did not retire: %+v", got)
				}
			}
			if got := instance.RecoveryStats().Completed; got != 0 {
				t.Fatalf("stale term or target counted %d completions", got)
			}
			for range 2 {
				for _, got := range recover(tasks) {
					if got.more || got.err != nil {
						t.Fatalf("already completed work did not retire: %+v", got)
					}
				}
			}
			if done := instance.RecoveryStats().Completed; done != uint64(tc.count) || len(observations) != tc.count {
				t.Fatalf("want exactly %d confirmations: counter=%d observations=%v", tc.count, done, observations)
			}
			for i, event := range observations {
				if !proto.Equal(event.Txn, txns[i]) || event.Count != tasks[i].progress.resolved || event.Err != nil ||
					!tasks[i].retryAfter.IsZero() {
					t.Fatalf("incorrect completion observation: %+v", event)
				}
			}
			select {
			case extra := <-applied:
				t.Fatalf("confirmation re-proposed completion: %+v", extra)
			default:
			}
			t.Logf("durable index %d, proposal reply deadline exceeded, %d missing manifests, exactly %d completion observations",
				proof.index, tc.count, tc.count)
		})
	}
}

func openRecoveryTestPrimary(t *testing.T, ctx context.Context) (*Node, *raftReplica, *cluster.ShardTarget) {
	t.Helper()
	return openRecoveryTestPrimaryWith(t, ctx, nil)
}

func openRecoveryTestPrimaryWith(t *testing.T, ctx context.Context, trial *appliedTrialConfig) (*Node, *raftReplica, *cluster.ShardTarget) {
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
		Apply: trial.apply(2, db.Apply), RecoverApplied: func() (uint64, error) { return db.Applied(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	campaignForMetricsTest(t, ctx, group)
	local := &raftReplica{raft: group, shardState: db, replicaID: 1}
	instance := &Node{ctx: ctx, cfg: config.Config{KeyspaceGrants: testGrants("coordinator", "crashed-coordinator"), StoreID: 1, Incarnation: target.ClusterIncarnation},
		replicas: map[uint64]*raftReplica{2: local}, privateAppliedTrial: trial}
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

func TestOrphanSecondaryIntentExpiresAbsentPrimaryAndFencesLatePrewrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()

	incarnation := []byte("test incarnation")
	primaryBounds := &cluster.PhysicalKeyRange{End: mvcc.PhysicalPosition("default", []byte("m"))}
	secondaryBounds := &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("default", []byte("m"))}
	primaryTarget := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: incarnation}
	secondaryTarget := &cluster.ShardTarget{ShardId: 3, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: incarnation}

	openShard := func(target *cluster.ShardTarget, bounds *cluster.PhysicalKeyRange) *raftReplica {
		dir := t.TempDir()
		db, err := mvcc.Open(filepath.Join(dir, "data"), target, bounds, telemetry.TarpDatabase{})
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
		return &raftReplica{raft: group, shardState: db, replicaID: 1}
	}

	primary := openShard(primaryTarget, primaryBounds)
	secondary := openShard(secondaryTarget, secondaryBounds)
	endpoint := &cluster.StoreEndpoint{StoreId: 1, Origin: "https://local.test"}
	catalogState, err := catalog.Open(filepath.Join(t.TempDir(), "catalog"), incarnation, false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = catalogState.Close() })
	if err := catalogState.BootstrapTopology(incarnation, []*cluster.ShardRoute{
		{Target: primaryTarget, Range: primaryBounds, LeaderReplicaId: 1, Replicas: []*cluster.ShardReplica{{ReplicaId: 1, Store: endpoint}}},
		{Target: secondaryTarget, Range: secondaryBounds, LeaderReplicaId: 1, Replicas: []*cluster.ShardReplica{{ReplicaId: 1, Store: endpoint}}},
	}, []*cluster.StoreEndpoint{endpoint}); err != nil {
		t.Fatal(err)
	}
	instance := &Node{
		ctx: ctx,
		cfg: config.Config{KeyspaceGrants: testGrants("coordinator", "crashed-coordinator"),
			StoreID:                      1,
			DataDir:                      t.TempDir(),
			Incarnation:                  incarnation,
			ResolveTerminalIntentsOnRead: true,
			BatchTerminalResolution:      true,
		},
		catalog: catalogState,
		replicas: map[uint64]*raftReplica{
			2: primary,
			3: secondary,
		},
	}
	instance.txnRecovery.prepare()

	txn := &cluster.TxnRef{
		ClusterIncarnation: incarnation,
		Keyspace:           "default",
		StartTs:            7,
		PrimaryKey:         []byte("a"),
		CoordinatorId:      "crashed-coordinator",
	}
	secondaryPrewrite, err := mvcc.PrewriteCommand(&cluster.PrewriteRequest{
		Target:      secondaryTarget,
		Transaction: txn,
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: []byte("z"), Operation: &kv.Mutation_PutValue{PutValue: []byte("orphan")}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := secondary.raft.Propose(ctx, secondaryPrewrite); err != nil {
		t.Fatal(err)
	}
	if secondary.shardState.AppliedIntents() != 1 {
		t.Fatalf("expected 1 secondary intent, got %d", secondary.shardState.AppliedIntents())
	}

	var cursor recoveryCursor
	instance.scanRecovery(ctx, secondary, &cursor)
	if len(instance.txnRecovery.secondaryQueue) != 0 {
		t.Fatal("fresh secondary intent should wait for orphan grace window before probing")
	}

	// Simulate orphan grace elapsed on secondary; first probe starts primary lease without expiring yet.
	instance.txnRecovery.mu.Lock()
	instance.txnRecovery.secondaryObserved[leaseKey{replica: secondary, startTs: txn.StartTs}] = time.Now().Add(-2 * secondaryOrphanGrace)
	instance.txnRecovery.mu.Unlock()
	cursor.intentAfter = nil
	instance.scanRecovery(ctx, secondary, &cursor)
	tasks, ok := instance.txnRecovery.nextSecondaryBatch(ctx)
	if !ok || len(tasks) != 1 {
		t.Fatalf("expected 1 queued orphan secondary task, got %v", tasks)
	}
	instance.recoverSecondaryBatch(tasks)
	instance.txnRecovery.finishSecondaryBatch(tasks)
	if secondary.shardState.AppliedIntents() != 1 {
		t.Fatal("orphan secondary intent resolved before primaryLease elapsed")
	}

	// Simulate primaryLease elapsed on primary in the same (term, rangeEpoch).
	instance.txnRecovery.mu.Lock()
	obsKey := leaseKey{replica: primary, startTs: txn.StartTs}
	obs := instance.txnRecovery.observed[obsKey]
	obs.expiresAt = time.Now().Add(-time.Millisecond)
	instance.txnRecovery.observed[obsKey] = obs
	instance.txnRecovery.mu.Unlock()

	cursor.intentAfter = nil
	instance.scanRecovery(ctx, secondary, &cursor)
	tasks, ok = instance.txnRecovery.nextSecondaryBatch(ctx)
	if !ok || len(tasks) != 1 {
		t.Fatalf("expected orphan secondary task re-queued after lease expiry, got %v", tasks)
	}
	instance.recoverSecondaryBatch(tasks)
	instance.txnRecovery.finishSecondaryBatch(tasks)

	if secondary.shardState.AppliedIntents() != 0 {
		t.Fatalf("expected orphan secondary intent cleared after primary expiry, got %d", secondary.shardState.AppliedIntents())
	}
	terminal, err := primary.shardState.TerminalPrimary(ctx, primaryTarget, txn)
	if err != nil || terminal.GetRolledBack() == nil {
		t.Fatalf("expected primary durably rolled back, got %v, %v", terminal, err)
	}

	// Verify late Prewrite(Primary) from a delayed network packet is fenced with CodeAborted.
	coordinatorCtx := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{
		Role: identity.CoordinatorRole,
		ID:   "crashed-coordinator",
	})
	_, err = instance.Prewrite(coordinatorCtx, connect.NewRequest(&cluster.PrewriteRequest{
		Target:      primaryTarget,
		Transaction: txn,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("a"), []byte("z")}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: []byte("a"), Operation: &kv.Mutation_PutValue{PutValue: []byte("late")}}},
		},
	}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("expected late primary prewrite to fail with CodeAborted, got %v", err)
	}

	// Verify reader sees zero partial commit on secondary.
	got, err := instance.Get(coordinatorCtx, connect.NewRequest(&cluster.GetRequest{
		Target:  secondaryTarget,
		Request: &kv.GetRequest{Keyspace: "default", Key: []byte("z")},
	}))
	if err != nil || got.Msg.GetResponse().GetRecord() != nil {
		t.Fatalf("expected clean empty read on secondary after orphan recovery, got %v, %v", got, err)
	}
}
