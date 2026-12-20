package node

import (
	"context"
	"path/filepath"
	"sync"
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
	"go.etcd.io/raft/v3/tracker"
)

func TestPrewriteSortedKeyLatchesPreventDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var table keyLatchTable
	keyOrders := [][][]byte{
		{[]byte("z"), []byte("a"), []byte("m")},
		{[]byte("a"), []byte("z"), []byte("m")},
		{[]byte("m"), []byte("z"), []byte("a")},
		{[]byte("m"), []byte("a")},
	}

	var wg sync.WaitGroup
	for worker := range 8 {
		rawKeys := keyOrders[worker%len(keyOrders)]
		mutations := make([]*kv.Mutation, 0, len(rawKeys))
		for _, k := range rawKeys {
			mutations = append(mutations, &kv.Mutation{Key: k, Operation: &kv.Mutation_PutValue{PutValue: []byte("v")}})
		}
		sorted := prewriteLatchKeys(&cluster.PrewriteRequest{
			Transaction: &cluster.TxnRef{Keyspace: "default"},
			WriteSet:    &cluster.TxnWriteSet{Mutations: mutations},
		})
		wg.Go(func() {
			for range 200 {
				release, err := table.acquire(ctx, sorted, nil)
				if err != nil {
					t.Errorf("acquire failed: %v", err)
					return
				}
				release()
			}
		})
	}
	wg.Wait()
}

func TestPrewriteLocalConflictFastFailSkipsRaftProposalAndWakesIntentWaiters(t *testing.T) {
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
		cfg: config.Config{KeyspaceGrants: testGrants("coord-1", "coord-stale", "coord-inline", "coord-holder", "coord-waiter", "coord-contender"),
			StoreID:                      1,
			DataDir:                      t.TempDir(),
			Incarnation:                  incarnation,
			ResolveTerminalIntentsOnRead: true,
			BatchTerminalResolution:      true,
		},
		catalog:                    catalogState,
		replicas:                   map[uint64]*raftReplica{2: primary, 3: secondary},
		prewriteIntentWaitOverride: 2 * time.Second,
	}
	instance.txnRecovery.prepare()

	coordCtx := func(id string) context.Context {
		return context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: identity.CoordinatorRole, ID: id})
	}

	// 1. Commit key "b" at ts=10 on primary shard, then verify a stale Prewrite(startTs=5)
	// fails with CodeAborted WITHOUT advancing the Raft applied index.
	txnCommit := &cluster.TxnRef{
		ClusterIncarnation: incarnation,
		Keyspace:           "default",
		StartTs:            8,
		PrimaryKey:         []byte("b"),
		CoordinatorId:      "coord-1",
	}
	if _, err := instance.Prewrite(coordCtx("coord-1"), connect.NewRequest(&cluster.PrewriteRequest{
		Target:      primaryTarget,
		Transaction: txnCommit,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("b"), []byte("y")}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: []byte("b"), Operation: &kv.Mutation_PutValue{PutValue: []byte("v1")}}},
		},
	})); err != nil {
		t.Fatalf("initial primary prewrite failed: %v", err)
	}
	if _, err := instance.Prewrite(coordCtx("coord-1"), connect.NewRequest(&cluster.PrewriteRequest{
		Target:      secondaryTarget,
		Transaction: txnCommit,
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: []byte("y"), Operation: &kv.Mutation_PutValue{PutValue: []byte("v1-sec")}}},
		},
	})); err != nil {
		t.Fatalf("initial secondary prewrite failed: %v", err)
	}
	if _, err := instance.FinishPrimary(coordCtx("coord-1"), connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target:      primaryTarget,
		Transaction: txnCommit,
		Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 10}},
	})); err != nil {
		t.Fatalf("finish primary commit failed: %v", err)
	}

	appliedBeforeConflict := primary.shardState.Applied()
	_, err = instance.Prewrite(coordCtx("coord-stale"), connect.NewRequest(&cluster.PrewriteRequest{
		Target: primaryTarget,
		Transaction: &cluster.TxnRef{
			ClusterIncarnation: incarnation,
			Keyspace:           "default",
			StartTs:            5,
			PrimaryKey:         []byte("b"),
			CoordinatorId:      "coord-stale",
		},
		Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("b")}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: []byte("b"), Operation: &kv.Mutation_PutValue{PutValue: []byte("stale")}}},
		},
	}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("stale prewrite error = %v, want CodeAborted", err)
	}
	if got := primary.shardState.Applied(); got != appliedBeforeConflict {
		t.Fatalf("stale prewrite advanced Raft applied index from %d to %d; expected 0 Raft proposals", appliedBeforeConflict, got)
	}

	// 2. Secondary key "y" still holds txnCommit's terminal secondary intent (no recovery loop started).
	// A new Prewrite at startTs=12 on "y" must resolve the terminal secondary intent inline and succeed.
	if secondary.shardState.AppliedIntents() != 1 {
		t.Fatalf("expected 1 unresolved secondary intent on y, got %d", secondary.shardState.AppliedIntents())
	}
	txnAfterCommit := &cluster.TxnRef{
		ClusterIncarnation: incarnation,
		Keyspace:           "default",
		StartTs:            12,
		PrimaryKey:         []byte("c"),
		CoordinatorId:      "coord-inline",
	}
	resp, err := instance.Prewrite(coordCtx("coord-inline"), connect.NewRequest(&cluster.PrewriteRequest{
		Target:      secondaryTarget,
		Transaction: txnAfterCommit,
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: []byte("y"), Operation: &kv.Mutation_PutValue{PutValue: []byte("v2-sec")}}},
		},
	}))
	if err != nil || resp.Msg.GetPrepared() == nil {
		t.Fatalf("prewrite with inline terminal secondary resolution failed: %v, %v", resp, err)
	}

	// 3. Intent-wait wakeup: prepare txnHolder on "d", start concurrent Prewrite(txnWaiter) on "d",
	// roll back txnHolder after 8ms, and verify txnWaiter wakes up immediately and succeeds.
	txnHolder := &cluster.TxnRef{
		ClusterIncarnation: incarnation,
		Keyspace:           "default",
		StartTs:            20,
		PrimaryKey:         []byte("d"),
		CoordinatorId:      "coord-holder",
	}
	if _, err := instance.Prewrite(coordCtx("coord-holder"), connect.NewRequest(&cluster.PrewriteRequest{
		Target:      primaryTarget,
		Transaction: txnHolder,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("d")}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: []byte("d"), Operation: &kv.Mutation_PutValue{PutValue: []byte("hold")}}},
		},
	})); err != nil {
		t.Fatalf("holder prewrite failed: %v", err)
	}

	type waitResult struct {
		elapsed time.Duration
		resp    *connect.Response[cluster.PrewriteResponse]
		err     error
	}
	waitStarted := make(chan struct{})
	done := make(chan waitResult, 1)
	go func() {
		close(waitStarted)
		started := time.Now()
		r, wErr := instance.Prewrite(coordCtx("coord-waiter"), connect.NewRequest(&cluster.PrewriteRequest{
			Target: primaryTarget,
			Transaction: &cluster.TxnRef{
				ClusterIncarnation: incarnation,
				Keyspace:           "default",
				StartTs:            25,
				PrimaryKey:         []byte("d"),
				CoordinatorId:      "coord-waiter",
			},
			Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("d")}},
			WriteSet: &cluster.TxnWriteSet{
				Mutations: []*kv.Mutation{{Key: []byte("d"), Operation: &kv.Mutation_PutValue{PutValue: []byte("winner")}}},
			},
		}))
		done <- waitResult{elapsed: time.Since(started), resp: r, err: wErr}
	}()
	<-waitStarted
	time.Sleep(2 * time.Millisecond)
	if _, err := instance.FinishPrimary(coordCtx("coord-holder"), connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target:      primaryTarget,
		Transaction: txnHolder,
		Decision: &cluster.FinishPrimaryRequest_Rollback{
			Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR},
		},
	})); err != nil {
		t.Fatalf("holder rollback failed: %v", err)
	}

	res := <-done
	if res.err != nil || res.resp.Msg.GetPrepared() == nil {
		t.Fatalf("waiting prewrite failed after holder rollback: %v, %v", res.resp, res.err)
	}
	if res.elapsed >= 1800*time.Millisecond {
		t.Fatalf("waiting prewrite took %v, expected prompt wakeup before 2s intent-wait timeout", res.elapsed)
	}

	// 4. Stalled intent holder: if txnWaiter still holds "d" past prewriteIntentWaitBudget,
	// a contender fails with CodeAborted without proposing a doomed Prewrite to Raft.
	instance.prewriteIntentWaitOverride = 40 * time.Millisecond
	appliedBeforeStall := primary.shardState.Applied()
	_, err = instance.Prewrite(coordCtx("coord-contender"), connect.NewRequest(&cluster.PrewriteRequest{
		Target: primaryTarget,
		Transaction: &cluster.TxnRef{
			ClusterIncarnation: incarnation,
			Keyspace:           "default",
			StartTs:            30,
			PrimaryKey:         []byte("d"),
			CoordinatorId:      "coord-contender",
		},
		Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("d")}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: []byte("d"), Operation: &kv.Mutation_PutValue{PutValue: []byte("contender")}}},
		},
	}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("stalled-holder contender error = %v, want CodeAborted", err)
	}
	if got := primary.shardState.Applied(); got != appliedBeforeStall {
		t.Fatalf("stalled-holder contender advanced Raft applied index from %d to %d; expected 0 Raft proposals", appliedBeforeStall, got)
	}
}

func TestBeginShutdownEvacuatesLeadership(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", true, "default:7a")
	for _, p := range f.stores[1:4] {
		f.start(p.ID)
	}
	target := f.stores[1]
	for _, shardID := range []uint64{2, 3} {
		cur := f.leader(shardID)
		if cur.ID != target.ID {
			if err := cur.node.localReplica(shardID).raft.TransferLeader(f.ctx, target.ID); err != nil {
				t.Fatalf("prepare leader transfer for shard %d: %v", shardID, err)
			}
			f.wait("target leads shard before shutdown", func() bool {
				return target.node.localReplica(shardID).raft.IsLeader()
			})
		}
	}
	// Ensure both surviving voters are RecentActive on both data shards before shutdown.
	f.wait("followers active on both shards", func() bool {
		for _, shardID := range []uint64{2, 3} {
			st, err := target.node.localReplica(shardID).raft.Status(f.ctx)
			if err != nil {
				return false
			}
			for _, peerID := range []uint64{2, 3} {
				pr, ok := st.Progress[peerID]
				if !ok || !pr.RecentActive || pr.State != tracker.StateReplicate {
					return false
				}
			}
		}
		return true
	})

	target.node.BeginShutdown()

	leaders := make(map[uint64]uint64, 2)
	for _, shardID := range []uint64{2, 3} {
		f.wait("evacuated shard leader elected on surviving voter", func() bool {
			for _, p := range f.stores[2:4] {
				if p.node.localReplica(shardID).raft.IsLeader() {
					leaders[shardID] = p.ID
					return true
				}
			}
			return false
		})
	}
	if leaders[2] == 0 || leaders[2] == target.ID || leaders[3] == 0 || leaders[3] == target.ID {
		t.Fatalf("expected both shards to evacuate off store %d, got %v", target.ID, leaders)
	}
	if leaders[2] == leaders[3] {
		t.Fatalf("expected evacuated data shards to spread across surviving stores, got both on store %d (%v)", leaders[2], leaders)
	}
	placement := clusterv1connect.NewPlacementServiceClient(f.client(target, f.writer), target.origin)
	callCtx, cancel := context.WithTimeout(f.ctx, 500*time.Millisecond)
	defer cancel()
	_, err := placement.AllocateTimestamp(callCtx, connect.NewRequest(&cluster.AllocateTimestampRequest{Count: 1}))
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("AllocateTimestamp after BeginShutdown = %v, want CodeUnavailable", err)
	}
}
