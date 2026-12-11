package node

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestLeaderBalanceSolverCases(t *testing.T) {
	t.Run("3-store 1/1/1 from concentrated and 2/1/0 skew", func(t *testing.T) {
		voters := []uint64{1, 2, 3}
		// Case A: all 3 groups on Store 1 -> transfers 2 Data Shards, keeping Catalog on Store 1.
		concentrated := evaluateLeaderBalance(voters, []leaderGroupModel{
			{GroupID: 1, IsCatalog: true, LeaderStoreID: 1, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 2},
			{GroupID: 2, IsCatalog: false, LeaderStoreID: 1, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 1},
			{GroupID: 3, IsCatalog: false, LeaderStoreID: 1, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 1},
		})
		if concentrated.DataShardsBalanced || concentrated.JointLeadersBalanced {
			t.Fatalf("expected concentrated 3/0/0 to be unbalanced: %+v", concentrated)
		}
		if len(concentrated.Transfers) != 2 {
			t.Fatalf("expected 2 transfers from 3/0/0, got %+v", concentrated.Transfers)
		}
		for _, step := range concentrated.Transfers {
			if step.IsCatalog {
				t.Fatalf("expected Data Shards to move before Catalog, got %+v", concentrated.Transfers)
			}
		}

		// Case B: Data Shards balanced on {1, 2}, Catalog also on 1 (2/1/0 total) -> NOT jointly balanced!
		skewed := evaluateLeaderBalance(voters, []leaderGroupModel{
			{GroupID: 1, IsCatalog: true, LeaderStoreID: 1, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 2},
			{GroupID: 2, IsCatalog: false, LeaderStoreID: 1, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 1},
			{GroupID: 3, IsCatalog: false, LeaderStoreID: 2, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 1},
		})
		if !skewed.DataShardsBalanced || skewed.JointLeadersBalanced {
			t.Fatalf("expected 2/1/0 to have DataShardsBalanced=true, JointLeadersBalanced=false: %+v", skewed)
		}
		if len(skewed.Transfers) != 1 || skewed.Transfers[0].GroupID != 2 || skewed.Transfers[0].ToStoreID != 3 {
			t.Fatalf("expected Data Shard 2 to transfer 1->3, got %+v", skewed.Transfers)
		}

		// Case C: Sampled Data Shard has higher transfer penalty (+4) than Catalog (+2), so Catalog moves instead of resetting split samples.
		sampled := evaluateLeaderBalance(voters, []leaderGroupModel{
			{GroupID: 1, IsCatalog: true, LeaderStoreID: 1, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 2},
			{GroupID: 2, IsCatalog: false, LeaderStoreID: 1, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 4},
			{GroupID: 3, IsCatalog: false, LeaderStoreID: 2, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 4},
		})
		if len(sampled.Transfers) != 1 || !sampled.Transfers[0].IsCatalog || sampled.Transfers[0].ToStoreID != 3 {
			t.Fatalf("expected Catalog to move 1->3 to preserve split samples, got %+v", sampled.Transfers)
		}
	})

	t.Run("3-store 4-group split requires 1/1/1 data shards and 2/1/1 total", func(t *testing.T) {
		voters := []uint64{1, 2, 3}
		// Total is 1/2/1 (looks total-balanced!), but Data Shards are 0/2/1 (Store 1 has Catalog only, Store 2 has 2 Data Shards).
		badData := evaluateLeaderBalance(voters, []leaderGroupModel{
			{GroupID: 1, IsCatalog: true, LeaderStoreID: 1, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 2},
			{GroupID: 2, IsCatalog: false, LeaderStoreID: 2, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 1},
			{GroupID: 3, IsCatalog: false, LeaderStoreID: 2, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 1},
			{GroupID: 4, IsCatalog: false, LeaderStoreID: 3, PlacedStores: voters, EligibleStores: voters, TransferPenalty: 1},
		})
		if badData.DataShardsBalanced || badData.JointLeadersBalanced {
			t.Fatalf("expected 0/2/1 data shards to be unbalanced: %+v", badData)
		}
		if len(badData.Transfers) != 1 || badData.Transfers[0].FromStoreID != 2 || badData.Transfers[0].ToStoreID != 1 {
			t.Fatalf("expected one Data Shard transfer 2->1, got %+v", badData.Transfers)
		}
	})

	t.Run("4-store MoveReplica multi-hop chain and lagged voter guard", func(t *testing.T) {
		voters := []uint64{1, 2, 3, 4}
		// Shard 4 placed on {1, 2, 4}, currently led by Store 1; Store 1 leads Shard 4, Store 2 leads Catalog + Shard 2, Store 3 leads Shard 3, Store 4 leads nothing.
		// Reaching 1/1/1/1 requires a 2-hop chain: Shard 4 (1 -> 4) AND Shard 2 (2 -> 1)!
		chain := evaluateLeaderBalance(voters, []leaderGroupModel{
			{GroupID: 1, IsCatalog: true, LeaderStoreID: 2, PlacedStores: []uint64{1, 2, 3}, EligibleStores: []uint64{1, 2, 3}, TransferPenalty: 2},
			{GroupID: 2, IsCatalog: false, LeaderStoreID: 2, PlacedStores: []uint64{1, 2, 3}, EligibleStores: []uint64{1, 2, 3}, TransferPenalty: 1},
			{GroupID: 3, IsCatalog: false, LeaderStoreID: 3, PlacedStores: []uint64{1, 2, 3}, EligibleStores: []uint64{1, 2, 3}, TransferPenalty: 1},
			{GroupID: 4, IsCatalog: false, LeaderStoreID: 1, PlacedStores: []uint64{1, 2, 4}, EligibleStores: []uint64{1, 2, 4}, TransferPenalty: 1},
		})
		if chain.JointLeadersBalanced || len(chain.Transfers) != 2 {
			t.Fatalf("expected 2-step augmenting chain to reach 1/1/1/1, got %+v", chain)
		}
		// Sink-first ordering: step into empty Store 4 executes first!
		if chain.Transfers[0].GroupID != 4 || chain.Transfers[0].ToStoreID != 4 {
			t.Fatalf("expected sink-first step 1->4 first, got %+v", chain.Transfers)
		}

		// Lagged voter guard: if Store 4 is lagging on Shard 4 (EligibleStores excludes 4), Shard 4 cannot transfer to 4.
		lagged := evaluateLeaderBalance(voters, []leaderGroupModel{
			{GroupID: 1, IsCatalog: true, LeaderStoreID: 1, PlacedStores: []uint64{1, 2, 3}, EligibleStores: []uint64{1, 2, 3}, TransferPenalty: 2},
			{GroupID: 2, IsCatalog: false, LeaderStoreID: 2, PlacedStores: []uint64{1, 2, 3}, EligibleStores: []uint64{1, 2, 3}, TransferPenalty: 1},
			{GroupID: 3, IsCatalog: false, LeaderStoreID: 3, PlacedStores: []uint64{1, 2, 3}, EligibleStores: []uint64{1, 2, 3}, TransferPenalty: 1},
			{GroupID: 4, IsCatalog: false, LeaderStoreID: 1, PlacedStores: []uint64{1, 2, 4}, EligibleStores: []uint64{1, 2}, TransferPenalty: 1},
		})
		if lagged.JointLeadersBalanced || len(lagged.Transfers) != 0 {
			t.Fatalf("expected no useless transfers when Store 4 is lagged: %+v", lagged)
		}
	})
}

func TestLeaderBalanceClusterConvergenceLifecycle(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", true, "default:6d")
	trial := &appliedTrialConfig{
		leaderBalance: &LeaderBalanceOptions{
			Tick:     100 * time.Millisecond,
			Hold:     300 * time.Millisecond,
			Cooldown: 400 * time.Millisecond,
		},
	}
	for id := uint64(1); id <= 3; id++ {
		f.startWith(id, trial, nil)
	}

	// 1. Authz check: non-operator is rejected with 403; operator dry-run succeeds with 200.
	f.call(f.stores[1], f.writer, http.MethodPost, leaderBalancePath, leaderBalanceInput{DryRun: true}, nil, http.StatusForbidden)

	// 2. Converge initial 3-Store cluster to 1/1/1 via operator endpoint on Store 3 (even if Store 3 is a follower!).
	var report leaderBalanceReport
	f.call(f.stores[3], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &report, http.StatusOK)
	if !report.JointLeadersBalanced || !report.DataShardsBalanced || len(report.Stores) != 3 {
		t.Fatalf("expected 1/1/1 balanced layout after operator call, got %+v", report)
	}
	for _, st := range report.Stores {
		if st.TotalLeaders != 1 {
			t.Fatalf("expected every Store to lead 1 group in 1/1/1 steady state, got %+v", report.Stores)
		}
	}

	// 3. Hold foreground active so background auto-rebalancing waits for a quiet window while we manually
	// concentrate all 3 groups onto Store 1, verify dry-run reports imbalance, and verify the lag guard.
	doneForeground := f.stores[1].node.operations.beginForeground()
	for _, groupID := range []uint64{catalogGroupID, 2, 3} {
		owner := f.leader(groupID)
		if owner.ID != 1 {
			var targetReplica uint64
			for _, rep := range owner.node.localReplica(groupID).Route().GetReplicas() {
				if rep.GetStore().GetStoreId() == 1 {
					targetReplica = rep.GetReplicaId()
				}
			}
			if err := owner.node.localReplica(groupID).raft.TransferLeader(f.ctx, targetReplica); err != nil {
				t.Fatalf("concentrate group %d to store 1: %v", groupID, err)
			}
		}
	}
	f.wait("all 3 groups concentrated on Store 1", func() bool {
		return f.leader(catalogGroupID).ID == 1 && f.leader(2).ID == 1 && f.leader(3).ID == 1
	})

	var dryReport leaderBalanceReport
	f.wait("concentrated 3/0/0 steady state replicated on Store 1", func() bool {
		f.call(f.stores[2], f.operator, http.MethodGet, leaderBalancePath, nil, &dryReport, http.StatusOK)
		return !dryReport.JointLeadersBalanced && len(dryReport.PlannedTransfers) == 2
	})

	// Also verify lag guard: pause Raft messages to Store 3 and write an entry so Store 3 has lag > 0; operator stabilization to 1/1/1 must defer (503) rather than transferring to lagged Store 3!
	f.stores[3].pauseRaftMessages.Store(true)
	target2 := f.leader(2).node.localReplica(2).shardState.Target()
	_ = f.apply(2, f.onePhase(target2, []byte("lag-guard"), []byte("v1")))
	var deferredReport leaderBalanceReport
	f.call(f.stores[1], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 400}, &deferredReport, http.StatusServiceUnavailable)
	if deferredReport.JointLeadersBalanced {
		t.Fatalf("expected 1/1/1 balance to defer while Store 3 has replication lag > 0: %+v", deferredReport)
	}
	f.stores[3].pauseRaftMessages.Store(false)
	doneForeground()

	// Background reconciler now sees a quiet window + caught-up Store 3 and converges cleanly to 1/1/1!
	f.wait("background or operator convergence to 1/1/1 after Store 3 catches up", func() bool {
		var check leaderBalanceReport
		f.call(f.stores[2], f.operator, http.MethodGet, leaderBalancePath, nil, &check, http.StatusOK)
		return check.JointLeadersBalanced && check.DataShardsBalanced
	})
	f.wait("all follower replicas observe converged 1/1/1 leaders", func() bool {
		for _, groupID := range []uint64{catalogGroupID, 2, 3} {
			leaderStore := f.leader(groupID)
			wantReplicaID := leaderStore.node.localReplica(groupID).replicaID
			for id := uint64(1); id <= 3; id++ {
				rep := f.stores[id].node.localReplica(groupID)
				if rep == nil || rep.raft.Leader() != wantReplicaID {
					return false
				}
			}
		}
		return true
	})

	// Verify 0 spurious elections once balanced during a quiet observation window.
	electionsBefore := make(map[uint64]uint64, 3)
	for id := uint64(1); id <= 3; id++ {
		for _, r := range f.stores[id].node.localReplicas() {
			electionsBefore[id] += r.raft.OperationalState().Elections
		}
	}
	time.Sleep(900 * time.Millisecond)
	for id := uint64(1); id <= 3; id++ {
		var after uint64
		for _, r := range f.stores[id].node.localReplicas() {
			after += r.raft.OperationalState().Elections
		}
		if after != electionsBefore[id] {
			t.Fatalf("spurious election on Store %d while balanced: before=%d after=%d", id, electionsBefore[id], after)
		}
	}

	// 4. SplitShard (Shard 2 -> Shard 2 + Shard 4) + RegisterStore(4) + MoveReplica(Shard 4 -> Store 4) -> 1/1/1/1 across 4 Stores!
	f.startWith(4, trial, nil)
	catLeader := f.leader(catalogGroupID)
	incarnation := catLeader.node.catalog.Route(2).Target.ClusterIncarnation
	if _, err := f.admin(catLeader, f.operator).SubmitTopologyChange(f.ctx, connect.NewRequest(&cluster.SubmitTopologyChangeRequest{
		Id: &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{0x41}, 16)},
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	})); err != nil {
		t.Fatalf("register store 4: %v", err)
	}

	parentRoute := f.leader(catalogGroupID).node.catalog.Route(2)
	splitID := &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{0x42}, 16)}
	if _, err := f.admin(f.leader(catalogGroupID), f.operator).SubmitTopologyChange(f.ctx, connect.NewRequest(&cluster.SubmitTopologyChangeRequest{
		Id: splitID,
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target:           parentRoute.Target,
			PhysicalSplitKey: mvcc.PhysicalPosition("default", []byte("c")),
		}},
	})); err != nil {
		t.Fatalf("submit split: %v", err)
	}
	f.wait("split shard published", func() bool {
		op, err := f.leader(catalogGroupID).node.catalog.Operation(splitID)
		return err == nil && op.State == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED &&
			len(f.leader(catalogGroupID).node.catalog.ActiveTransitionShards()) == 0
	})

	// On 3 Stores with 4 groups (Catalog + 3 Data Shards), verify DataShardsBalanced (1/1/1) & JointLeadersBalanced (2/1/1)!
	var splitReport leaderBalanceReport
	f.call(f.stores[1], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &splitReport, http.StatusOK)
	if !splitReport.DataShardsBalanced || !splitReport.JointLeadersBalanced {
		t.Fatalf("expected 3-Store 4-group split layout to balance (1/1/1 data, 2/1/1 total), got %+v", splitReport)
	}

	// Move child shard (Shard 4) voter to Store 4 -> cluster converges to 1/1/1/1 across all 4 Stores!
	var childRoute *cluster.ShardRoute
	for _, r := range f.leader(catalogGroupID).node.catalog.Routes() {
		if r.Target.ShardId != 2 && r.Target.ShardId != 3 {
			childRoute = r
			break
		}
	}
	if childRoute == nil {
		t.Fatal("missing split child route")
	}
	moveID := &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{0x43}, 16)}
	if _, err := f.admin(f.leader(catalogGroupID), f.operator).SubmitTopologyChange(f.ctx, connect.NewRequest(&cluster.SubmitTopologyChangeRequest{
		Id: moveID,
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target:             childRoute.Target,
			SourceReplicaId:    childRoute.Replicas[0].ReplicaId,
			DestinationStoreId: 4,
		}},
	})); err != nil {
		t.Fatalf("submit move_replica: %v", err)
	}
	f.wait("move_replica succeeded", func() bool {
		op, err := f.leader(catalogGroupID).node.catalog.Operation(moveID)
		return err == nil && op.State == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED
	})

	var fourStoreReport leaderBalanceReport
	f.call(f.stores[4], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 8000}, &fourStoreReport, http.StatusOK)
	if !fourStoreReport.JointLeadersBalanced || !fourStoreReport.DataShardsBalanced || len(fourStoreReport.Stores) != 4 {
		t.Fatalf("expected 1/1/1/1 across 4 Stores after MoveReplica, got %+v", fourStoreReport)
	}
	for _, st := range fourStoreReport.Stores {
		if st.TotalLeaders != 1 {
			t.Fatalf("expected Store %d to lead exactly 1 group in 4-Store 4-group layout: %+v", st.StoreID, fourStoreReport.Stores)
		}
	}

	// 5. Rolling restart (BeginShutdown + stop + start on Store 2) -> cluster evacuates cleanly and re-converges to 1/1/1/1!
	restarting := f.stores[2]
	restarting.cfg.Bootstrap = false
	restarting.node.BeginShutdown()
	dir2 := restarting.cfg.DataDir
	f.stop(restarting)
	restarting.cfg.DataDir = dir2
	restarting.cfg.Bootstrap = true
	f.startWith(2, trial, nil)

	f.wait("rolling restart Store 2 re-converges to 1/1/1/1", func() bool {
		var check leaderBalanceReport
		f.call(f.stores[1], f.operator, http.MethodGet, leaderBalancePath, nil, &check, http.StatusOK)
		return check.JointLeadersBalanced && check.DataShardsBalanced
	})

	// 6. Unplanned Store crash/failover (stop Store 3 WITHOUT BeginShutdown) -> surviving Stores fail over, then Store 3 restarts and re-converges to 1/1/1/1!
	crashing := f.stores[3]
	crashing.cfg.Bootstrap = false
	dir3 := crashing.cfg.DataDir
	f.stop(crashing)
	f.wait("surviving Stores elect replacements after Store 3 crash", func() bool {
		for _, gid := range []uint64{catalogGroupID, 2, 3, childRoute.Target.ShardId} {
			var found bool
			for _, id := range []uint64{1, 2, 4} {
				if rep := f.stores[id].node.localReplica(gid); rep != nil && rep.raft.IsLeader() {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	})
	crashing.cfg.DataDir = dir3
	crashing.cfg.Bootstrap = true
	f.startWith(3, trial, nil)
	f.wait("post-crash recovery re-converges to 1/1/1/1", func() bool {
		var check leaderBalanceReport
		f.call(f.stores[1], f.operator, http.MethodGet, leaderBalancePath, nil, &check, http.StatusOK)
		return check.JointLeadersBalanced && check.DataShardsBalanced
	})

	// 7. Verify Prometheus metric hitch_store_leader_balance_total is rendered cleanly.
	var foundMetric bool
	for _, id := range []uint64{1, 2, 3, 4} {
		body := string(f.stores[id].node.operations.renderMetrics())
		if strings.Contains(body, "# TYPE hitch_store_leader_balance_total counter\n") &&
			strings.Contains(body, `hitch_store_leader_balance_total{group="`) {
			foundMetric = true
		}
	}
	if !foundMetric {
		t.Fatal("expected hitch_store_leader_balance_total counter in /metrics output")
	}
}
