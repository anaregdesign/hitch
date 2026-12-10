package node

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"go.etcd.io/raft/v3/tracker"
)

const (
	leaderBalancePath            = "/operator/topology/balance-leaders"
	internalLeaderBalancePath    = "/internal/topology/leader-balance"
	defaultLeaderBalanceTimeout  = 8 * time.Second
	maxLeaderBalanceTimeout      = 30 * time.Second
	leaderBalanceStepWait        = 1500 * time.Millisecond
	leaderBalancePollInterval    = 75 * time.Millisecond
	defaultLeaderBalanceTick     = 2 * time.Second
	defaultLeaderBalanceHold     = 15 * time.Second
	defaultLeaderBalanceCooldown = 15 * time.Second
	leaderBalanceLoadWeight      = int64(1_000_000)
)

type leaderGroupModel struct {
	GroupID         uint64   `json:"group_id"`
	IsCatalog       bool     `json:"is_catalog"`
	LeaderStoreID   uint64   `json:"leader_store_id"`
	PlacedStores    []uint64 `json:"placed_stores"`
	EligibleStores  []uint64 `json:"eligible_stores"`
	TransferPenalty int64    `json:"-"`
}

type leaderTransferStep struct {
	GroupID     uint64 `json:"group_id"`
	IsCatalog   bool   `json:"is_catalog"`
	FromStoreID uint64 `json:"from_store_id"`
	ToStoreID   uint64 `json:"to_store_id"`
}

type leaderStoreSummary struct {
	StoreID          uint64   `json:"store_id"`
	TotalLeaders     int      `json:"total_leaders"`
	CatalogLeader    bool     `json:"catalog_leader"`
	DataShardLeaders int      `json:"data_shard_leaders"`
	GroupIDs         []uint64 `json:"group_ids"`
}

type leaderBalancePlan struct {
	VoterStores          []uint64             `json:"voter_stores"`
	Groups               []leaderGroupModel   `json:"groups"`
	Stores               []leaderStoreSummary `json:"stores"`
	CatalogLeaderStore   uint64               `json:"catalog_leader_store"`
	DataShardsBalanced   bool                 `json:"data_shards_balanced"`
	JointLeadersBalanced bool                 `json:"joint_leaders_balanced"`
	Transfers            []leaderTransferStep `json:"planned_transfers,omitempty"`
}

type leaderBalanceInput struct {
	DryRun    bool  `json:"dry_run"`
	TimeoutMs int64 `json:"timeout_ms"`
}

type leaderBalanceReport struct {
	Reason               string               `json:"reason"`
	DryRun               bool                 `json:"dry_run"`
	JointLeadersBalanced bool                 `json:"joint_leaders_balanced"`
	DataShardsBalanced   bool                 `json:"data_shards_balanced"`
	CatalogLeaderStore   uint64               `json:"catalog_leader_store"`
	VoterStores          []uint64             `json:"voter_stores"`
	Stores               []leaderStoreSummary `json:"stores"`
	Groups               []leaderGroupModel   `json:"groups"`
	ExecutedTransfers    []leaderTransferStep `json:"executed_transfers,omitempty"`
	PlannedTransfers     []leaderTransferStep `json:"planned_transfers,omitempty"`
}

type internalLeaderBalanceRequest struct {
	Action        string `json:"action"`
	GroupID       uint64 `json:"group_id,omitempty"`
	TargetStoreID uint64 `json:"target_store_id,omitempty"`
	RequireQuiet  bool   `json:"require_quiet,omitempty"`
}

type internalCatalogSnapshot struct {
	CatalogStoreID    uint64                   `json:"catalog_store_id"`
	CatalogVoters     []uint64                 `json:"catalog_voters"`
	Routes            []*cluster.ShardRoute    `json:"routes"`
	Stores            []*cluster.StoreEndpoint `json:"stores"`
	ActiveTransitions []uint64                 `json:"active_transitions,omitempty"`
}

type internalGroupInspection struct {
	GroupID             uint64   `json:"group_id"`
	IsLeader            bool     `json:"is_leader"`
	LeaderStoreID       uint64   `json:"leader_store_id"`
	Joining             bool     `json:"joining"`
	CanTransferOut      bool     `json:"can_transfer_out"`
	HasSplitSamples     bool     `json:"has_split_samples"`
	CaughtUpVoterStores []uint64 `json:"caught_up_voter_stores,omitempty"`
}

type internalStoreInspection struct {
	StoreID          uint64                    `json:"store_id"`
	Fenced           bool                      `json:"fenced"`
	ForegroundActive bool                      `json:"foreground_active"`
	IdleNanos        int64                     `json:"idle_nanos"`
	Groups           []internalGroupInspection `json:"groups"`
}

type internalTransferResult struct {
	Outcome string `json:"outcome"`
	Reason  string `json:"reason"`
}

type flowEdge struct {
	to   int
	rev  int
	cap  int
	cost int64
}

type flowGraph struct {
	adj [][]flowEdge
}

func newFlowGraph(nodes int) *flowGraph {
	return &flowGraph{adj: make([][]flowEdge, nodes)}
}

func (g *flowGraph) addEdge(from, to, cap int, cost int64) int {
	fwdIdx := len(g.adj[from])
	revIdx := len(g.adj[to])
	g.adj[from] = append(g.adj[from], flowEdge{to: to, rev: revIdx, cap: cap, cost: cost})
	g.adj[to] = append(g.adj[to], flowEdge{to: from, rev: fwdIdx, cap: 0, cost: -cost})
	return fwdIdx
}

func (g *flowGraph) minCostMaxFlow(src, sink, need int) (int, int64) {
	n := len(g.adj)
	dist := make([]int64, n)
	prevNode := make([]int, n)
	prevEdge := make([]int, n)
	inQueue := make([]bool, n)
	queue := make([]int, 0, n*2)

	var totalFlow int
	var totalCost int64
	for totalFlow < need {
		for i := range dist {
			dist[i] = math.MaxInt64
			prevNode[i] = -1
			prevEdge[i] = -1
			inQueue[i] = false
		}
		dist[src] = 0
		queue = append(queue[:0], src)
		inQueue[src] = true
		for head := 0; head < len(queue); head++ {
			u := queue[head]
			inQueue[u] = false
			for i, e := range g.adj[u] {
				if e.cap <= 0 {
					continue
				}
				if dist[u] != math.MaxInt64 && dist[u]+e.cost < dist[e.to] {
					dist[e.to] = dist[u] + e.cost
					prevNode[e.to] = u
					prevEdge[e.to] = i
					if !inQueue[e.to] {
						queue = append(queue, e.to)
						inQueue[e.to] = true
					}
				}
			}
		}
		if dist[sink] == math.MaxInt64 {
			break
		}
		for v := sink; v != src; v = prevNode[v] {
			u := prevNode[v]
			idx := prevEdge[v]
			rev := g.adj[u][idx].rev
			g.adj[u][idx].cap--
			g.adj[v][rev].cap++
		}
		totalFlow++
		totalCost += dist[sink]
	}
	return totalFlow, totalCost
}

type groupStoreEdgeRef struct {
	groupNode int
	edgeIdx   int
	storeID   uint64
}

// solveLeaderAssignment computes an assignment of every group to one Store in
// its candidate list minimizing W * (sum(total[s]^2) + sum(data[s]^2)) plus
// per-group transfer penalties.
func solveLeaderAssignment(voterStores []uint64, groups []leaderGroupModel, usePlaced bool) (map[uint64]uint64, int64, int64, bool) {
	if len(voterStores) == 0 || len(groups) == 0 {
		return nil, 0, 0, false
	}
	storeIdx := make(map[uint64]int, len(voterStores))
	for i, s := range voterStores {
		storeIdx[s] = i
	}
	numGroups := len(groups)
	numStores := len(voterStores)
	const src = 0
	const sink = 1
	groupBase := 2
	dataStoreBase := groupBase + numGroups
	totalStoreBase := dataStoreBase + numStores
	graph := newFlowGraph(totalStoreBase + numStores)

	refs := make([][]groupStoreEdgeRef, numGroups)
	for gi, grp := range groups {
		gNode := groupBase + gi
		graph.addEdge(src, gNode, 1, 0)
		candidates := grp.EligibleStores
		if usePlaced {
			candidates = grp.PlacedStores
		}
		for _, storeID := range candidates {
			si, ok := storeIdx[storeID]
			if !ok {
				continue
			}
			var penalty int64
			if !usePlaced && storeID != grp.LeaderStoreID {
				penalty = grp.TransferPenalty
				if penalty <= 0 {
					penalty = 1
				}
			}
			targetNode := totalStoreBase + si
			if !grp.IsCatalog {
				targetNode = dataStoreBase + si
			}
			edgeIdx := graph.addEdge(gNode, targetNode, 1, penalty)
			refs[gi] = append(refs[gi], groupStoreEdgeRef{
				groupNode: gNode,
				edgeIdx:   edgeIdx,
				storeID:   storeID,
			})
		}
	}
	for si := range numStores {
		for k := range numGroups {
			marginal := leaderBalanceLoadWeight * int64(2*k+1)
			graph.addEdge(dataStoreBase+si, totalStoreBase+si, 1, marginal)
			graph.addEdge(totalStoreBase+si, sink, 1, marginal)
		}
	}
	flow, _ := graph.minCostMaxFlow(src, sink, numGroups)
	if flow != numGroups {
		return nil, 0, 0, false
	}
	assigned := make(map[uint64]uint64, numGroups)
	totalByStore := make(map[uint64]int64, numStores)
	dataByStore := make(map[uint64]int64, numStores)
	for gi, grp := range groups {
		for _, ref := range refs[gi] {
			if graph.adj[ref.groupNode][ref.edgeIdx].cap == 0 {
				assigned[grp.GroupID] = ref.storeID
				totalByStore[ref.storeID]++
				if !grp.IsCatalog {
					dataByStore[ref.storeID]++
				}
				break
			}
		}
	}
	if len(assigned) != numGroups {
		return nil, 0, 0, false
	}
	var totalSq, dataSq int64
	for _, s := range voterStores {
		t := totalByStore[s]
		d := dataByStore[s]
		totalSq += t * t
		dataSq += d * d
	}
	return assigned, totalSq, dataSq, true
}

func evaluateLeaderBalance(voterStores []uint64, groups []leaderGroupModel) leaderBalancePlan {
	stores := slices.Clone(voterStores)
	slices.Sort(stores)
	stores = slices.Compact(stores)

	sortedGroups := make([]leaderGroupModel, len(groups))
	for i, grp := range groups {
		grp.PlacedStores = sortedUniqueIDs(grp.PlacedStores)
		grp.EligibleStores = sortedUniqueIDs(grp.EligibleStores)
		sortedGroups[i] = grp
	}
	slices.SortFunc(sortedGroups, func(a, b leaderGroupModel) int {
		return cmp.Compare(a.GroupID, b.GroupID)
	})

	plan := leaderBalancePlan{
		VoterStores: stores,
		Groups:      sortedGroups,
	}

	byStore := make(map[uint64]*leaderStoreSummary, len(stores))
	for _, id := range stores {
		byStore[id] = &leaderStoreSummary{StoreID: id}
	}
	allHaveLeaders := len(sortedGroups) > 0 && len(stores) > 0
	var currentTotalSq, currentDataSq int64
	for _, grp := range sortedGroups {
		if grp.IsCatalog {
			plan.CatalogLeaderStore = grp.LeaderStoreID
		}
		if grp.LeaderStoreID == 0 {
			allHaveLeaders = false
			continue
		}
		summary := byStore[grp.LeaderStoreID]
		if summary == nil {
			summary = &leaderStoreSummary{StoreID: grp.LeaderStoreID}
			byStore[grp.LeaderStoreID] = summary
			stores = append(stores, grp.LeaderStoreID)
			slices.Sort(stores)
			plan.VoterStores = stores
		}
		summary.TotalLeaders++
		summary.GroupIDs = append(summary.GroupIDs, grp.GroupID)
		if grp.IsCatalog {
			summary.CatalogLeader = true
		} else {
			summary.DataShardLeaders++
		}
	}
	plan.Stores = make([]leaderStoreSummary, 0, len(plan.VoterStores))
	for _, id := range plan.VoterStores {
		summary := *byStore[id]
		t := int64(summary.TotalLeaders)
		d := int64(summary.DataShardLeaders)
		currentTotalSq += t * t
		currentDataSq += d * d
		plan.Stores = append(plan.Stores, summary)
	}
	if !allHaveLeaders {
		return plan
	}

	_, optTotalSq, optDataSq, ok := solveLeaderAssignment(plan.VoterStores, sortedGroups, true)
	if !ok {
		return plan
	}
	plan.DataShardsBalanced = currentDataSq <= optDataSq
	plan.JointLeadersBalanced = plan.DataShardsBalanced && currentTotalSq <= optTotalSq
	if plan.JointLeadersBalanced {
		return plan
	}

	target, targetTotalSq, targetDataSq, execOK := solveLeaderAssignment(plan.VoterStores, sortedGroups, false)
	if !execOK || targetTotalSq+targetDataSq >= currentTotalSq+currentDataSq {
		return plan
	}

	var steps []leaderTransferStep
	for _, grp := range sortedGroups {
		toStore := target[grp.GroupID]
		if toStore != 0 && toStore != grp.LeaderStoreID {
			steps = append(steps, leaderTransferStep{
				GroupID:     grp.GroupID,
				IsCatalog:   grp.IsCatalog,
				FromStoreID: grp.LeaderStoreID,
				ToStoreID:   toStore,
			})
		}
	}
	// Order transfers so steps moving into less-loaded Stores and moving Data
	// Shards ahead of Catalog execute first along multi-hop chains.
	slices.SortFunc(steps, func(a, b leaderTransferStep) int {
		aDestLoad := byStore[a.ToStoreID].TotalLeaders
		bDestLoad := byStore[b.ToStoreID].TotalLeaders
		if aDestLoad != bDestLoad {
			return cmp.Compare(aDestLoad, bDestLoad)
		}
		aSrcLoad := byStore[a.FromStoreID].TotalLeaders
		bSrcLoad := byStore[b.FromStoreID].TotalLeaders
		if aSrcLoad != bSrcLoad {
			return cmp.Compare(bSrcLoad, aSrcLoad)
		}
		if a.IsCatalog != b.IsCatalog {
			if a.IsCatalog {
				return 1
			}
			return -1
		}
		return cmp.Compare(a.GroupID, b.GroupID)
	})
	plan.Transfers = steps
	return plan
}

func sortedUniqueIDs(values []uint64) []uint64 {
	if len(values) == 0 {
		return nil
	}
	out := slices.Clone(values)
	slices.Sort(out)
	return slices.Compact(out)
}

func (n *Node) leaderTransferFenced() bool {
	return n.isShuttingDown() || n.cfg.BackupCutID != "" || n.cfg.RestoreBackupDir != "" || n.inspection.Load()
}

func (n *Node) localCatalogSnapshot(ctx context.Context) (internalCatalogSnapshot, bool) {
	if n.catalog == nil || n.isShuttingDown() {
		return internalCatalogSnapshot{}, false
	}
	local := n.localReplica(catalogGroupID)
	if local == nil || local.raft == nil || !local.raft.IsLeader() || local.raft.Err() != nil {
		return internalCatalogSnapshot{}, false
	}
	status, err := local.raft.Status(ctx)
	if err != nil || status.Lead != local.replicaID || status.Applied < status.GetCommit() {
		return internalCatalogSnapshot{}, false
	}
	var catalogVoters []uint64
	for _, replica := range local.Route().GetReplicas() {
		if !replica.GetLearner() && replica.GetStore().GetStoreId() != 0 {
			catalogVoters = append(catalogVoters, replica.Store.StoreId)
		}
	}
	var busy []uint64
	for shardID := range n.catalog.ActiveTransitionShards() {
		busy = append(busy, shardID)
	}
	slices.Sort(busy)
	return internalCatalogSnapshot{
		CatalogStoreID:    n.cfg.StoreID,
		CatalogVoters:     sortedUniqueIDs(catalogVoters),
		Routes:            n.catalog.Routes(),
		Stores:            n.catalog.Stores(),
		ActiveTransitions: busy,
	}, true
}

func (n *Node) fetchCatalogSnapshot(ctx context.Context) (internalCatalogSnapshot, error) {
	if snap, ok := n.localCatalogSnapshot(ctx); ok {
		return snap, nil
	}
	var snap internalCatalogSnapshot
	err := n.callCatalogControl(ctx, internalLeaderBalancePath, internalLeaderBalanceRequest{
		Action: "catalog_snapshot",
	}, &snap)
	if err != nil {
		return internalCatalogSnapshot{}, err
	}
	if snap.CatalogStoreID == 0 {
		return internalCatalogSnapshot{}, errors.New("Catalog snapshot returned no leader Store")
	}
	return snap, nil
}

func (n *Node) leaderBalanceHoldDuration() time.Duration {
	if n.leaderBalanceHoldOverride > 0 {
		return n.leaderBalanceHoldOverride
	}
	return defaultLeaderBalanceHold
}

func (n *Node) inspectLocalLeaderState(ctx context.Context) internalStoreInspection {
	fenced := n.leaderTransferFenced()
	fg := n.operations != nil && n.operations.foregroundActive()
	var idleNanos int64
	if n.operations != nil {
		idleNanos = n.operations.idleDuration().Nanoseconds()
	}
	replicas := n.localReplicas()
	groups := make([]internalGroupInspection, 0, len(replicas))
	for _, local := range replicas {
		if local == nil || local.raft == nil {
			continue
		}
		groupID := replicaGroupID(local)
		if groupID == 0 {
			continue
		}
		var hasSplitSamples bool
		if local.shardState != nil && n.splitSampler != nil {
			if epoch, ok := localSplitEpoch(local, local.shardState.Target()); ok {
				windows, _ := n.splitSampler.recent(groupID, epoch)
				hasSplitSamples = len(windows) > 0
			}
		}
		item := internalGroupInspection{
			GroupID:         groupID,
			Joining:         local.joining,
			HasSplitSamples: hasSplitSamples,
		}
		if local.raft.Err() != nil {
			groups = append(groups, item)
			continue
		}
		leadReplica := local.raft.Leader()
		if leadReplica != 0 {
			item.LeaderStoreID = replicaStoreID(local, leadReplica)
		}
		if local.raft.IsLeader() {
			opState := local.raft.OperationalState()
			status, err := local.raft.Status(ctx)
			if err == nil && status.Lead == local.replicaID {
				baselineCommit := status.GetCommit()
				routeVoters := make(map[uint64]bool)
				for _, replica := range local.Route().GetReplicas() {
					if !replica.GetLearner() && replica.GetStore().GetStoreId() != 0 {
						routeVoters[replica.Store.StoreId] = true
					}
				}
				needsCatchUpPoll := func(applied uint64, cfg tracker.Config, progress map[uint64]tracker.Progress) bool {
					if applied < baselineCommit {
						return true
					}
					for voterReplicaID := range cfg.Voters.IDs() {
						if voterReplicaID == 0 || voterReplicaID == local.replicaID {
							continue
						}
						pr, ok := progress[voterReplicaID]
						if !ok || pr.IsLearner || !pr.RecentActive || pr.State != tracker.StateReplicate {
							continue
						}
						storeID := replicaStoreID(local, voterReplicaID)
						if storeID != 0 && routeVoters[storeID] && pr.Match < baselineCommit {
							return true
						}
					}
					return false
				}
				if !fenced && !local.joining && !opState.SnapshotInProgress && status.LeadTransferee == 0 &&
					needsCatchUpPoll(status.Applied, status.Config, status.Progress) {
					for range 3 {
						timer := time.NewTimer(8 * time.Millisecond)
						select {
						case <-ctx.Done():
							timer.Stop()
						case <-timer.C:
						}
						if ctx.Err() != nil {
							break
						}
						nextStatus, nextErr := local.raft.Status(ctx)
						if nextErr != nil || nextStatus.Lead != local.replicaID {
							status = nextStatus
							err = nextErr
							break
						}
						status = nextStatus
						opState = local.raft.OperationalState()
						if opState.SnapshotInProgress || status.LeadTransferee != 0 ||
							!needsCatchUpPoll(status.Applied, status.Config, status.Progress) {
							break
						}
					}
				}
				if err == nil && status.Lead == local.replicaID {
					item.IsLeader = true
					item.LeaderStoreID = n.cfg.StoreID
					appliedCaughtUp := status.Applied == status.GetCommit() || (fg && status.Applied >= baselineCommit)
					item.CanTransferOut = !fenced && !local.joining &&
						!opState.SnapshotInProgress && status.LeadTransferee == 0 && appliedCaughtUp
					voters := status.Config.Voters.IDs()
					for voterReplicaID := range voters {
						if voterReplicaID == 0 || voterReplicaID == local.replicaID {
							continue
						}
						pr, ok := status.Progress[voterReplicaID]
						if !ok || pr.IsLearner || !pr.RecentActive || pr.State != tracker.StateReplicate {
							continue
						}
						voterCaughtUp := pr.Match == status.GetCommit() || (fg && pr.Match >= baselineCommit)
						if !voterCaughtUp {
							continue
						}
						storeID := replicaStoreID(local, voterReplicaID)
						if storeID != 0 && routeVoters[storeID] {
							item.CaughtUpVoterStores = append(item.CaughtUpVoterStores, storeID)
						}
					}
					item.CaughtUpVoterStores = sortedUniqueIDs(item.CaughtUpVoterStores)
				}
			}
		}
		groups = append(groups, item)
	}
	return internalStoreInspection{
		StoreID:          n.cfg.StoreID,
		Fenced:           fenced,
		ForegroundActive: fg,
		IdleNanos:        idleNanos,
		Groups:           groups,
	}
}

func (n *Node) executeLocalLeaderTransfer(ctx context.Context, groupID, targetStoreID uint64, requireQuiet bool) internalTransferResult {
	metricGroup := "data"
	if groupID == catalogGroupID {
		metricGroup = "catalog"
	}
	if n.leaderTransferFenced() {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "fenced"}
	}
	if requireQuiet && n.operations != nil && (n.operations.foregroundActive() || n.operations.idleDuration() < n.leaderBalanceHoldDuration()) {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "foreground_active"}
	}
	if n.catalog != nil {
		if cat := n.localReplica(catalogGroupID); cat != nil && cat.raft != nil && cat.raft.IsLeader() {
			if n.catalog.ActiveTransitionShards()[groupID] {
				n.recordLeaderBalance(metricGroup, "deferred")
				return internalTransferResult{Outcome: "deferred", Reason: "topology_busy"}
			}
		}
	}
	local := n.localReplica(groupID)
	if local == nil || local.raft == nil || local.joining || local.raft.Err() != nil {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "replica_unavailable"}
	}
	if local.raft.OperationalState().SnapshotInProgress {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "snapshot_in_progress"}
	}
	var targetReplicaID uint64
	for _, replica := range local.Route().GetReplicas() {
		if !replica.GetLearner() && replica.GetStore().GetStoreId() == targetStoreID {
			targetReplicaID = replica.GetReplicaId()
			break
		}
	}
	if targetReplicaID == 0 || targetReplicaID == local.replicaID {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "invalid_target"}
	}
	status, err := local.raft.Status(ctx)
	if err != nil {
		n.recordLeaderBalance(metricGroup, "failed")
		return internalTransferResult{Outcome: "failed", Reason: "raft_status_error"}
	}
	if status.Lead != local.replicaID {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "not_leader"}
	}
	baselineCommit := status.GetCommit()
	if !requireQuiet && status.LeadTransferee == 0 {
		for range 4 {
			pr, ok := status.Progress[targetReplicaID]
			appliedDone := status.Applied >= baselineCommit
			voterDone := ok && !pr.IsLearner && pr.RecentActive && pr.State == tracker.StateReplicate && pr.Match >= baselineCommit
			if appliedDone && voterDone {
				break
			}
			if !ok || pr.IsLearner || !pr.RecentActive || pr.State != tracker.StateReplicate {
				break
			}
			timer := time.NewTimer(8 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
			if ctx.Err() != nil {
				break
			}
			nextStatus, nextErr := local.raft.Status(ctx)
			if nextErr != nil {
				n.recordLeaderBalance(metricGroup, "failed")
				return internalTransferResult{Outcome: "failed", Reason: "raft_status_error"}
			}
			status = nextStatus
			if status.Lead != local.replicaID {
				n.recordLeaderBalance(metricGroup, "deferred")
				return internalTransferResult{Outcome: "deferred", Reason: "not_leader"}
			}
			if status.LeadTransferee != 0 {
				break
			}
		}
	}
	appliedReady := status.Applied == status.GetCommit() || (!requireQuiet && status.Applied >= baselineCommit)
	if status.LeadTransferee != 0 || !appliedReady {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "leader_busy"}
	}
	if _, isVoter := status.Config.Voters.IDs()[targetReplicaID]; !isVoter {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "not_voter"}
	}
	pr, ok := status.Progress[targetReplicaID]
	voterReady := ok && !pr.IsLearner && pr.RecentActive && pr.State == tracker.StateReplicate &&
		(pr.Match == status.GetCommit() || (!requireQuiet && pr.Match >= baselineCommit))
	if !voterReady {
		n.recordLeaderBalance(metricGroup, "deferred")
		return internalTransferResult{Outcome: "deferred", Reason: "replica_lagging"}
	}
	if err := local.raft.TransferLeader(ctx, targetReplicaID); err != nil {
		n.recordLeaderBalance(metricGroup, "failed")
		return internalTransferResult{Outcome: "failed", Reason: "transfer_error"}
	}

	waitBudget := min(leaderBalanceStepWait, 1500*time.Millisecond)
	waitCtx, cancel := context.WithTimeout(ctx, waitBudget)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		lead := local.raft.Leader()
		if lead == targetReplicaID || (lead != 0 && lead != local.replicaID) {
			n.recordLeaderBalance(metricGroup, "transferred")
			return internalTransferResult{Outcome: "transferred", Reason: "transferred"}
		}
		select {
		case <-waitCtx.Done():
			n.recordLeaderBalance(metricGroup, "deferred")
			return internalTransferResult{Outcome: "deferred", Reason: "transfer_timeout"}
		case <-ticker.C:
		}
	}
}

func (n *Node) serveInternalLeaderBalance(w http.ResponseWriter, r *http.Request) {
	if _, err := permit(r.Context(), identity.StoreRole); err != nil {
		http.Error(w, "store role required", http.StatusForbidden)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	var req internalLeaderBalanceRequest
	if !readLeaderBalanceJSON(w, r, &req, false) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), splitAssessmentTimeout)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()

	switch req.Action {
	case "catalog_snapshot":
		snap, ok := n.localCatalogSnapshot(ctx)
		if !ok {
			http.Error(w, "Store is not the live Catalog leader", http.StatusServiceUnavailable)
			return
		}
		writeInspection(w, snap)
	case "inspect":
		writeInspection(w, n.inspectLocalLeaderState(ctx))
	case "transfer":
		writeInspection(w, n.executeLocalLeaderTransfer(ctx, req.GroupID, req.TargetStoreID, req.RequireQuiet))
	default:
		http.Error(w, "unknown internal leader-balance action", http.StatusBadRequest)
	}
}

func (n *Node) collectClusterLeaderPlan(ctx context.Context, requireQuiet bool) (leaderBalancePlan, string, error) {
	snap, err := n.fetchCatalogSnapshot(ctx)
	if err != nil {
		return leaderBalancePlan{}, "unavailable", err
	}
	for _, endpoint := range snap.Stores {
		_ = n.registerStorePeer(endpoint)
	}
	for _, route := range snap.Routes {
		for _, replica := range route.GetReplicas() {
			if replica.GetStore() != nil {
				_ = n.registerStorePeer(replica.Store)
			}
		}
	}

	voterSet := make(map[uint64]bool)
	for _, id := range snap.CatalogVoters {
		if id != 0 {
			voterSet[id] = true
		}
	}
	for _, route := range snap.Routes {
		for _, replica := range route.GetReplicas() {
			if !replica.GetLearner() && replica.GetStore().GetStoreId() != 0 {
				voterSet[replica.Store.StoreId] = true
			}
		}
	}
	voterStores := make([]uint64, 0, len(voterSet))
	for id := range voterSet {
		voterStores = append(voterStores, id)
	}
	slices.Sort(voterStores)

	busyGroups := make(map[uint64]bool, len(snap.ActiveTransitions))
	for _, id := range snap.ActiveTransitions {
		busyGroups[id] = true
	}

	inspections := make(map[uint64]internalStoreInspection, len(voterStores))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, storeID := range voterStores {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			if id == n.cfg.StoreID {
				ins := n.inspectLocalLeaderState(ctx)
				mu.Lock()
				inspections[id] = ins
				mu.Unlock()
				return
			}
			peer := n.storePeer(id)
			if peer == nil {
				return
			}
			hop, cancel := context.WithTimeout(ctx, catalogControlHop)
			defer cancel()
			var ins internalStoreInspection
			if err := postControl(hop, peer.client, peer.origin, internalLeaderBalancePath, internalLeaderBalanceRequest{
				Action: "inspect",
			}, &ins); err == nil {
				mu.Lock()
				inspections[id] = ins
				mu.Unlock()
			}
		}(storeID)
	}
	wg.Wait()

	groupByStore := make(map[uint64]map[uint64]internalGroupInspection, len(inspections))
	for storeID, ins := range inspections {
		m := make(map[uint64]internalGroupInspection, len(ins.Groups))
		for _, g := range ins.Groups {
			m[g.GroupID] = g
		}
		groupByStore[storeID] = m
	}

	buildModel := func(groupID uint64, isCatalog bool, placed []uint64) leaderGroupModel {
		model := leaderGroupModel{
			GroupID:         groupID,
			IsCatalog:       isCatalog,
			PlacedStores:    sortedUniqueIDs(placed),
			TransferPenalty: 1,
		}
		if isCatalog {
			model.TransferPenalty = 2
		}
		var leaderStore uint64
		var leaderInfo internalGroupInspection
		for _, storeID := range model.PlacedStores {
			if g, ok := groupByStore[storeID][groupID]; ok && g.IsLeader {
				leaderStore = storeID
				leaderInfo = g
				break
			}
		}
		if leaderStore == 0 {
			for _, storeID := range model.PlacedStores {
				if g, ok := groupByStore[storeID][groupID]; ok && g.LeaderStoreID != 0 {
					leaderStore = g.LeaderStoreID
					break
				}
			}
		}
		model.LeaderStoreID = leaderStore
		if !isCatalog && leaderInfo.HasSplitSamples {
			model.TransferPenalty = 4
		}
		if leaderStore == 0 {
			return model
		}
		eligible := []uint64{leaderStore}
		sourceIns, sourceOK := inspections[leaderStore]
		if sourceOK && !sourceIns.Fenced && leaderInfo.IsLeader && leaderInfo.CanTransferOut &&
			!busyGroups[groupID] && (!requireQuiet || !sourceIns.ForegroundActive) {
			for _, candStore := range leaderInfo.CaughtUpVoterStores {
				targetIns, targetOK := inspections[candStore]
				targetGrp, grpOK := groupByStore[candStore][groupID]
				if !targetOK || !grpOK || targetIns.Fenced || targetGrp.Joining {
					continue
				}
				if requireQuiet && targetIns.ForegroundActive {
					continue
				}
				eligible = append(eligible, candStore)
			}
		}
		model.EligibleStores = sortedUniqueIDs(eligible)
		return model
	}

	models := make([]leaderGroupModel, 0, 1+len(snap.Routes))
	models = append(models, buildModel(catalogGroupID, true, snap.CatalogVoters))
	for _, route := range snap.Routes {
		var placed []uint64
		for _, replica := range route.GetReplicas() {
			if !replica.GetLearner() && replica.GetStore().GetStoreId() != 0 {
				placed = append(placed, replica.Store.StoreId)
			}
		}
		models = append(models, buildModel(route.GetTarget().GetShardId(), false, placed))
	}

	incompleteInspection := len(inspections) < len(voterStores)
	for _, m := range models {
		if m.LeaderStoreID == 0 {
			incompleteInspection = true
			break
		}
	}

	plan := evaluateLeaderBalance(voterStores, models)
	if incompleteInspection {
		plan.JointLeadersBalanced = false
		plan.DataShardsBalanced = false
		plan.Transfers = nil
	}
	holdDuration := n.leaderBalanceHoldDuration()
	reason := "deferred"
	switch {
	case incompleteInspection:
		reason = "incomplete_inspection"
	case plan.JointLeadersBalanced:
		reason = "balanced"
	case len(busyGroups) > 0 && len(plan.Transfers) == 0:
		reason = "topology_busy"
	default:
		for _, ins := range inspections {
			if ins.Fenced {
				reason = "fenced"
				break
			}
			if requireQuiet && (ins.ForegroundActive || time.Duration(ins.IdleNanos) < holdDuration) {
				reason = "foreground_active"
			}
		}
	}
	return plan, reason, nil
}

func (n *Node) requestStoreLeaderTransfer(ctx context.Context, step leaderTransferStep, requireQuiet bool) internalTransferResult {
	if step.FromStoreID == n.cfg.StoreID {
		return n.executeLocalLeaderTransfer(ctx, step.GroupID, step.ToStoreID, requireQuiet)
	}
	peer := n.storePeer(step.FromStoreID)
	if peer == nil {
		return internalTransferResult{Outcome: "failed", Reason: "peer_unavailable"}
	}
	hop, cancel := context.WithTimeout(ctx, max(catalogControlHop, leaderBalanceStepWait+500*time.Millisecond))
	defer cancel()
	var res internalTransferResult
	if err := postControl(hop, peer.client, peer.origin, internalLeaderBalancePath, internalLeaderBalanceRequest{
		Action:        "transfer",
		GroupID:       step.GroupID,
		TargetStoreID: step.ToStoreID,
		RequireQuiet:  requireQuiet,
	}, &res); err != nil {
		return internalTransferResult{Outcome: "failed", Reason: err.Error()}
	}
	return res
}

func (n *Node) serveOperatorBalanceLeaders(w http.ResponseWriter, r *http.Request) {
	if _, err := permit(r.Context(), identity.OperatorRole); err != nil {
		http.Error(w, "operator role required", http.StatusForbidden)
		return
	}
	w.Header().Set("Cache-Control", "no-store")

	var input leaderBalanceInput
	if r.Method == http.MethodGet {
		input.DryRun = true
	} else if !readLeaderBalanceJSON(w, r, &input, true) {
		return
	}
	budget := defaultLeaderBalanceTimeout
	if input.TimeoutMs > 0 {
		budget = min(time.Duration(input.TimeoutMs)*time.Millisecond, maxLeaderBalanceTimeout)
	}
	if !input.DryRun {
		if !n.leaderBalancing.CompareAndSwap(false, true) {
			http.Error(w, "leadership balance already in progress", http.StatusServiceUnavailable)
			return
		}
		defer n.leaderBalancing.Store(false)
	}

	ctx, cancel := context.WithTimeout(r.Context(), budget)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()

	var executed []leaderTransferStep
	var lastPlan leaderBalancePlan
	lastReason := "unavailable"

	if !input.DryRun && n.leaderTransferFenced() {
		plan, _, err := n.collectClusterLeaderPlan(ctx, false)
		if err == nil {
			lastPlan = plan
		}
		writeLeaderBalanceResponse(w, http.StatusServiceUnavailable, leaderBalanceReport{
			Reason:               "fenced",
			DryRun:               false,
			JointLeadersBalanced: lastPlan.JointLeadersBalanced,
			DataShardsBalanced:   lastPlan.DataShardsBalanced,
			CatalogLeaderStore:   lastPlan.CatalogLeaderStore,
			VoterStores:          lastPlan.VoterStores,
			Stores:               lastPlan.Stores,
			Groups:               lastPlan.Groups,
		})
		return
	}

	for {
		plan, reason, err := n.collectClusterLeaderPlan(ctx, false)
		if err == nil {
			lastPlan = plan
			lastReason = reason
			if plan.JointLeadersBalanced {
				n.recordLeaderBalance("cluster", "balanced")
				writeLeaderBalanceResponse(w, http.StatusOK, leaderBalanceReport{
					Reason:               "balanced",
					DryRun:               input.DryRun,
					JointLeadersBalanced: true,
					DataShardsBalanced:   plan.DataShardsBalanced,
					CatalogLeaderStore:   plan.CatalogLeaderStore,
					VoterStores:          plan.VoterStores,
					Stores:               plan.Stores,
					Groups:               plan.Groups,
					ExecutedTransfers:    executed,
				})
				return
			}
			if input.DryRun {
				writeLeaderBalanceResponse(w, http.StatusOK, leaderBalanceReport{
					Reason:               reason,
					DryRun:               true,
					JointLeadersBalanced: false,
					DataShardsBalanced:   plan.DataShardsBalanced,
					CatalogLeaderStore:   plan.CatalogLeaderStore,
					VoterStores:          plan.VoterStores,
					Stores:               plan.Stores,
					Groups:               plan.Groups,
					PlannedTransfers:     plan.Transfers,
				})
				return
			}
			if len(plan.Transfers) > 0 {
				step := plan.Transfers[0]
				res := n.requestStoreLeaderTransfer(ctx, step, false)
				if res.Outcome == "transferred" {
					executed = append(executed, step)
					continue
				}
			}
		}
		select {
		case <-ctx.Done():
			n.recordLeaderBalance("cluster", "deferred")
			writeLeaderBalanceResponse(w, http.StatusServiceUnavailable, leaderBalanceReport{
				Reason:               lastReason,
				DryRun:               false,
				JointLeadersBalanced: lastPlan.JointLeadersBalanced,
				DataShardsBalanced:   lastPlan.DataShardsBalanced,
				CatalogLeaderStore:   lastPlan.CatalogLeaderStore,
				VoterStores:          lastPlan.VoterStores,
				Stores:               lastPlan.Stores,
				Groups:               lastPlan.Groups,
				ExecutedTransfers:    executed,
				PlannedTransfers:     lastPlan.Transfers,
			})
			return
		case <-time.After(leaderBalancePollInterval):
		}
	}
}

func writeLeaderBalanceResponse(w http.ResponseWriter, status int, report leaderBalanceReport) {
	body, err := json.Marshal(report)
	if err != nil {
		http.Error(w, "failed to encode leader balance response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

func readLeaderBalanceJSON(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) bool {
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, splitMaxBody+1))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return false
	}
	if len(raw) > splitMaxBody {
		http.Error(w, "request body exceeds budget", http.StatusRequestEntityTooLarge)
		return false
	}
	if len(bytesTrimSpace(raw)) == 0 {
		if allowEmpty {
			return true
		}
		http.Error(w, "JSON body required", http.StatusBadRequest)
		return false
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return false
	}
	return true
}

func bytesTrimSpace(raw []byte) []byte {
	start, end := 0, len(raw)
	for start < end && (raw[start] == ' ' || raw[start] == '\t' || raw[start] == '\n' || raw[start] == '\r') {
		start++
	}
	for end > start && (raw[end-1] == ' ' || raw[end-1] == '\t' || raw[end-1] == '\n' || raw[end-1] == '\r') {
		end--
	}
	return raw[start:end]
}

// localClusterAlreadyBalanced performs a zero-RPC in-memory check on the
// Catalog leader when every group is also hosted locally. Returns (true, true)
// when all groups are local and already jointly balanced.
func (n *Node) localClusterAlreadyBalanced() (knownLocally, balanced bool) {
	if n.catalog == nil || len(n.catalog.ActiveTransitionShards()) > 0 {
		return false, false
	}
	cat := n.localReplica(catalogGroupID)
	if cat == nil || cat.raft == nil || !cat.raft.IsLeader() || cat.raft.Err() != nil {
		return false, false
	}
	voterSet := make(map[uint64]bool)
	var catPlaced []uint64
	for _, replica := range cat.Route().GetReplicas() {
		if !replica.GetLearner() && replica.GetStore().GetStoreId() != 0 {
			voterSet[replica.Store.StoreId] = true
			catPlaced = append(catPlaced, replica.Store.StoreId)
		}
	}
	routes := n.catalog.Routes()
	models := make([]leaderGroupModel, 0, 1+len(routes))
	models = append(models, leaderGroupModel{
		GroupID:       catalogGroupID,
		IsCatalog:     true,
		LeaderStoreID: n.cfg.StoreID,
		PlacedStores:  catPlaced,
	})
	for _, route := range routes {
		shardID := route.GetTarget().GetShardId()
		local := n.localReplica(shardID)
		if local == nil || local.raft == nil || local.raft.Err() != nil {
			return false, false
		}
		leadReplica := local.raft.Leader()
		if leadReplica == 0 {
			return true, false
		}
		leadStore := replicaStoreID(local, leadReplica)
		if leadStore == 0 {
			return false, false
		}
		var placed []uint64
		for _, replica := range route.GetReplicas() {
			if !replica.GetLearner() && replica.GetStore().GetStoreId() != 0 {
				voterSet[replica.Store.StoreId] = true
				placed = append(placed, replica.Store.StoreId)
			}
		}
		models = append(models, leaderGroupModel{
			GroupID:       shardID,
			IsCatalog:     false,
			LeaderStoreID: leadStore,
			PlacedStores:  placed,
		})
	}
	voters := make([]uint64, 0, len(voterSet))
	for id := range voterSet {
		voters = append(voters, id)
	}
	plan := evaluateLeaderBalance(voters, models)
	return true, plan.JointLeadersBalanced
}

func (n *Node) settledPlacementRevision() ([32]byte, bool) {
	if n.catalog == nil {
		return [32]byte{}, false
	}
	return n.catalog.SettledPlacementRevision()
}

func (n *Node) recordLeaderBalance(group, outcome string) {
	if n.operations != nil {
		n.operations.recordLeaderBalance(group, outcome)
	}
}

func (n *Node) startLeaderBalancer() {
	tickInterval := defaultLeaderBalanceTick
	if n.leaderBalanceTickOverride > 0 {
		tickInterval = n.leaderBalanceTickOverride
	}
	holdDuration := n.leaderBalanceHoldDuration()
	cooldownDuration := defaultLeaderBalanceCooldown
	if n.leaderBalanceCooldownOverride > 0 {
		cooldownDuration = n.leaderBalanceCooldownOverride
	}
	n.worker.Go(func() {
		ticker := time.NewTicker(tickInterval)
		defer ticker.Stop()
		var imbalancedSince time.Time
		var cooldownUntil time.Time
		var balancedPlacementRev [32]byte
		var hasBalancedPlacementRev bool
		for {
			select {
			case <-n.ctx.Done():
				return
			case <-ticker.C:
			}
			if n.leaderTransferFenced() || n.leaderBalancing.Load() {
				imbalancedSince = time.Time{}
				continue
			}
			cat := n.localReplica(catalogGroupID)
			if cat == nil || cat.raft == nil || !cat.raft.IsLeader() || cat.raft.Err() != nil {
				imbalancedSince = time.Time{}
				continue
			}
			placementRev, hasPlacementRev := n.settledPlacementRevision()
			if known, balanced := n.localClusterAlreadyBalanced(); known && balanced {
				imbalancedSince = time.Time{}
				if hasPlacementRev {
					balancedPlacementRev = placementRev
					hasBalancedPlacementRev = true
				}
				n.recordLeaderBalance("cluster", "balanced")
				continue
			}
			postTopologyRebalance := hasPlacementRev && (!hasBalancedPlacementRev || placementRev != balancedPlacementRev)
			if postTopologyRebalance {
				ctx, cancel := context.WithTimeout(n.ctx, 4*time.Second)
				var transferredAny bool
				for range 8 {
					if n.leaderTransferFenced() || n.leaderBalancing.Load() {
						break
					}
					curCat := n.localReplica(catalogGroupID)
					if curCat == nil || curCat.raft == nil || !curCat.raft.IsLeader() || curCat.raft.Err() != nil {
						break
					}
					curRev, curOK := n.settledPlacementRevision()
					if !curOK || curRev != placementRev {
						break
					}
					plan, _, err := n.collectClusterLeaderPlan(ctx, false)
					if err != nil {
						break
					}
					if plan.JointLeadersBalanced {
						balancedPlacementRev = placementRev
						hasBalancedPlacementRev = true
						imbalancedSince = time.Time{}
						if transferredAny {
							cooldownUntil = time.Now().Add(cooldownDuration)
						}
						n.recordLeaderBalance("cluster", "balanced")
						break
					}
					if len(plan.Transfers) == 0 {
						n.recordLeaderBalance("cluster", "deferred")
						break
					}
					res := n.requestStoreLeaderTransfer(ctx, plan.Transfers[0], false)
					if res.Outcome != "transferred" {
						break
					}
					transferredAny = true
				}
				cancel()
				continue
			}
			now := time.Now()
			if now.Before(cooldownUntil) {
				continue
			}
			if n.operations != nil && (n.operations.foregroundActive() || n.operations.idleDuration() < holdDuration) {
				imbalancedSince = time.Time{}
				continue
			}
			ctx, cancel := context.WithTimeout(n.ctx, 2500*time.Millisecond)
			plan, reason, err := n.collectClusterLeaderPlan(ctx, true)
			if err != nil {
				cancel()
				continue
			}
			if plan.JointLeadersBalanced {
				imbalancedSince = time.Time{}
				if hasPlacementRev {
					balancedPlacementRev = placementRev
					hasBalancedPlacementRev = true
				}
				n.recordLeaderBalance("cluster", "balanced")
				cancel()
				continue
			}
			if reason == "foreground_active" {
				imbalancedSince = time.Time{}
				cancel()
				continue
			}
			if imbalancedSince.IsZero() {
				imbalancedSince = now
				cancel()
				continue
			}
			if now.Sub(imbalancedSince) < holdDuration {
				cancel()
				continue
			}
			if len(plan.Transfers) == 0 {
				n.recordLeaderBalance("cluster", "deferred")
				cancel()
				continue
			}
			res := n.requestStoreLeaderTransfer(ctx, plan.Transfers[0], true)
			cancel()
			if res.Outcome == "transferred" {
				imbalancedSince = time.Time{}
				cooldownUntil = time.Now().Add(cooldownDuration)
			}
		}
	})
}
