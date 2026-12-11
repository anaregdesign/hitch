package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestLiveTrafficMultiStoreAutomaticScaleOut(t *testing.T) {
	ensureTestPKI(t)

	f := newQualificationClusterWithStores(t, "execute", true, "default:c0", 6)
	for id := uint64(1); id <= 6; id++ {
		f.stores[id].node = nil
	}
	for id := uint64(1); id <= 3; id++ {
		f.start(id)
		f.stores[id].node.leaderBalanceTickOverride = 40 * time.Millisecond
		f.stores[id].node.leaderBalanceHoldOverride = 15 * time.Second
		f.stores[id].node.leaderBalanceCooldownOverride = 100 * time.Millisecond
	}

	catalogLeader := func() *qualificationStore { return f.leader(catalogGroupID) }
	incarnation := catalogLeader().node.catalog.Route(2).Target.ClusterIncarnation

	// Pre-warm mTLS HTTP clients for all 6 Stores before background writers run.
	for id := uint64(1); id <= 6; id++ {
		_ = f.client(f.stores[id], f.writer)
		_ = f.client(f.stores[id], f.operator)
		_ = f.client(f.stores[id], f.controller)
	}

	prefixes := []byte{0x18, 0x38, 0x58, 0x78, 0xd8}
	makeKey := func(prefix byte, slot uint32) []byte {
		key := make([]byte, 9)
		key[0] = prefix
		binary.BigEndian.PutUint32(key[1:5], slot)
		copy(key[5:], "live")
		return key
	}

	// Seed keys in every prefix before starting continuous foreground traffic.
	type ackedWrite struct {
		value    []byte
		revision []byte
	}
	type keyExpectation struct {
		acked    ackedWrite
		attempts [][]byte
	}
	var (
		ackedMu sync.Mutex
		acked   = make(map[string]*keyExpectation)
	)
	routeAndApply := func(ctx context.Context, key, val []byte) error {
		phys := mvcc.PhysicalPosition("default", key)
		routes := catalogLeader().node.catalog.Routes()
		var chosen *cluster.ShardRoute
		for _, r := range routes {
			startOK := len(r.Range.GetStart()) == 0 || bytes.Compare(phys, r.Range.GetStart()) >= 0
			endOK := len(r.Range.GetEnd()) == 0 || bytes.Compare(phys, r.Range.GetEnd()) < 0
			if startOK && endOK {
				chosen = r
				break
			}
		}
		if chosen == nil {
			return fmt.Errorf("no shard route covers key %x", key)
		}
		// Find live Raft leader among active Stores.
		var leaderStore *qualificationStore
		for id := uint64(1); id <= 6; id++ {
			peer := f.stores[id]
			if peer.node == nil {
				continue
			}
			rep := peer.node.localReplica(chosen.Target.ShardId)
			if rep != nil && rep.raft.IsLeader() {
				leaderStore = peer
				break
			}
		}
		if leaderStore == nil {
			return fmt.Errorf("shard %d currently electing leader", chosen.Target.ShardId)
		}
		req := f.onePhase(chosen.Target, key, val)
		client := clusterv1connect.NewStoreKVServiceClient(f.client(leaderStore, f.writer), leaderStore.origin)
		res, err := client.Apply(ctx, connect.NewRequest(req))
		if err != nil {
			// During live leadership transfer or timeout, an unacknowledged RPC has an ambiguous
			// outcome and may still have committed in Raft before leadership moved.
			ackedMu.Lock()
			entry := acked[string(key)]
			if entry == nil {
				entry = &keyExpectation{}
				acked[string(key)] = entry
			}
			entry.attempts = append(entry.attempts, slices.Clone(val))
			ackedMu.Unlock()
			return err
		}
		applied := res.Msg.GetResponse().GetApplied()
		if applied == nil {
			return fmt.Errorf("non-applied outcome: %v", res.Msg.GetResponse())
		}
		ackedMu.Lock()
		acked[string(key)] = &keyExpectation{
			acked: ackedWrite{value: slices.Clone(val), revision: slices.Clone(applied.Revision)},
		}
		ackedMu.Unlock()
		return nil
	}

	for _, p := range prefixes {
		for slot := uint32(0); slot < 12; slot++ {
			k := makeKey(p, slot)
			v := []byte(fmt.Sprintf("seed-%02x-%02d", p, slot))
			f.wait("seed write", func() bool {
				return routeAndApply(f.ctx, k, v) == nil
			})
		}
	}

	// Concentrate all 3 initial leaders (Catalog, Shard 2, Shard 3) on Store 1
	// BEFORE any automatic SplitShard/MoveReplica has occurred, then verify that
	// continuous foreground traffic keeps steady-state requireQuiet=true (0 spontaneous transfers).
	for _, groupID := range []uint64{catalogGroupID, 2, 3} {
		cur := f.leader(groupID)
		if cur.ID != 1 {
			rep := cur.node.localReplica(groupID)
			targetRep := uint64(0)
			for _, m := range rep.Route().GetReplicas() {
				if m.GetStore().GetStoreId() == 1 {
					targetRep = m.GetReplicaId()
					break
				}
			}
			if targetRep == 0 {
				targetRep = 1
			}
			if err := rep.raft.TransferLeader(f.ctx, targetRep); err != nil {
				t.Fatalf("concentrate group %d on Store 1: %v", groupID, err)
			}
			f.wait(fmt.Sprintf("group %d leader on Store 1", groupID), func() bool {
				return f.stores[1].node.localReplica(groupID).raft.IsLeader()
			})
		}
	}

	// Start continuous foreground load across all 5 prefixes so Store idle duration
	// never reaches the 15s steady-state hold window!
	stopCh := make(chan struct{})
	var stopOnce sync.Once
	stopWriter := func() { stopOnce.Do(func() { close(stopCh) }) }
	var writerWG sync.WaitGroup
	var foregroundOps atomic.Uint64
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		var seq uint64
		ticker := time.NewTicker(8 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-f.ctx.Done():
				return
			case <-stopCh:
				return
			case <-ticker.C:
				idx := seq % uint64(len(prefixes))
				slot := uint32((seq / uint64(len(prefixes))) % 16)
				seq++
				k := makeKey(prefixes[idx], slot)
				v := []byte(fmt.Sprintf("live-val-%d", seq))
				reqCtx, reqCancel := context.WithTimeout(f.ctx, 3*time.Second)
				err := routeAndApply(reqCtx, k, v)
				reqCancel()
				if err == nil {
					foregroundOps.Add(1)
				}
			}
		}
	}()
	defer func() {
		stopWriter()
		writerWG.Wait()
	}()

	// Wait for continuous foreground traffic to be active and confirm zero spontaneous
	// leader transfers occur over 350ms while no SplitShard/MoveReplica has settled.
	f.wait("active foreground writes", func() bool { return foregroundOps.Load() >= 15 })
	initialTerms := make(map[uint64]uint64)
	for _, groupID := range []uint64{catalogGroupID, 2, 3} {
		st, err := f.stores[1].node.localReplica(groupID).raft.Status(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		initialTerms[groupID] = st.GetTerm()
	}
	time.Sleep(350 * time.Millisecond)
	for _, groupID := range []uint64{catalogGroupID, 2, 3} {
		if !f.stores[1].node.localReplica(groupID).raft.IsLeader() {
			t.Fatalf("group %d spontaneously transferred leadership during steady-state foreground traffic before any split/move", groupID)
		}
		st, err := f.stores[1].node.localReplica(groupID).raft.Status(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if st.GetTerm() != initialTerms[groupID] {
			t.Fatalf("group %d term changed (%d -> %d) during steady-state foreground traffic", groupID, initialTerms[groupID], st.GetTerm())
		}
	}

	// Phase 1: Scale out 3 -> 4 Stores under live foreground traffic!
	f.start(4)
	f.stores[4].node.leaderBalanceTickOverride = 40 * time.Millisecond
	f.stores[4].node.leaderBalanceHoldOverride = 15 * time.Second
	f.stores[4].node.leaderBalanceCooldownOverride = 100 * time.Millisecond

	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(incarnation, 0x41),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	})

	policy := testSplitPolicy()
	limits := &catalog.AutomaticLimits{
		Operations: 16, OperationBytes: 4 << 20, Shards: 8, Active: 1, PerStore: 1, CooldownSecs: 1, FenceSecs: 75,
	}
	policyRevision := uint64(0)
	updatePolicy := func(destinations []uint64, shardIDs ...uint64) {
		t.Helper()
		enabled := true
		now := time.Now()
		evidence := make([]automaticEvidence, 0, len(shardIDs))
		for _, sid := range shardIDs {
			r := catalogLeader().node.catalog.Route(sid)
			if r != nil {
				evidence = append(evidence, automaticEvidence{
					Target:   r.Target,
					Evidence: testSplitEvidence(now, r),
				})
			}
		}
		var out catalog.AutomaticCommandResult
		f.call(catalogLeader(), f.operator, http.MethodPost, automaticPolicyPath, automaticPolicyUpdate{
			Revision:     policyRevision,
			Enabled:      &enabled,
			Limits:       limits,
			Policy:       &policy,
			Destinations: destinations,
			Evidence:     evidence,
		}, &out, http.StatusOK)
		policyRevision = out.Revision
	}

	shard2Before := catalogLeader().node.catalog.Route(2)
	f.installSplitWindows(shard2Before.Target, [][]byte{
		makeKey(0x18, 0), makeKey(0x38, 0), makeKey(0x58, 0), makeKey(0x78, 0),
	})
	updatePolicy([]uint64{4}, 2)

	tickInput := automaticTickRequest{Incarnation: incarnation}
	driveController := func() {
		var out automaticTickResult
		_, _, _ = f.exchange(catalogLeader(), f.controller, http.MethodPost, automaticTickPath, tickInput)
		_ = out
	}

	phase1Start := time.Now()
	var moveSettledAt time.Time
	f.wait("3->4 Store automatic split + voter move + live-traffic 1/1/1/1 leader balance", func() bool {
		// Re-install windows if a leader transfer rotated Shard 2's local sampler before split started.
		routes := catalogLeader().node.catalog.Routes()
		if len(routes) < 3 {
			r2 := catalogLeader().node.catalog.Route(2)
			f.installSplitWindows(r2.Target, [][]byte{
				makeKey(0x18, 0), makeKey(0x38, 0), makeKey(0x58, 0), makeKey(0x78, 0),
			})
		}
		driveController()
		if len(routes) != 3 {
			return false
		}
		// Check that Store 4 hosts a voter replica and joint leadership is 1/1/1/1!
		store4Voter := false
		for _, r := range routes {
			for _, m := range r.Replicas {
				if !m.Learner && m.GetStore().GetStoreId() == 4 {
					store4Voter = true
				}
			}
		}
		if !store4Voter {
			return false
		}
		if moveSettledAt.IsZero() {
			moveSettledAt = time.Now()
		}
		plan, _, err := catalogLeader().node.collectClusterLeaderPlan(f.ctx, false)
		if err != nil || !plan.JointLeadersBalanced || len(plan.Stores) != 4 {
			return false
		}
		for _, s := range plan.Stores {
			if s.TotalLeaders != 1 {
				return false
			}
		}
		return true
	})
	rebalanceElapsed := time.Since(moveSettledAt)
	if rebalanceElapsed >= 15*time.Second {
		t.Fatalf("post-move leader rebalance waited for 15s idle hold (%v) instead of rebalancing under live traffic", rebalanceElapsed)
	}
	if st := f.stores[1].node.inspectLocalLeaderState(f.ctx); time.Duration(st.IdleNanos) >= 5*time.Second {
		t.Fatalf("Store 1 became idle (%v) instead of experiencing continuous foreground load", time.Duration(st.IdleNanos))
	}
	t.Logf("Phase 1 (3->4 Stores) total=%v, post-move rebalance=%v under continuous foreground load (ops=%d)",
		time.Since(phase1Start), rebalanceElapsed, foregroundOps.Load())

	// Phase 2: Scale out 4 -> 6 Stores under continuous foreground traffic!
	for _, id := range []uint64{5, 6} {
		f.start(id)
		f.stores[id].node.leaderBalanceTickOverride = 40 * time.Millisecond
		f.stores[id].node.leaderBalanceHoldOverride = 15 * time.Second
		f.stores[id].node.leaderBalanceCooldownOverride = 100 * time.Millisecond
		f.topology(&cluster.SubmitTopologyChangeRequest{
			Id: qualificationChangeID(incarnation, byte(0x40+id)),
			Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
				StoreId: id, Origin: f.stores[id].origin,
			}},
		})
	}

	// Identify the two 2-prefix hot shards (Shard 2 covering [0x18, 0x38] and Shard 4 covering [0x58, 0x78]).
	installHotSubshardWindows := func() []uint64 {
		var targetIDs []uint64
		for _, r := range catalogLeader().node.catalog.Routes() {
			has18 := bytes.Compare(mvcc.PhysicalPosition("default", makeKey(0x18, 0)), r.Range.GetStart()) >= 0 &&
				(len(r.Range.GetEnd()) == 0 || bytes.Compare(mvcc.PhysicalPosition("default", makeKey(0x38, 0)), r.Range.GetEnd()) < 0)
			has58 := bytes.Compare(mvcc.PhysicalPosition("default", makeKey(0x58, 0)), r.Range.GetStart()) >= 0 &&
				(len(r.Range.GetEnd()) == 0 || bytes.Compare(mvcc.PhysicalPosition("default", makeKey(0x78, 0)), r.Range.GetEnd()) < 0)
			// Only install windows on shards that still span two hot prefixes!
			if has18 && bytes.Compare(mvcc.PhysicalPosition("default", makeKey(0x18, 0)), r.Range.GetEnd()) < 0 {
				endAfter38 := len(r.Range.GetEnd()) == 0 || bytes.Compare(mvcc.PhysicalPosition("default", makeKey(0x38, 99)), r.Range.GetEnd()) < 0
				startBefore18 := len(r.Range.GetStart()) == 0 || bytes.Compare(r.Range.GetStart(), mvcc.PhysicalPosition("default", makeKey(0x18, 0))) <= 0
				if startBefore18 && endAfter38 {
					f.installSplitWindows(r.Target, [][]byte{makeKey(0x18, 0), makeKey(0x38, 0)})
					targetIDs = append(targetIDs, r.Target.ShardId)
				}
			}
			if has58 {
				endAfter78 := len(r.Range.GetEnd()) == 0 || bytes.Compare(mvcc.PhysicalPosition("default", makeKey(0x78, 99)), r.Range.GetEnd()) < 0
				startBefore58 := len(r.Range.GetStart()) == 0 || bytes.Compare(r.Range.GetStart(), mvcc.PhysicalPosition("default", makeKey(0x58, 0))) <= 0
				if startBefore58 && endAfter78 {
					f.installSplitWindows(r.Target, [][]byte{makeKey(0x58, 0), makeKey(0x78, 0)})
					targetIDs = append(targetIDs, r.Target.ShardId)
				}
			}
		}
		return targetIDs
	}

	hotIDs := installHotSubshardWindows()
	updatePolicy([]uint64{4, 5, 6}, hotIDs...)

	phase2Start := time.Now()
	f.wait("4->6 Store automatic multi-split + voter moves + live-traffic 1/1/1/1/1/1 leader balance", func() bool {
		routes := catalogLeader().node.catalog.Routes()
		if len(routes) < 5 {
			_ = installHotSubshardWindows()
		}
		ldr := catalogLeader()
		ldr.node.automaticNext = time.Time{}
		driveController()
		if len(routes) != 5 {
			return false
		}
		if _, settled := catalogLeader().node.settledPlacementRevision(); !settled {
			return false
		}
		votersOn := make(map[uint64]int)
		for _, r := range routes {
			if len(r.Replicas) != 3 {
				return false
			}
			for _, m := range r.Replicas {
				if m.Learner {
					return false
				}
				votersOn[m.GetStore().GetStoreId()]++
			}
		}
		if votersOn[4] < 1 || votersOn[5] < 1 || votersOn[6] < 1 {
			return false
		}
		plan, _, err := catalogLeader().node.collectClusterLeaderPlan(f.ctx, false)
		if err != nil || !plan.JointLeadersBalanced || len(plan.Stores) != 6 {
			return false
		}
		for _, s := range plan.Stores {
			if s.TotalLeaders != 1 {
				return false
			}
		}
		return true
	})
	phase2Elapsed := time.Since(phase2Start)
	t.Logf("Phase 2 (4->6 Stores) converged to 5 Data Shards + 1/1/1/1/1/1 joint leadership under live load in %v (foreground ops=%d)", phase2Elapsed, foregroundOps.Load())

	// Phase 3: Post-convergence steady-state election stability under continued live load!
	settledTerms := make(map[uint64]uint64)
	allGroups := []uint64{catalogGroupID}
	for _, r := range catalogLeader().node.catalog.Routes() {
		allGroups = append(allGroups, r.Target.ShardId)
	}
	for _, gid := range allGroups {
		ldr := f.leader(gid)
		st, err := ldr.node.localReplica(gid).raft.Status(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		settledTerms[gid] = st.GetTerm()
	}
	opsBeforeQuietCheck := foregroundOps.Load()
	f.wait("continued post-convergence writes", func() bool {
		return foregroundOps.Load() >= opsBeforeQuietCheck+25
	})
	for _, gid := range allGroups {
		ldr := f.leader(gid)
		st, err := ldr.node.localReplica(gid).raft.Status(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if st.GetTerm() != settledTerms[gid] {
			t.Fatalf("group %d experienced spontaneous post-convergence election (%d -> %d)", gid, settledTerms[gid], st.GetTerm())
		}
	}

	// Stop foreground traffic and verify 100% of acknowledged writes across all 5 Data Shards!
	stopWriter()
	writerWG.Wait()

	ackedMu.Lock()
	expected := make(map[string]keyExpectation, len(acked))
	var ackedExpected int
	for k, v := range acked {
		cp := keyExpectation{acked: v.acked, attempts: slices.Clone(v.attempts)}
		expected[k] = cp
		if len(v.acked.revision) > 0 {
			ackedExpected++
		}
	}
	ackedMu.Unlock()

	routes := catalogLeader().node.catalog.Routes()
	if len(routes) != 5 {
		t.Fatalf("expected 5 data shards after 3->4->6 scale-out, got %d", len(routes))
	}
	var scannedAcked int
	var prevKey []byte
	ks1Start := mvcc.PhysicalPosition("default", nil)
	ks1End := mvcc.KeyspaceEnd("default")
	for _, r := range routes {
		start := r.Range.GetStart()
		if len(start) == 0 || bytes.Compare(start, ks1Start) < 0 {
			start = ks1Start
		}
		end := r.Range.GetEnd()
		if len(end) == 0 || bytes.Compare(end, ks1End) > 0 {
			end = ks1End
		}
		if bytes.Compare(start, end) >= 0 {
			continue
		}
		var after []byte
		for {
			scanResp := f.scan(&cluster.ScanRequest{
				Target:           r.Target,
				Keyspace:         "default",
				Limit:            100,
				PhysicalRange:    &cluster.PhysicalKeyRange{Start: start, End: end},
				PhysicalAfterKey: after,
			})
			for _, rec := range scanResp.GetRecords() {
				if prevKey != nil && bytes.Compare(prevKey, rec.Key) >= 0 {
					t.Fatalf("ordered scan violated monotonicity: %x >= %x", prevKey, rec.Key)
				}
				prevKey = slices.Clone(rec.Key)
				if exp, ok := expected[string(rec.Key)]; ok {
					matchedAcked := len(exp.acked.revision) > 0 &&
						bytes.Equal(rec.Value, exp.acked.value) &&
						bytes.Equal(rec.Revision, exp.acked.revision)
					matchedAmbiguous := false
					if !matchedAcked {
						for _, amb := range exp.attempts {
							if bytes.Equal(rec.Value, amb) {
								matchedAmbiguous = true
								break
							}
						}
					}
					if !matchedAcked && !matchedAmbiguous {
						t.Fatalf("key %x mismatch: got (%q, %x), want acked (%q, %x) or subsequent ambiguous attempt %q",
							rec.Key, rec.Value, rec.Revision, exp.acked.value, exp.acked.revision, exp.attempts)
					}
					if len(exp.acked.revision) > 0 {
						scannedAcked++
					}
				}
				after = mvcc.PhysicalPosition("default", rec.Key)
			}
			if !scanResp.GetHasMore() {
				break
			}
		}
	}
	if scannedAcked != ackedExpected {
		t.Fatalf("verified %d keys via ordered cross-shard scan, want all %d acknowledged keys", scannedAcked, ackedExpected)
	}
}

func TestAutomaticSplitPreflightDeferralsAndBoundedCatalogHistory(t *testing.T) {
	ensureTestPKI(t)

	f := openQualificationCluster(t, "execute", true, "secondary:")
	catalogLeader := func() *qualificationStore { return f.leader(catalogGroupID) }
	route2 := catalogLeader().node.catalog.Route(2)
	incarnation := route2.Target.ClusterIncarnation
	tickInput := automaticTickRequest{Incarnation: incarnation}

	f.start(4)
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(incarnation, 0x51),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	})
	f.wait("initial Store capabilities reconciled", func() bool {
		cat := catalogLeader().node.catalog
		for id := uint64(1); id <= 4; id++ {
			if cat.StoreCapabilities(id) == nil {
				return false
			}
		}
		return true
	})

	keys := [][]byte{[]byte("alpha"), []byte("bravo"), []byte("mike"), []byte("zulu")}
	for i, k := range keys {
		f.apply(2, f.onePhase(route2.Target, k, []byte(fmt.Sprintf("v-%d", i))))
	}
	shardsCaughtUp := func() bool {
		catRep := catalogLeader().node.localReplica(catalogGroupID)
		if !splitLeaderHealthy(f.ctx, catRep, 2, nil) {
			return false
		}
		for _, r := range catalogLeader().node.catalog.Routes() {
			gid := r.Target.ShardId
			var leaderRep *raftReplica
			for _, rep := range r.Replicas {
				if rep.Learner {
					continue
				}
				local := f.stores[rep.Store.StoreId].node.localReplica(gid)
				if local != nil && local.raft.IsLeader() {
					leaderRep = local
					break
				}
			}
			if leaderRep == nil || !splitLeaderHealthy(f.ctx, leaderRep, 2, r) {
				return false
			}
			st, err := leaderRep.raft.Status(f.ctx)
			if err != nil || st.GetCommit() == 0 {
				return false
			}
			for _, rep := range r.Replicas {
				if rep.Learner {
					continue
				}
				local := f.stores[rep.Store.StoreId].node.localReplica(gid)
				if local == nil || local.raft.Applied() < st.GetCommit() {
					return false
				}
			}
		}
		return true
	}
	f.wait("shard voters caught up after initial writes", shardsCaughtUp)

	policy := testSplitPolicy()
	policy.MaxReplicaLag = 2
	// Cap total Catalog operations budget to 3 (1 RegisterStore(4) + 1 SplitShard + 1 paired MoveReplica)
	// to verify bounded Catalog automatic operation history & checkpoint size without unbounded growth.
	limits := &catalog.AutomaticLimits{
		Operations: 3, OperationBytes: 1 << 20, Shards: 6, Active: 1, PerStore: 1, CooldownSecs: 1, FenceSecs: 75,
	}
	policyRev := uint64(0)
	setPolicy := func(targets ...*cluster.ShardRoute) {
		t.Helper()
		enabled := true
		now := time.Now()
		ev := make([]automaticEvidence, 0, len(targets))
		for _, r := range targets {
			ev = append(ev, automaticEvidence{Target: r.Target, Evidence: testSplitEvidence(now, r)})
		}
		var out catalog.AutomaticCommandResult
		f.call(catalogLeader(), f.operator, http.MethodPost, automaticPolicyPath, automaticPolicyUpdate{
			Revision:     policyRev,
			Enabled:      &enabled,
			Limits:       limits,
			Policy:       &policy,
			Destinations: []uint64{4},
			Evidence:     ev,
		}, &out, http.StatusOK)
		policyRev = out.Revision
	}

	statuses := func() []catalog.AutomaticStatus {
		t.Helper()
		var out struct{ Operations []catalog.AutomaticStatus }
		f.call(catalogLeader(), f.operator, http.MethodGet, automaticStatusPath, nil, &out, http.StatusOK)
		return out.Operations
	}

	catalogCommit := func() uint64 {
		t.Helper()
		st, err := catalogLeader().node.localReplica(catalogGroupID).raft.Status(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		return st.GetCommit()
	}

	setPolicy(route2)
	f.installSplitWindows(route2.Target, keys)

	unthrottledTick := func() automaticTickResult {
		t.Helper()
		for {
			ldr := catalogLeader()
			for !ldr.node.automaticBusy.CompareAndSwap(false, true) {
				time.Sleep(time.Millisecond)
			}
			ldr.node.automaticNext = time.Time{}
			ldr.node.automaticBusy.Store(false)
			code, raw, err := f.exchange(ldr, f.controller, http.MethodPost, automaticTickPath, tickInput)
			if err == nil && code == http.StatusConflict {
				time.Sleep(2 * time.Millisecond)
				continue
			}
			if err != nil {
				t.Fatalf("POST %s: %v", automaticTickPath, err)
			}
			if code != http.StatusOK {
				t.Fatalf("POST %s: status %d (%s)", automaticTickPath, code, raw)
			}
			var out automaticTickResult
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatalf("decode %s: %v", automaticTickPath, err)
			}
			return out
		}
	}

	// 1. Low-space preflight deferral ("headroom") must emit 0 Catalog operations and 0 Raft commits across repeated ticks.
	f.stores[2].node.forceLowSplitSpace.Store(true)
	commitBeforeLowSpace := catalogCommit()
	for range 20 {
		out := unthrottledTick()
		if out.Reason != "headroom" {
			t.Fatalf("expected low-space preflight deferral reason 'headroom', got %q", out.Reason)
		}
	}
	if ops := statuses(); len(ops) != 0 {
		t.Fatalf("low-space deferral leaked automatic operations: %v", ops)
	}
	if got := catalogCommit(); got != commitBeforeLowSpace {
		t.Fatalf("low-space deferral churned Catalog Raft log (%d -> %d)", commitBeforeLowSpace, got)
	}
	f.stores[2].node.forceLowSplitSpace.Store(false)

	// 2. Follower Raft lag preflight deferral ("unhealthy") must also emit 0 Catalog operations and 0 Raft commits.
	serving2 := f.leader(2)
	var follower *qualificationStore
	for _, peer := range f.stores[1:4] {
		if peer != serving2 && peer != catalogLeader() {
			follower = peer
			break
		}
	}
	if follower == nil {
		for _, peer := range f.stores[1:4] {
			if peer != serving2 {
				follower = peer
				break
			}
		}
	}
	follower.pauseRaftMessages.Store(true)
	for i := range 6 {
		f.apply(2, f.onePhase(route2.Target, keys[0], []byte(fmt.Sprintf("lag-%d", i))))
	}
	f.installSplitWindows(route2.Target, keys)
	commitBeforeLag := catalogCommit()
	for range 20 {
		out := unthrottledTick()
		if out.Reason != "unhealthy" {
			t.Fatalf("expected lagging-voter preflight deferral reason 'unhealthy', got %q", out.Reason)
		}
	}
	if ops := statuses(); len(ops) != 0 {
		t.Fatalf("replica-lag deferral leaked automatic operations: %v", ops)
	}
	if got := catalogCommit(); got != commitBeforeLag {
		t.Fatalf("replica-lag deferral churned Catalog Raft log (%d -> %d)", commitBeforeLag, got)
	}
	follower.pauseRaftMessages.Store(false)
	f.wait("lagging voter catches up", shardsCaughtUp)

	// 3. Destination Store 4 low-space deferral ("capacity"): admit split while Store 4 has space
	// (so placement to Store 4 is planned), then induce low space on Store 4 before placement executes.
	setPolicy(route2)
	f.installSplitWindows(route2.Target, keys)
	outAdmit := unthrottledTick()
	if outAdmit.Reason != "admitted" {
		t.Fatalf("expected automatic split admission, got %q", outAdmit.Reason)
	}
	f.stores[4].node.forceLowSplitSpace.Store(true)
	f.wait("split settles with placement deferred by destination capacity", func() bool {
		_ = unthrottledTick()
		plan, _, err := catalogLeader().node.collectClusterLeaderPlan(f.ctx, false)
		if err != nil || !plan.JointLeadersBalanced || !shardsCaughtUp() {
			return false
		}
		_ = unthrottledTick()
		ops := statuses()
		return len(ops) == 1 && ops[0].PlacementState == "pending" && ops[0].PlacementNote == catalog.PlacementCapacity
	})
	commitDuringCapacityDeferral := catalogCommit()
	for range 20 {
		_ = unthrottledTick()
	}
	if got := catalogCommit(); got != commitDuringCapacityDeferral {
		t.Fatalf("destination capacity deferral churned Catalog Raft log (%d -> %d)", commitDuringCapacityDeferral, got)
	}

	// Clear destination low-space and verify MoveReplica completes cleanly.
	f.stores[4].node.forceLowSplitSpace.Store(false)
	f.wait("deferred MoveReplica completes once destination headroom recovers", func() bool {
		_ = unthrottledTick()
		ops := statuses()
		return len(ops) == 1 && ops[0].PlacementState == "moved"
	})

	// 4. Wait for the 1s cooldown to pass, then attempt a second automatic split with Limits.Operations=3
	// already saturated (RegisterStore + SplitShard + MoveReplica) and verify "budget" deferral keeps Catalog
	// operation count and Raft log strictly bounded across repeated ticks and a Catalog checkpoint!
	time.Sleep(1200 * time.Millisecond)
	r2After := catalogLeader().node.catalog.Route(2)
	f.installSplitWindows(r2After.Target, [][]byte{[]byte("alpha"), []byte("bravo")})
	setPolicy(r2After)
	outBudget := unthrottledTick()
	if outBudget.Reason != "budget" {
		t.Fatalf("expected exhausted Limits.Operations=3 to defer with 'budget', got %q", outBudget.Reason)
	}
	commitAtBudget := catalogCommit()
	for range 20 {
		f.installSplitWindows(catalogLeader().node.catalog.Route(2).Target, [][]byte{[]byte("alpha"), []byte("bravo")})
		if out := unthrottledTick(); out.Reason != "budget" {
			t.Fatalf("expected repeated exhausted-budget deferral 'budget', got %q", out.Reason)
		}
	}
	if got := catalogCommit(); got != commitAtBudget {
		t.Fatalf("exhausted-budget deferral churned Catalog Raft log (%d -> %d)", commitAtBudget, got)
	}
	if ops := statuses(); len(ops) != 1 {
		t.Fatalf("expected exactly 1 bounded automatic split+move record, got %d", len(ops))
	}
	snap, err := catalogLeader().node.catalog.Snapshot(commitAtBudget)
	if err != nil {
		t.Fatalf("capture Catalog snapshot after bounded automatic history: %v", err)
	}
	if len(snap) >= catalog.MaxSnapshotBytes/4 {
		t.Fatalf("Catalog snapshot unexpectedly large (%d bytes)", len(snap))
	}
}
