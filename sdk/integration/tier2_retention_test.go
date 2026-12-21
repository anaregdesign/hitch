package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"maps"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

type tierRetention struct {
	SelectedBytes uint64 `json:"selected_state_bytes"`
	TarpLiveBytes uint64 `json:"tarp_live_record_bytes"`
	HistoryPruned uint64 `json:"history_pruned_bytes_total"`
	PhasePruned   uint64 `json:"terminal_pruned_bytes_total"`
	Certified     uint64 `json:"certified_phase_floor"`
	MinReadFloor  uint64 `json:"min_read_floor"`
	MaxReadFloor  uint64 `json:"max_read_floor"`
	Intents       uint64 `json:"unresolved_replica_intents"`
	Expired       uint64 `json:"expiry_decisions_total"`
}

func TestTier2Retention(t *testing.T) {
	tierRun(t, "gate4-retention", func(ctx context.Context, t *testing.T, dir string, evidence map[string]any) {
		f := newTierFixture(ctx, t, dir, false, false, true, false)
		anchor := []byte{0x20, 'c'}
		put(t, ctx, f.direct, anchor, anchor)
		before, err := f.direct.Get(ctx, &kv.GetRequest{Key: anchor})
		if err != nil || len(before.GetReadView()) == 0 {
			t.Fatalf("could not obtain the pre-churn Read View: %v, %v", before, err)
		}
		if got, err := f.direct.Get(ctx, &kv.GetRequest{Key: anchor, ReadView: before.ReadView}); err != nil ||
			!bytes.Equal(got.GetRecord().GetRevision(), before.Record.Revision) {
			t.Fatalf("unchanged Read View did not validate: %v, %v", got, err)
		}
		f.checkPairRoutes(ctx)
		expected := make(map[string][]byte)
		a, b := []byte{0x10, 'e'}, []byte{0xf0, 'e'}

		ref := f.abandonIntent(ctx, a, b)
		pinned := f.retentionSample(ctx)
		evidence["pending_before_expiry"] = pinned
		if pinned.Intents < 2 {
			t.Fatalf("both real Raft prewrites must create intents: %+v", pinned)
		}
		wait, cancel := context.WithTimeout(ctx, 20*time.Second)
		startExpiry := time.Now()
		var expired tierRetention
		err = tierPollSlow(wait, func() bool {
			expired = f.retentionSample(ctx)
			return expired.Expired > pinned.Expired && expired.Intents == 0
		})
		cancel()
		evidence["expired_intents"] = map[string]any{"after": expired, "elapsed_ms": time.Since(startExpiry).Milliseconds(), "start_ts": ref.StartTs}
		if err != nil {
			t.Fatalf("abandoned transaction did not resolve both locks: %+v, %v", expired, err)
		}
		status, err := f.primaryStatus(ctx, ref)
		if err != nil || status.GetRolledBack() == nil {
			t.Fatalf("lease expiry did not record a durable rollback: %v, %v", status, err)
		}
		for _, key := range [][]byte{a, b} {
			if value, err := f.gateway.Get(ctx, &kv.GetRequest{Key: key}); err != nil || value.GetRecord() != nil {
				t.Fatalf("expired intent became visible: %x: %v, %v", key, value, err)
			}
		}

		// Keep one fixed, nonempty bootstrap seed. Its frozen versions are
		// needed for child recovery and are not inputs to the GC sweep.
		const seedGenerations = 4
		f.churn(ctx, 0, seedGenerations, anchor, expected)
		preSplit := f.retentionSample(ctx)
		parent, child := f.split(ctx, []byte{0xc0})
		f.checkRetained(ctx, expected)
		postSplit := f.retentionSample(ctx)
		evidence["split"] = map[string]any{"parent": parent.Target.ShardId, "child": child.Target.ShardId,
			"seed_generations": seedGenerations, "before": preSplit, "after": postSplit}

		type cycle struct {
			Round           int           `json:"round"`
			Before          tierRetention `json:"before_gc"`
			After           tierRetention `json:"after_gc"`
			LogicalPerStore uint64        `json:"logical_live_bytes_per_store"`
			Ratio           float64       `json:"selected_to_logical_live"`
			ElapsedMS       int64         `json:"elapsed_ms"`
		}
		var cycles []cycle
		previous := postSplit
		for round := 1; round <= 2; round++ {
			var pin, shortPin *cluster.OnlineBackupPin
			var expectedAtBackup map[string][]byte
			if round == 2 {
				expectedAtBackup = make(map[string][]byte, len(expected))
				for k, v := range expected {
					if v != nil {
						expectedAtBackup[k] = bytes.Clone(v)
					} else {
						expectedAtBackup[k] = nil
					}
				}
				pin = f.beginOnlineBackup(ctx, parent.Target.ClusterIncarnation, 300_000)
				// Let Stores reconcile min_active_backup_ts before churning round 2 generations.
				tierSleep(ctx, 800*time.Millisecond)
			}
			f.churn(ctx, round, 14, anchor, expected)
			var logical uint64
			for key, value := range expected {
				if value != nil {
					logical += uint64(len(key) + len(value))
				}
			}
			if logical == 0 {
				t.Fatal("fixture has no live logical bytes")
			}
			busy := f.retentionSample(ctx)
			minFloorTarget := previous.MinReadFloor
			if round == 2 {
				holdWait, holdCancel := context.WithTimeout(ctx, 90*time.Second)
				var held tierRetention
				holdErr := tierPollSlow(holdWait, func() bool {
					held = f.retentionSample(ctx)
					return held.MaxReadFloor == pin.BackupTs && held.MinReadFloor <= pin.BackupTs
				})
				holdCancel()
				if holdErr != nil || held.MaxReadFloor != pin.BackupTs || held.MinReadFloor > pin.BackupTs {
					t.Fatalf("OnlineBackupPin backup_ts=%d failed to clamp ReadFloor (prev=%d min=%d max=%d err=%v)",
						pin.BackupTs, previous.MinReadFloor, held.MinReadFloor, held.MaxReadFloor, holdErr)
				}
				exported := f.exportOnlineBackup(ctx, pin)
				for key, want := range expectedAtBackup {
					got, ok := exported[key]
					if (want != nil) != ok || (want != nil && !bytes.Equal(got, want)) {
						t.Fatalf("ExportBackupRange at backup_ts=%d mismatch for key %x: got present=%t len=%d, want present=%t len=%d",
							pin.BackupTs, []byte(key), ok, len(got), want != nil, len(want))
					}
				}
				// Exercise both explicit ReleaseOnlineBackup and short-TTL lease expiry without coordinator contact.
				shortPin = f.beginOnlineBackup(ctx, parent.Target.ClusterIncarnation, 1500)
				f.releaseOnlineBackup(ctx, pin)
				f.waitOnlineBackupsCleared(ctx, parent.Target.ClusterIncarnation)
				minFloorTarget = max(minFloorTarget, shortPin.BackupTs)
				evidence["online_backup_hold"] = map[string]any{
					"backup_ts":         pin.BackupTs,
					"short_lease_ts":    shortPin.BackupTs,
					"held_min_floor":    held.MinReadFloor,
					"held_max_floor":    held.MaxReadFloor,
					"exported_keys":     len(exported),
					"expected_live_set": len(expectedAtBackup),
				}
			}
			start := time.Now()
			wait, cancel := context.WithTimeout(ctx, 6*time.Minute)
			var stable tierRetention
			err = tierPollSlow(wait, func() bool {
				stable = f.retentionSample(ctx)
				return stable.Intents == 0 && stable.MinReadFloor > minFloorTarget &&
					stable.Certified > max(previous.Certified, ref.StartTs) &&
					stable.HistoryPruned > previous.HistoryPruned && stable.PhasePruned > previous.PhasePruned &&
					stable.TarpLiveBytes <= 6*3*logical &&
					stable.SelectedBytes < busy.SelectedBytes && stable.SelectedBytes <= 8*3*logical
			})
			cancel()
			cycles = append(cycles, cycle{round, busy, stable, logical, float64(stable.SelectedBytes) / float64(3*logical),
				time.Since(start).Milliseconds()})
			evidence["cycles"] = cycles
			if err != nil {
				t.Fatalf("cycle %d did not reclaim history or bound storage after %v: before %+v after %+v",
					round, time.Since(start), busy, stable)
			}
			f.checkRetained(ctx, expected)
			previous = stable
		}
		if cycles[1].Ratio > cycles[0].Ratio*1.35+0.25 {
			t.Errorf("retained storage continued growing for a fixed live set: %v to %v", cycles[0].Ratio, cycles[1].Ratio)
		}
		_, stale := f.direct.Get(ctx, &kv.GetRequest{Key: anchor, ReadView: before.ReadView})
		fresh, err := f.gateway.Get(ctx, &kv.GetRequest{Key: anchor})
		evidence["abandoned_view_rejected"] = errors.Is(stale, sdk.ErrReadViewChanged)
		if !errors.Is(stale, sdk.ErrReadViewChanged) || err != nil || len(fresh.GetReadView()) == 0 ||
			bytes.Equal(fresh.GetRecord().GetRevision(), before.Record.Revision) {
			t.Fatalf("abandoned Read View was not invalidated while retention advanced: stale %v, fresh %v/%v", stale, fresh, err)
		}
	})
}

func tierPollSlow(ctx context.Context, predicate func() bool) error {
	for ctx.Err() == nil {
		if predicate() {
			return nil
		}
		tierSleep(ctx, time.Second)
	}
	return ctx.Err()
}

func (f *tierFixture) retentionSample(ctx context.Context) tierRetention {
	f.t.Helper()
	s := tierRetention{MinReadFloor: ^uint64(0)}
	for id := uint64(1); id <= 3; id++ {
		metrics, err := f.metrics(ctx, id)
		if err != nil {
			f.t.Fatalf("collect Store %d maintenance metrics: %v", id, err)
		}
		for _, name := range []string{"tarp_selected_bytes", "tarp_live_bytes", "mvcc_history_pruned_bytes_total",
			"mvcc_transaction_metadata_reclaimed_bytes_total", "catalog_phase_floor_certified", `mvcc_read_floor{aggregate="min"}`,
			`mvcc_read_floor{aggregate="max"}`, "unresolved_intents", "recovery_expiry_decisions_total", "tarp_cache_pool_total_budget_bytes",
			"tarp_cache_pool_value_bytes", "tarp_cache_pool_page_bytes", "tarp_cache_pool_active_dbs", "raft_groups"} {
			if _, ok := metrics["hitch_store_"+name]; !ok {
				f.t.Fatalf("Store %d does not expose maintenance metric %s", id, name)
			}
		}
		// One Tarp database per local group (Catalog and each shard), plus
		// assignments. StoreWAL uses separate files. Include the split child.
		groups := metrics["hitch_store_raft_groups"]
		active := metrics["hitch_store_tarp_cache_pool_active_dbs"]
		used := metrics["hitch_store_tarp_cache_pool_value_bytes"] + metrics["hitch_store_tarp_cache_pool_page_bytes"]
		budget := metrics["hitch_store_tarp_cache_pool_total_budget_bytes"]
		if groups < 3 || active < groups+1 || budget == 0 || used > budget {
			f.t.Fatalf("Store %d CachePool invariant violated: used=%d budget=%d active_dbs=%d groups=%d",
				id, used, budget, active, groups)
		}
		s.SelectedBytes += metrics["hitch_store_tarp_selected_bytes"]
		s.TarpLiveBytes += metrics["hitch_store_tarp_live_bytes"]
		s.HistoryPruned += metrics["hitch_store_mvcc_history_pruned_bytes_total"]
		s.PhasePruned += metrics["hitch_store_mvcc_transaction_metadata_reclaimed_bytes_total"]
		s.Certified = max(s.Certified, metrics["hitch_store_catalog_phase_floor_certified"])
		s.MinReadFloor = min(s.MinReadFloor, metrics[`hitch_store_mvcc_read_floor{aggregate="min"}`])
		s.MaxReadFloor = max(s.MaxReadFloor, metrics[`hitch_store_mvcc_read_floor{aggregate="max"}`])
		s.Intents += metrics["hitch_store_unresolved_intents"]
		s.Expired += metrics["hitch_store_recovery_expiry_decisions_total"]
	}
	return s
}

func (f *tierFixture) abandonIntent(ctx context.Context, a, b []byte) *cluster.TxnRef {
	f.t.Helper()
	return f.leaveIntents(ctx, a, b, true)
}

func (f *tierFixture) leaveIntents(ctx context.Context, a, b []byte, includePrimary bool) *cluster.TxnRef {
	// After a replica move the Catalog leader may not host the shard.
	// Discover the serving replica independently below.
	catalog, left := f.lookupPlacement(ctx, a, false)
	_, right := f.lookupPlacement(ctx, b, false)
	ref := f.allocateRef(ctx, catalog, left, a)
	for _, item := range []struct {
		key   []byte
		route *cluster.ShardRoute
	}{{a, left}, {b, right}} {
		if !includePrimary && bytes.Equal(item.key, a) {
			continue
		}
		id := f.leader(ctx, item.route, item.key, 0)
		client := clusterv1connect.NewTransactionServiceClient(f.coord, f.storeOrigin(id))
		req := &cluster.PrewriteRequest{Target: item.route.Target, Transaction: ref,
			WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{tierMutation(item.key, []byte("never committed"))}}}
		if bytes.Equal(item.key, a) {
			req.Primary = &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{a, b}}
		}
		hop, cancel := context.WithTimeout(ctx, tierDeadline)
		result, err := client.Prewrite(hop, connect.NewRequest(req))
		cancel()
		if err != nil || result.Msg.GetPrepared() == nil {
			f.t.Fatalf("could not stage real intent at %x: %v, %v", item.key, result, err)
		}
	}
	return ref
}

func (f *tierFixture) churn(ctx context.Context, round, generations int, anchor []byte, expected map[string][]byte) {
	f.t.Helper()
	for generation := range generations {
		req := new(kv.ApplyRequest)
		value := bytes.Repeat([]byte{byte(round), byte(generation)}, 1024)
		req.Mutations = append(req.Mutations, tierMutation(anchor, value))
		expected[string(anchor)] = value
		for _, prefix := range []byte{0x22, 0xa0, 0xf0} {
			for i := range 12 {
				key := []byte{prefix, 'c', byte(i)}
				if i%4 == 0 && generation%2 != 0 {
					req.Mutations = append(req.Mutations, &kv.Mutation{Key: key, Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}})
					expected[string(key)] = nil
				} else {
					req.Mutations = append(req.Mutations, tierMutation(key, value))
					expected[string(key)] = value
				}
			}
		}
		wait, cancel := context.WithTimeout(ctx, 12*time.Second)
		err := tierPoll(wait, func() (bool, error) {
			hop, done := context.WithTimeout(wait, 8*time.Second)
			reply, err := f.direct.Apply(hop, req)
			done()
			switch {
			case errors.Is(err, sdk.ErrTransactionConflict), connect.CodeOf(err) == connect.CodeAborted:
				return false, nil // The previous 2PC's secondary resolution or lease-expiry rollback can still be settling.
			case err != nil:
				return false, err
			case len(reply.GetApplied().GetRevision()) == 0:
				return false, errors.New("churn did not receive an applied revision")
			default:
				return true, nil
			}
		})
		cancel()
		if err != nil {
			f.t.Fatalf("round %d/%d churn did not commit: %v", round, generation, err)
		}
		wait, cancel = context.WithTimeout(ctx, 12*time.Second)
		err = tierPollSlow(wait, func() bool { return f.retentionSample(ctx).Intents == 0 })
		cancel()
		if err != nil {
			f.t.Fatalf("round %d/%d still has unresolved 2PC locks: %v", round, generation, err)
		}
	}
}

func (f *tierFixture) checkRetained(ctx context.Context, expected map[string][]byte) {
	f.t.Helper()
	for key, want := range expected {
		for _, space := range []kvKeyspace{f.direct, f.gateway} {
			hop, cancel := context.WithTimeout(ctx, tierDeadline)
			reply, err := space.Get(hop, &kv.GetRequest{Key: []byte(key)})
			cancel()
			got := reply.GetRecord()
			if err != nil || (want == nil) != (got == nil) ||
				(want != nil && (!bytes.Equal(got.GetValue(), want) || len(got.GetRevision()) == 0)) {
				f.t.Fatalf("live set changed after maintenance at %x: found %t, err %v", key, got != nil, err)
			}
		}
	}
}

func (f *tierFixture) split(ctx context.Context, boundary []byte) (left, child *cluster.ShardRoute) {
	f.t.Helper()
	_, parent := f.lookupPlacement(ctx, boundary, false)
	f.change(ctx, parent, &cluster.SubmitTopologyChangeRequest{Change: &cluster.SubmitTopologyChangeRequest_SplitShard{
		SplitShard: &cluster.SplitShard{Target: parent.Target, PhysicalSplitKey: physicalKeyFor(sdk.DefaultKeyspace, boundary)},
	}})
	leftProbe := []byte{0x01}
	if len(parent.Range.Start) > 0 {
		if idx := bytes.IndexByte(parent.Range.Start, 0); idx >= 0 && idx+1 < len(parent.Range.Start) {
			leftProbe = bytes.Clone(parent.Range.Start[idx+1:])
		}
	}
	_, left = f.lookupPlacement(ctx, leftProbe, false)
	_, child = f.lookupPlacement(ctx, boundary, false)
	if child.Target.ShardId == parent.Target.ShardId || left.Target.RangeEpoch <= parent.Target.RangeEpoch {
		f.t.Fatalf("Split did not publish updated left/child routes at %x", boundary)
	}
	return left, child
}

func (f *tierFixture) beginOnlineBackup(ctx context.Context, incarnation []byte, ttlMS uint64) *cluster.OnlineBackupPin {
	f.t.Helper()
	backupID := make([]byte, 16)
	if _, err := rand.Read(backupID); err != nil {
		f.t.Fatal(err)
	}
	client := f.operatorHTTP()
	defer client.CloseIdleConnections()
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var pin *cluster.OnlineBackupPin
	var last error
	if err := tierPoll(wait, func() (bool, error) {
		for id := uint64(1); id <= 3; id++ {
			admin := clusterv1connect.NewBackupAdminServiceClient(client, f.storeOrigin(id))
			hop, done := context.WithTimeout(wait, time.Second)
			resp, err := admin.BeginOnlineBackup(hop, connect.NewRequest(&cluster.BeginOnlineBackupRequest{
				ClusterIncarnation: incarnation,
				BackupId:           backupID,
				TtlMs:              ttlMS,
			}))
			done()
			if err == nil && resp.Msg.GetPin().GetBackupTs() > 0 {
				pin = resp.Msg.Pin
				return true, nil
			}
			last = err
		}
		return false, nil
	}); err != nil {
		f.t.Fatalf("BeginOnlineBackup failed: %v (last=%v)", err, last)
	}
	return pin
}

func (f *tierFixture) releaseOnlineBackup(ctx context.Context, pin *cluster.OnlineBackupPin) {
	f.t.Helper()
	client := f.operatorHTTP()
	defer client.CloseIdleConnections()
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var last error
	if err := tierPoll(wait, func() (bool, error) {
		for id := uint64(1); id <= 3; id++ {
			admin := clusterv1connect.NewBackupAdminServiceClient(client, f.storeOrigin(id))
			hop, done := context.WithTimeout(wait, time.Second)
			_, err := admin.ReleaseOnlineBackup(hop, connect.NewRequest(&cluster.ReleaseOnlineBackupRequest{
				ClusterIncarnation: pin.ClusterIncarnation,
				BackupId:           pin.BackupId,
				ExpectedBackupTs:   pin.BackupTs,
			}))
			done()
			if err == nil {
				return true, nil
			}
			last = err
		}
		return false, nil
	}); err != nil {
		f.t.Fatalf("ReleaseOnlineBackup failed: %v (last=%v)", err, last)
	}
}

func (f *tierFixture) waitOnlineBackupsCleared(ctx context.Context, incarnation []byte) {
	f.t.Helper()
	client := f.operatorHTTP()
	defer client.CloseIdleConnections()
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	var last error
	if err := tierPoll(wait, func() (bool, error) {
		for id := uint64(1); id <= 3; id++ {
			admin := clusterv1connect.NewBackupAdminServiceClient(client, f.storeOrigin(id))
			hop, done := context.WithTimeout(wait, time.Second)
			resp, err := admin.GetOnlineBackup(hop, connect.NewRequest(&cluster.GetOnlineBackupRequest{
				ClusterIncarnation: incarnation,
			}))
			done()
			if err == nil {
				return resp.Msg.GetMinActiveBackupTs() == 0 && len(resp.Msg.GetActivePins()) == 0, nil
			}
			last = err
		}
		return false, nil
	}); err != nil {
		f.t.Fatalf("OnlineBackupPins did not clear after release + lease expiry: %v (last=%v)", err, last)
	}
}

func (f *tierFixture) exportOnlineBackup(ctx context.Context, pin *cluster.OnlineBackupPin) map[string][]byte {
	f.t.Helper()
	client := f.operatorHTTP()
	client.Timeout = 0
	defer client.CloseIdleConnections()
	records := make(map[string][]byte)
	var cursor []byte
	for {
		probeKey := cursor
		if len(probeKey) == 0 {
			probeKey = physicalKeyFor("a", nil)
		}
		var route *cluster.ShardRoute
		wait, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := tierPoll(wait, func() (bool, error) {
			for id := uint64(1); id <= 3; id++ {
				placement := clusterv1connect.NewPlacementServiceClient(f.coord, f.storeOrigin(id))
				hop, done := context.WithTimeout(wait, time.Second)
				resp, lookupErr := placement.LookupShard(hop, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: probeKey}))
				done()
				if lookupErr == nil && resp.Msg.GetRoute().GetTarget().GetShardId() != 0 {
					route = resp.Msg.Route
					return true, nil
				}
			}
			return false, nil
		})
		cancel()
		if err != nil {
			f.t.Fatalf("LookupShard(%x) during ExportBackupRange: %v", cursor, err)
		}

		var complete *cluster.BackupRangeComplete
		var lastErr error
		for _, rep := range route.GetReplicas() {
			storeID := rep.GetStore().GetStoreId()
			backupClient := clusterv1connect.NewStoreBackupServiceClient(client, f.storeOrigin(storeID))
			hop, done := context.WithTimeout(ctx, 15*time.Second)
			stream, callErr := backupClient.ExportBackupRange(hop, connect.NewRequest(&cluster.ExportBackupRangeRequest{
				Target:        route.Target,
				BackupId:      pin.BackupId,
				BackupTs:      pin.BackupTs,
				PhysicalRange: &cluster.PhysicalKeyRange{Start: cursor},
				MaxChunkBytes: 256 << 10,
			}))
			if callErr != nil {
				done()
				lastErr = callErr
				continue
			}
			batchRecords := make(map[string][]byte)
			for stream.Receive() {
				msg := stream.Msg()
				if batch := msg.GetBatch(); batch != nil {
					for _, rec := range batch.GetRecords() {
						if rec.GetCommitTs() > pin.BackupTs {
							done()
							f.t.Fatalf("ExportBackupRange returned record commit_ts=%d > backup_ts=%d", rec.GetCommitTs(), pin.BackupTs)
						}
						if rec.GetKeyspace() == sdk.DefaultKeyspace {
							batchRecords[string(rec.GetLogicalKey())] = bytes.Clone(rec.GetValue())
						}
					}
				}
				if c := msg.GetComplete(); c != nil {
					complete = c
				}
			}
			recvErr := stream.Err()
			done()
			if recvErr == nil && complete != nil {
				maps.Copy(records, batchRecords)
				break
			}
			complete = nil
			lastErr = recvErr
		}
		if complete == nil {
			f.t.Fatalf("ExportBackupRange failed for shard %d at cursor %x: %v", route.Target.ShardId, cursor, lastErr)
		}
		if len(complete.GetCoveredEnd()) == 0 {
			return records
		}
		if bytes.Compare(complete.GetCoveredEnd(), cursor) <= 0 {
			f.t.Fatalf("ExportBackupRange covered_end %x did not advance cursor %x", complete.GetCoveredEnd(), cursor)
		}
		cursor = bytes.Clone(complete.GetCoveredEnd())
	}
}
