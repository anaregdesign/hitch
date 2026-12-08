package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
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
			start := time.Now()
			wait, cancel := context.WithTimeout(ctx, 4*time.Minute)
			var stable tierRetention
			err = tierPollSlow(wait, func() bool {
				stable = f.retentionSample(ctx)
				return stable.Intents == 0 && stable.MinReadFloor > previous.MinReadFloor &&
					stable.Certified > max(previous.Certified, ref.StartTs) &&
					stable.HistoryPruned > previous.HistoryPruned && stable.PhasePruned > previous.PhasePruned &&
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
			"unresolved_intents", "recovery_expiry_decisions_total"} {
			if _, ok := metrics["hitch_store_"+name]; !ok {
				f.t.Fatalf("Store %d does not expose maintenance metric %s", id, name)
			}
		}
		s.SelectedBytes += metrics["hitch_store_tarp_selected_bytes"]
		s.TarpLiveBytes += metrics["hitch_store_tarp_live_bytes"]
		s.HistoryPruned += metrics["hitch_store_mvcc_history_pruned_bytes_total"]
		s.PhasePruned += metrics["hitch_store_mvcc_transaction_metadata_reclaimed_bytes_total"]
		s.Certified = max(s.Certified, metrics["hitch_store_catalog_phase_floor_certified"])
		s.MinReadFloor = min(s.MinReadFloor, metrics[`hitch_store_mvcc_read_floor{aggregate="min"}`])
		s.Intents += metrics["hitch_store_unresolved_intents"]
		s.Expired += metrics["hitch_store_recovery_expiry_decisions_total"]
	}
	return s
}

func (f *tierFixture) abandonIntent(ctx context.Context, a, b []byte) *cluster.TxnRef {
	f.t.Helper()
	// After a replica move the Catalog leader may not host the shard.
	// Discover the serving replica independently below.
	catalog, left := f.lookupPlacement(ctx, a, false)
	_, right := f.lookupPlacement(ctx, b, false)
	ref := f.allocateRef(ctx, catalog, left, a)
	for _, item := range []struct {
		key   []byte
		route *cluster.ShardRoute
	}{{a, left}, {b, right}} {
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
			case errors.Is(err, sdk.ErrTransactionConflict):
				return false, nil // The previous 2PC's secondary resolution can still be running.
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

func (f *tierFixture) split(ctx context.Context, boundary []byte) (parent, child *cluster.ShardRoute) {
	f.t.Helper()
	_, parent = f.lookupPlacement(ctx, boundary, false)
	f.change(ctx, parent, &cluster.SubmitTopologyChangeRequest{Change: &cluster.SubmitTopologyChangeRequest_SplitShard{
		SplitShard: &cluster.SplitShard{Target: parent.Target, PhysicalSplitKey: append(binary.BigEndian.AppendUint32(nil, 1), boundary...)},
	}})
	_, child = f.lookupPlacement(ctx, boundary, false)
	if child.Target.ShardId == parent.Target.ShardId {
		f.t.Fatalf("Split did not publish a new child at %x", boundary)
	}
	return parent, child
}
