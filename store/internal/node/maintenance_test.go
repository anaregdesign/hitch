package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
)

type conditionFailureStore struct {
	clusterv1connect.UnimplementedStoreKVServiceHandler
}

func TestCompletedSweepCoalescesFreshMutations(t *testing.T) {
	const idle = 30 * time.Second
	const fast = 25 * time.Millisecond
	s := historySweep{started: true, complete: true, mutations: 42}
	check := func(count uint64, want time.Duration) {
		t.Helper()
		stats := mvcc.MaintenanceStats{Mutations: count}
		for _, interval := range []time.Duration{idle, 10 * time.Millisecond} {
			if got := s.delay(interval, stats, nil); got != min(want, interval) {
				t.Fatalf("sweep %+v with %d mutations, interval %v: wait %v, want %v", s, count, interval, got, min(want, interval))
			}
		}
	}
	check(42, idle)
	s.review = true
	check(42, fast)
	check(0, time.Second)
	for n := uint64(1); n < 1024; n++ {
		check(42+n, time.Second)
	}
	check(42+1024, fast)
	s.review, s.complete = false, false
	check(43, fast)
	s.complete = true
	s.terminal = terminalSweep{certified: 20, newer: true}
	check(43, fast)
	s.terminal.complete = true
	check(42, time.Second)
	s.deferred = true
	check(42+1024, time.Second)
}

func TestSweepDeadlineSurvivesOtherShardWakeups(t *testing.T) {
	start := time.Now()
	s := historySweep{generation: "g", target: &cluster.ShardTarget{RangeEpoch: 1}, next: start.Add(time.Second)}
	for elapsed := 25 * time.Millisecond; elapsed < time.Second; elapsed += 25 * time.Millisecond {
		if !s.waitingUntilVisit(start.Add(elapsed), "g", &cluster.ShardTarget{RangeEpoch: 1}) {
			t.Fatalf("early wakeup advanced visit at %v", elapsed)
		}
	}
	if s.waitingUntilVisit(start.Add(time.Second), "g", s.target) ||
		s.waitingUntilVisit(start, "g", &cluster.ShardTarget{RangeEpoch: 2}) ||
		s.waitingUntilVisit(start, "replacement", s.target) {
		t.Fatal("deadline delayed a due visit or survived a changed shard identity")
	}
}

func (conditionFailureStore) Apply(_ context.Context, _ *connect.Request[cluster.ApplyRequest]) (*connect.Response[cluster.ApplyResponse], error) {
	return connect.NewResponse(&cluster.ApplyResponse{Result: &cluster.ApplyResponse_Response{
		Response: &kv.ApplyResponse{Result: &kv.ApplyResponse_ConditionFailed{ConditionFailed: &kv.ConditionFailed{}}},
	}}), nil
}

func TestMetricsRecordsConditionFailuresAndLatency(t *testing.T) {
	instance := &Node{ctx: t.Context(), cfg: config.Config{DataDir: t.TempDir()}}
	ops := instance.StartMaintenance(MaintenanceOptions{Interval: -1})
	mux := http.NewServeMux()
	mux.Handle(clusterv1connect.NewStoreKVServiceHandler(conditionFailureStore{}, connect.WithInterceptors(ops.Interceptor())))
	mux.Handle("/metrics", ops.MetricsHandler())
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := clusterv1connect.NewStoreKVServiceClient(server.Client(), server.URL)
	if _, err := client.Apply(t.Context(), connect.NewRequest(&cluster.ApplyRequest{})); err != nil {
		t.Fatal(err)
	}
	scrape := httptest.NewRecorder()
	ops.MetricsHandler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if scrape.Code != http.StatusOK || !strings.Contains(scrape.Header().Get("Content-Type"), "version=0.0.4") {
		t.Fatalf("invalid Prometheus response: %d %v", scrape.Code, scrape.Header())
	}
	body := scrape.Body.String()
	for _, expected := range []string{
		`hitch_store_rpc_requests_total{operation="apply",outcome="condition_failed"} 1`,
		`hitch_store_rpc_duration_seconds_bucket{operation="apply",outcome="condition_failed",le="+Inf"} 1`,
		`hitch_store_rpc_duration_seconds_count{operation="apply",outcome="condition_failed"} 1`,
		`hitch_store_foreground_in_flight 0`,
		`hitch_store_disk_available_bytes`,
		`# TYPE hitch_store_persistence_oldest_seconds gauge`,
		`hitch_store_persistence_oldest_seconds 0`,
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("missing metric %q", expected)
		}
	}
}

func TestForegroundCancelsPhysicalOrderingAndForcesADeferral(t *testing.T) {
	instance := &Node{ctx: t.Context(), cfg: config.Config{DataDir: t.TempDir()}}
	ops := instance.StartMaintenance(MaintenanceOptions{Interval: -1})
	ops.started = time.Now().Add(-2 * maintenanceIdlePeriod)
	if reason := ops.operationalPressure(nil); reason != "" {
		t.Fatalf("an idle Store reported %q", reason)
	}
	active, cancel := context.WithCancel(t.Context())
	defer cancel()
	ops.cancel = cancel
	finish := ops.beginForeground()
	defer finish()
	if active.Err() != context.Canceled {
		t.Fatal("foreground work did not immediately cancel the active sort")
	}
	if reason := ops.operationalPressure(nil); reason != "foreground" {
		t.Fatalf("busy Store reported %q", reason)
	}
	if ops.sortShard(nil) {
		t.Fatal("scheduler started sorting while the Store was busy")
	}
	if ops.deferrals["foreground"] != 1 {
		t.Fatal("foreground deferral was not observable")
	}
}

type historyClock struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	incarnation []byte
	next        atomic.Uint64
}

func (c *historyClock) AllocateTimestamp(_ context.Context, req *connect.Request[cluster.AllocateTimestampRequest]) (*connect.Response[cluster.AllocateTimestampResponse], error) {
	count := max(uint64(1), uint64(req.Msg.GetCount()))
	last := c.next.Add(count)
	first := last - count + 1
	return connect.NewResponse(&cluster.AllocateTimestampResponse{
		ClusterIncarnation: c.incarnation, FirstTimestamp: first, LastTimestamp: last,
	}), nil
}

func (c *historyClock) ReconcileStore(_ context.Context, _ *connect.Request[cluster.ReconcileStoreRequest]) (*connect.Response[cluster.ReconcileStoreResponse], error) {
	return connect.NewResponse(&cluster.ReconcileStoreResponse{
		ActiveProtocolVersion: 1,
	}), nil
}

func historyMaintenanceFixture(t *testing.T) (context.Context, *Node, *raftReplica, *historyClock) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(stop)
	dir := t.TempDir()
	target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("history fixture")}
	clock := &historyClock{incarnation: target.ClusterIncarnation}
	clock.next.Store(5)
	_, handler := clusterv1connect.NewPlacementServiceHandler(clock)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	peer := &storePeer{storeID: 2, placement: clusterv1connect.NewPlacementServiceClient(server.Client(), server.URL)}
	machine, err := mvcc.Open(filepath.Join(dir, "data"), target, &cluster.PhysicalKeyRange{}, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = machine.Close() })
	group, err := consensus.Open(consensus.Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: machine.Apply, RecoverApplied: func() (uint64, error) { return machine.Applied(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	campaignForMetricsTest(t, ctx, group)
	replica := &raftReplica{raft: group, shardState: machine, replicaID: 1}
	instance := &Node{
		ctx: ctx, cfg: config.Config{StoreID: 1, DataDir: dir, Incarnation: target.ClusterIncarnation},
		seedStores: []*storePeer{peer}, replicas: map[uint64]*raftReplica{2: replica},
	}
	ops := instance.StartMaintenance(MaintenanceOptions{Interval: -1})
	instance.operations = ops
	return ctx, instance, replica, clock
}

func TestHistoryMaintenanceAndDelayedReadRetryThroughRaft(t *testing.T) {
	ctx, instance, replica, clock := historyMaintenanceFixture(t)
	ops, machine, group := instance.operations, replica.shardState, replica.raft
	target := machine.Target()
	key := []byte("overwritten")
	for _, start := range []uint64{1, 3} {
		attempt := make([]byte, 16)
		attempt[15] = byte(start)
		command, err := mvcc.ApplyCommand(&cluster.ApplyRequest{
			Target: target,
			Transaction: &cluster.TxnRef{
				AttemptId: attempt, Keyspace: "default", PrimaryKey: key, ClusterIncarnation: target.ClusterIncarnation, CoordinatorId: "test",
			},
			Request: &kv.ApplyRequest{Keyspace: "default", Mutations: []*kv.Mutation{{
				Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte{byte(start)}},
			}}},
		}, start+1)
		if err != nil {
			t.Fatal(err)
		}
		result, err := group.Propose(ctx, command)
		if err != nil || mvcc.CheckOutcome(result) != nil {
			t.Fatalf("seed overwrite: %x, %v", result, err)
		}
	}
	ops.started = time.Now().Add(-2 * maintenanceIdlePeriod)
	sweep, err := ops.pruneShard(replica, machine.MaintenanceStats(), historySweep{})
	if err != nil || !sweep.complete || machine.MaintenanceStats().ReadFloor != 6 || ops.historyReclaimed == 0 {
		t.Fatalf("idle maintenance failed: %+v, %v with %d bytes reclaimed", sweep, err, ops.historyReclaimed)
	}
	// Deliver an allocation reserved before the floor reached this shard.
	clock.next.Store(4)
	query := &cluster.GetRequest{Target: target, Request: &kv.GetRequest{Keyspace: "default", Key: key}}
	pin, err := instance.readWithFence(ctx, replica, query, "get")
	if err != nil {
		t.Fatalf("fresh allocation did not replace the delayed one: %v", err)
	}
	defer pin.Close()
	got, err := pin.Get(ctx, query)
	if err != nil || string(got.GetResponse().GetRecord().GetValue()) != "\x03" ||
		ops.localReadFallbacks[rpcMetricKey{"get", "history_floor"}] != 1 {
		t.Fatalf("delayed read did not return the retained version: %v, %v", got, err)
	}
}

func TestForegroundCompactionThreshold(t *testing.T) {
	const limit = defaultForegroundCompactBytes
	const maxBytes = ^uint64(0)
	for _, tc := range []struct {
		name                                 string
		selected, live, obsolete, tombstones uint64
		want                                 bool
	}{
		{"headers do not count", limit + 128, 1, limit - 2, 1, false},
		{"inclusive limit", limit + 128, 1, limit - 1, 1, true},
		{"tombstones", limit + 128, 1, 0, limit, true},
		{"live past selected", 1, 2, limit, 0, false},
		{"overlapping counters", limit + 10, 11, limit - 1, 1, false},
		{"sum would overflow", maxBytes, 0, maxBytes, limit + 1, false},
		{"large coherent counters", maxBytes, maxBytes - limit, limit - 1, 1, true},
	} {
		s := tarp.Stats{SelectedDataBytes: tc.selected, LiveRecordBytes: tc.live, ObsoletePutBytes: tc.obsolete, TombstoneBytes: tc.tombstones}
		if got := foregroundCompactionDue(s, limit); got != tc.want {
			t.Errorf("%s: got %t, want %t", tc.name, got, tc.want)
		}
	}
}

func TestMaintenanceSlicePacesAndPreservesProgressUnderPressure(t *testing.T) {
	for _, mode := range []struct {
		name         string
		active, busy bool
		pages        int
	}{
		{"idle", false, false, maintenanceIdlePages},
		{"foreground", true, false, maintenanceForegroundPages},
		{"soft pressure", false, true, maintenancePressurePages},
		{"both", true, true, maintenancePressurePages},
	} {
		t.Run(mode.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := &Operations{options: MaintenanceOptions{ForegroundPace: defaultForegroundMaintenancePace}}
				if mode.active {
					o.inflight.Store(1)
				}
				o.resourceBusy.Store(mode.busy)
				var slice maintenanceSlice
				for i := 0; i < mode.pages; i++ {
					if ok, err := slice.admit(t.Context(), o); !ok || err != nil {
						t.Fatalf("page %d deferred: %v", i, err)
					}
				}
				if ok, err := slice.admit(t.Context(), o); ok || err != nil {
					t.Fatalf("admission beyond slice: ok=%v err=%v", ok, err)
				}
				want := time.Duration(0)
				if mode.active || mode.busy {
					want = time.Duration(mode.pages-1) * defaultForegroundMaintenancePace
				}
				if got := time.Since(slice.started); got != want {
					t.Fatalf("paced for %v, want %v", got, want)
				}
				var other maintenanceSlice
				if ok, err := other.admit(t.Context(), o); !ok || err != nil {
					t.Fatalf("another shard lost its slice: %v", err)
				}
				time.Sleep(maintenanceSliceDuration)
				if ok, err := other.admit(t.Context(), o); ok || err != nil {
					t.Fatalf("continued past time budget: %v", err)
				}
			})
		})
	}
}

func TestMaintenanceRevisitsDeletedAnchorAfterPredecessorsAndSeal(t *testing.T) {
	for _, mode := range []string{"already sealed", "seal after history pass"} {
		t.Run(mode, func(t *testing.T) {
			ctx, n, r, clock := historyMaintenanceFixture(t)
			o, m := n.operations, r.shardState
			target := m.Target()
			key := []byte("remove")
			propose := func(cmd []byte, err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
				raw, err := r.raft.Propose(ctx, cmd)
				if err != nil || mvcc.CheckOutcome(raw) != nil {
					t.Fatalf("command failed: %x %v", raw, err)
				}
			}
			for i, mutation := range []*kv.Mutation{
				{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte("old")}},
				{Key: key, Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}},
			} {
				attempt := make([]byte, 16)
				attempt[15] = byte(i + 1)
				propose(mvcc.ApplyCommand(&cluster.ApplyRequest{
					Target:      target,
					Transaction: &cluster.TxnRef{AttemptId: attempt, Keyspace: "default", PrimaryKey: key, ClusterIncarnation: target.ClusterIncarnation, CoordinatorId: "test"},
					Request:     &kv.ApplyRequest{Keyspace: "default", Mutations: []*kv.Mutation{mutation}},
				}, uint64(i+2)))
			}
			if mode == "already sealed" {
				propose(mvcc.PhaseSealCommand(target, 3))
			}
			o.options.Suspended = func() bool { return true }
			s, err := o.pruneShard(r, m.MaintenanceStats(), historySweep{})
			if err != nil || !s.deferred || s.started || s.delay(defaultMaintenanceInterval, m.MaintenanceStats(), err) != maintenanceRetryInterval {
				t.Fatalf("hard pressure failed to defer work: %+v, %v", s, err)
			}
			o.options.Suspended = nil
			s, err = o.pruneShard(r, m.MaintenanceStats(), s)
			if err != nil || !s.complete || o.historyReclaimed == 0 {
				t.Fatalf("first pass: %+v %v", s, err)
			}
			if mode == "already sealed" {
				if s.delay(defaultMaintenanceInterval, m.MaintenanceStats(), nil) != maintenanceBacklogInterval {
					t.Fatal("did not schedule a short follow-up for the deleted anchor")
				}
			} else {
				propose(mvcc.PhaseSealCommand(target, 3))
			}
			if page, err := m.PlanHistory(ctx, nil); err != nil || len(page.Command) == 0 {
				t.Fatalf("predecessor pass left no eligible tombstone: %v", err)
			}
			floor, allocations, firstBytes := m.MaintenanceStats().ReadFloor, clock.next.Load(), o.historyReclaimed
			s, err = o.pruneShard(r, m.MaintenanceStats(), s)
			if err != nil || !s.complete || o.historyReclaimed <= firstBytes {
				t.Fatalf("second pass: %+v %v", s, err)
			}
			if page, err := m.PlanHistory(ctx, nil); err != nil || len(page.Command) != 0 {
				t.Fatalf("retained obsolete anchor after second pass: %+v %v", page, err)
			}
			s, err = o.pruneShard(r, m.MaintenanceStats(), s)
			if err != nil || s.delay(defaultMaintenanceInterval, m.MaintenanceStats(), nil) != defaultMaintenanceInterval ||
				m.MaintenanceStats().ReadFloor != floor || clock.next.Load() != allocations {
				t.Fatalf("review did not quiesce at the original floor: %+v %v", s, err)
			}
		})
	}
}

func TestMaintenancePreservesFirstPageWhileDraining(t *testing.T) {
	o := &Operations{deferrals: make(map[string]uint64)}
	debt := mvcc.PersistenceDebt{Frames: 32}
	if debt.Pressured() {
		t.Fatal("early warning rejected foreground work")
	}
	for _, d := range []mvcc.PersistenceDebt{debt, {Bytes: 16 << 20}, {Entries: 32768}, {Oldest: 25 * time.Millisecond}, {Failed: true}} {
		slice := maintenanceSlice{debt: func() mvcc.PersistenceDebt { return d }}
		if ok, err := slice.admit(t.Context(), o); !ok || err != nil {
			t.Fatal("first page", d, err)
		}
		if ok, err := slice.admit(t.Context(), o); ok || err != nil {
			t.Fatal("unbounded slice", d, err)
		}
		d = mvcc.PersistenceDebt{}
		if ok, err := slice.admit(t.Context(), o); !ok || err != nil {
			t.Fatal("did not resume", err)
		}
	}
}
