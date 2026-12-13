package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
)

type conditionFailureStore struct {
	clusterv1connect.UnimplementedStoreKVServiceHandler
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

func TestHistoryMaintenanceAndDelayedReadRetryThroughRaft(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	dir := t.TempDir()
	target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("history fixture")}
	clock := &historyClock{incarnation: target.ClusterIncarnation}
	clock.next.Store(5)
	_, handler := clusterv1connect.NewPlacementServiceHandler(clock)
	server := httptest.NewServer(handler)
	defer server.Close()
	peer := &storePeer{storeID: 2, placement: clusterv1connect.NewPlacementServiceClient(server.Client(), server.URL)}
	machine, err := mvcc.Open(filepath.Join(dir, "data"), target, &cluster.PhysicalKeyRange{}, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer machine.Close()
	group, err := consensus.Open(consensus.Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: machine.Apply, RecoverApplied: func() (uint64, error) { return machine.Applied(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	campaignForMetricsTest(t, ctx, group)
	replica := &raftReplica{raft: group, shardState: machine, replicaID: 1}
	instance := &Node{
		ctx: ctx, cfg: config.Config{StoreID: 1, DataDir: dir, Incarnation: target.ClusterIncarnation},
		seedStores: []*storePeer{peer}, replicas: map[uint64]*raftReplica{2: replica},
	}
	ops := instance.StartMaintenance(MaintenanceOptions{Interval: -1})
	instance.operations = ops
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
