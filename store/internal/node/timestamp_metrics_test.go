package node

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"strings"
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
)

type timestampPeerService struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	incarnation []byte
}

func (p timestampPeerService) AllocateTimestamp(context.Context, *connect.Request[cluster.AllocateTimestampRequest]) (*connect.Response[cluster.AllocateTimestampResponse], error) {
	return connect.NewResponse(&cluster.AllocateTimestampResponse{ClusterIncarnation: p.incarnation, Timestamp: 2}), nil
}

func TestTimestampMetricsIncludeColocatedAndPeerAllocations(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	dir := t.TempDir()
	instance := &Node{ctx: ctx, cfg: config.Config{DataDir: dir, Incarnation: []byte("test incarnation")}, groups: make(map[uint64]*shard)}
	instance.operations = instance.StartMaintenance(MaintenanceOptions{Interval: -1})
	ops := instance.operations
	// This direct call bypasses the interceptor, so even a local rejection
	// must be visible in allocation metrics.
	_, _ = instance.allocateLocal(ctx)
	clock, err := catalog.Open(filepath.Join(dir, "catalog"), []byte("local metrics fixture"), false, instance.tarpMetrics.Database("catalog", "state"))
	if err != nil {
		t.Fatal(err)
	}
	defer clock.Close()
	group, err := consensus.Open(consensus.Config{
		ID: 1, Peers: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: clock.Apply, RecoverApplied: clock.Applied,
		ProposalTiming: instance.raftMetrics.observer(raftCatalog),
		JournalMetrics: instance.tarpMetrics.Database("catalog", "journal"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	campaignForMetricsTest(t, ctx, group)
	instance.groups[catalogID] = &shard{group: group}
	if value, err := instance.allocateLocal(ctx); err != nil || value != 1 {
		t.Fatalf("co-located durable allocation returned %d, %v", value, err)
	}
	_, handler := clusterv1connect.NewPlacementServiceHandler(timestampPeerService{incarnation: instance.cfg.Incarnation})
	server := httptest.NewServer(handler)
	defer server.Close()
	peer := &peer{catalog: clusterv1connect.NewPlacementServiceClient(server.Client(), server.URL)}
	if value, err := instance.allocatePeer(ctx, peer); err != nil || value != 2 {
		t.Fatalf("peer allocation returned %d, %v", value, err)
	}
	body := string(ops.renderMetrics())
	for _, expected := range []string{
		`hitch_store_timestamp_requests_total{path="local",outcome="ok"} 1`,
		`hitch_store_timestamp_requests_total{path="local",outcome="unavailable"} 1`,
		`hitch_store_timestamp_requests_total{path="peer",outcome="ok"} 1`,
		`hitch_store_timestamp_duration_seconds_count{path="local",outcome="ok"} 1`,
		`hitch_store_timestamp_duration_seconds_count{path="peer",outcome="ok"} 1`,
		`hitch_store_timestamp_in_flight 0`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="queue"} 1`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="commit"} 1`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="apply"} 1`,
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing metric %q", expected)
		}
	}
	for _, want := range []string{
		`hitch_store_tarp_commit_duration_seconds_count{group="catalog",database="journal",phase="current_publication",path="append",outcome="committed"} `,
		`hitch_store_tarp_commit_duration_seconds_count{group="catalog",database="state",phase="data_sync",path="append",outcome="committed"} `,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing real Tarp phase metric %q", want)
		}
	}
	t.Run("store reads distinguish timestamp, fence and snapshot", func(t *testing.T) {
		target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: instance.cfg.Incarnation}
		data, err := mvcc.Open(filepath.Join(dir, "data"), target, &cluster.PhysicalKeyRange{}, instance.tarpMetrics.Database("data", "state"))
		if err != nil {
			t.Fatal(err)
		}
		defer data.Close()
		group, err := consensus.Open(consensus.Config{
			ID: 1, Peers: []uint64{1}, Dir: filepath.Join(dir, "raft-data"),
			Apply: data.Apply, RecoverApplied: func() (uint64, error) { return data.Applied(), nil },
			ProposalTiming: instance.raftMetrics.observer(raftData),
			JournalMetrics: instance.tarpMetrics.Database("data", "journal"),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer group.Close()
		campaignForMetricsTest(t, ctx, group)
		instance.groups[target.ShardId] = &shard{data: data, group: group, replicaID: 1}
		auth := context.WithValue(ctx, peerKey{}, identity.Identity{Role: identity.GatewayRole})
		for _, keyspace := range []uint32{1, 0} {
			_, err := instance.Get(auth, connect.NewRequest(&cluster.GetRequest{
				Target: target, Request: &kv.GetRequest{KeyspaceId: keyspace, Key: []byte("absent")},
			}))
			if (keyspace == 1 && err != nil) || (keyspace == 0 && connect.CodeOf(err) != connect.CodeInvalidArgument) {
				t.Fatalf("get in keyspace %d: %v", keyspace, err)
			}
		}
		catalog := instance.groups[catalogID]
		delete(instance.groups, catalogID)
		_, err = instance.Get(auth, connect.NewRequest(&cluster.GetRequest{
			Target: target, Request: &kv.GetRequest{KeyspaceId: 1, Key: []byte("absent")},
		}))
		instance.groups[catalogID] = catalog
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("get without a catalog: %v", err)
		}
		body := string(ops.renderMetrics())
		for _, expected := range []string{
			`hitch_store_raft_proposal_duration_seconds_count{group="data",phase="apply"} 2`,
			`hitch_store_read_timestamp_duration_seconds_count{operation="get",outcome="ok"} 2`,
			`hitch_store_read_timestamp_duration_seconds_count{operation="get",outcome="unavailable"} 1`,
			`hitch_store_read_fence_duration_seconds_count{operation="get",outcome="ok"} 1`,
			`hitch_store_read_fence_duration_seconds_count{operation="get",outcome="invalid_argument"} 1`,
			`hitch_store_read_snapshot_duration_seconds_count{operation="get",outcome="ok"} 1`,
		} {
			if !strings.Contains(body, expected+"\n") {
				t.Errorf("missing metric %q", expected)
			}
		}
		if strings.Contains(body, `hitch_store_read_snapshot_duration_seconds_count{operation="get",outcome="invalid_argument"}`) {
			t.Error("failed read fence unexpectedly counted a snapshot read")
		}
		for _, phase := range []string{"fence", "snapshot"} {
			if strings.Contains(body, `hitch_store_read_`+phase+`_duration_seconds_count{operation="get",outcome="unavailable"}`) {
				t.Errorf("failed read timestamp unexpectedly counted a %s observation", phase)
			}
		}
	})
}

func campaignForMetricsTest(t *testing.T, ctx context.Context, group *consensus.Group) {
	t.Helper()
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	for !group.IsLeader() {
		select {
		case <-ctx.Done():
			t.Fatal("Raft group did not elect its local voter")
		case <-time.After(time.Millisecond):
		}
	}
}
