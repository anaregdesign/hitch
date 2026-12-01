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
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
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
	clock, err := catalog.Open(filepath.Join(dir, "catalog"), []byte("local metrics fixture"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer clock.Close()
	group, err := consensus.Open(consensus.Config{
		ID: 1, Peers: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: clock.Apply, RecoverApplied: clock.Applied,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	for !group.IsLeader() {
		select {
		case <-ctx.Done():
			t.Fatal("catalog did not elect its local voter")
		case <-time.After(time.Millisecond):
		}
	}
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
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing metric %q", expected)
		}
	}
}
