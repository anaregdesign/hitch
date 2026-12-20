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

func (p timestampPeerService) AllocateTimestamp(_ context.Context, req *connect.Request[cluster.AllocateTimestampRequest]) (*connect.Response[cluster.AllocateTimestampResponse], error) {
	count := max(uint64(1), uint64(req.Msg.GetCount()))
	first := max(uint64(2), req.Msg.GetMinAfterTs()+1)
	return connect.NewResponse(&cluster.AllocateTimestampResponse{
		ClusterIncarnation: p.incarnation,
		FirstTimestamp:     first,
		LastTimestamp:      first + count - 1,
	}), nil
}

func TestTimestampMetricsIncludeColocatedAndPeerAllocations(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	dir := t.TempDir()
	instance := &Node{ctx: ctx, cfg: config.Config{KeyspaceGrants: testGrants("gateway"), DataDir: dir, Incarnation: []byte("test incarnation")}, replicas: make(map[uint64]*raftReplica)}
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
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: clock.Apply, RecoverApplied: clock.Applied,
		ProposalTiming:     instance.raftMetrics.observer(raftCatalog),
		ReadyPersistTiming: instance.raftReadyPersist.observer(raftCatalog),
		JournalMetrics:     instance.tarpMetrics.Database("catalog", "journal"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	campaignForMetricsTest(t, ctx, group)
	instance.replicas[catalogGroupID] = &raftReplica{raft: group}
	if value, err := instance.allocateLocal(ctx); err != nil || value != 1 {
		t.Fatalf("co-located durable allocation returned %d, %v", value, err)
	}
	_, handler := clusterv1connect.NewPlacementServiceHandler(timestampPeerService{incarnation: instance.cfg.Incarnation})
	server := httptest.NewServer(handler)
	defer server.Close()
	peer := &storePeer{placement: clusterv1connect.NewPlacementServiceClient(server.Client(), server.URL)}
	if value, err := instance.allocatePeer(ctx, peer); err != nil || value != 2 {
		t.Fatalf("peer allocation returned %d, %v", value, err)
	}
	body := string(ops.renderMetrics())
	if strings.Contains(body, `hitch_store_tarp_commit_duration_seconds_count{group="catalog",database="journal"`) {
		t.Fatal("sequential journal counted as a Tarp database")
	}
	for _, expected := range []string{
		`hitch_store_timestamp_requests_total{path="local",outcome="ok"} 1`,
		`hitch_store_timestamp_requests_total{path="local",outcome="unavailable"} 1`,
		`hitch_store_timestamp_requests_total{path="peer",outcome="ok"} 1`,
		`hitch_store_timestamp_duration_seconds_count{path="local",outcome="ok"} 1`,
		`hitch_store_timestamp_duration_seconds_count{path="peer",outcome="ok"} 1`,
		`hitch_store_timestamp_in_flight 0`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="queue"} 1`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="quorum"} 1`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="post_quorum_persist"} 1`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="commit"} 1`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="apply"} 1`,
		`hitch_store_raft_proposal_duration_seconds_count{group="catalog",phase="apply_sync"} 1`,
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing metric %q", expected)
		}
	}
	for _, want := range []string{
		`hitch_store_raft_ready_persist_duration_seconds_count{group="catalog",kind="entries",outcome="ok"} `,
		`hitch_store_tarp_commit_duration_seconds_count{group="catalog",database="state",phase="data_sync",path="append",outcome="committed"} `,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing journal or Tarp metric %q", want)
		}
	}
	t.Run("contiguous block uses one proposal and enforces coordinator or store admission", func(t *testing.T) {
		request := &cluster.AllocateTimestampRequest{Count: 2, MinAfterTs: 5}
		before := group.Applied()
		for _, role := range []identity.Role{identity.OperatorRole, identity.ClientRole, identity.GatewayRole} {
			auth := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: role})
			if _, err := instance.AllocateTimestamp(auth, connect.NewRequest(request)); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Fatalf("role %s was allowed to reserve a timestamp block: %v", role, err)
			}
		}
		auth := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: identity.StoreRole})
		block, err := instance.AllocateTimestamp(auth, connect.NewRequest(request))
		if err != nil || block.Msg.FirstTimestamp != 6 || block.Msg.LastTimestamp != 7 || group.Applied() != before+1 {
			t.Fatalf("block resolved with a different allocation or proposal count: %v, %v, applied=%d before=%d", block, err, group.Applied(), before)
		}
		for _, role := range []identity.Role{identity.CoordinatorRole, identity.ClientRole, identity.GatewayRole, identity.StoreRole} {
			auth := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: role})
			if _, err := instance.BeginOnlineBackup(auth, connect.NewRequest(&cluster.BeginOnlineBackupRequest{})); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Fatalf("role %s was allowed to begin an online backup: %v", role, err)
			}
		}
	})
	t.Run("store reads distinguish timestamp, fence and snapshot", func(t *testing.T) {
		target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: instance.cfg.Incarnation}
		data, err := mvcc.Open(filepath.Join(dir, "data"), target, &cluster.PhysicalKeyRange{}, instance.tarpMetrics.Database("data", "state"))
		if err != nil {
			t.Fatal(err)
		}
		defer data.Close()
		group, err := consensus.Open(consensus.Config{
			ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(dir, "raft-data"),
			Apply: data.Apply, RecoverApplied: func() (uint64, error) { return data.Applied(), nil },
			ProposalTiming:     instance.raftMetrics.observer(raftShard),
			ReadyPersistTiming: instance.raftReadyPersist.observer(raftShard),
			JournalMetrics:     instance.tarpMetrics.Database("data", "journal"),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer group.Close()
		campaignForMetricsTest(t, ctx, group)
		instance.replicas[target.ShardId] = &raftReplica{shardState: data, raft: group, replicaID: 1}
		// An overlapping check-only intent keeps Scan on the fenced
		// path without requiring a primary-status lookup.
		pending := []byte("pending")
		command, err := mvcc.PrewriteCommand(&cluster.PrewriteRequest{
			Target: target,
			Transaction: &cluster.TxnRef{
				Keyspace: "default", PrimaryKey: []byte("primary"), StartTs: 1,
				ClusterIncarnation: target.ClusterIncarnation, CoordinatorId: "gateway",
			},
			WriteSet: &cluster.TxnWriteSet{Checks: []*cluster.IndexedCheck{
				{Check: &kv.Check{Key: pending, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		result, err := group.Propose(ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mvcc.DecodePrewrite(result); err != nil {
			t.Fatal(err)
		}
		auth := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: identity.CoordinatorRole, ID: "gateway"})
		// Keep the Keyspace authorized while passing a malformed physical
		// boundary so the replicated read fence must reject it.
		lower := mvcc.PhysicalPosition("default", nil)
		scan := func(start, view []byte) error {
			_, err := instance.Scan(auth, connect.NewRequest(&cluster.ScanRequest{
				Target: target, Keyspace: "default", ReadView: view,
				PhysicalRange: &cluster.PhysicalKeyRange{Start: start, End: mvcc.KeyspaceEnd("default")},
			}))
			return err
		}
		if err := scan(lower, nil); err != nil {
			t.Fatalf("scan with an overlapping check-only intent: %v", err)
		}
		if err := scan(nil, []byte{1}); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("malformed guarded scan: %v", err)
		}
		if err := scan(lower, []byte{1}); rpcOutcome(nil, err) != "read_view_changed" {
			t.Fatalf("guarded scan on a shard with unresolved intents: %v", err)
		}
		catalog := instance.replicas[catalogGroupID]
		delete(instance.replicas, catalogGroupID)
		err = scan(lower, nil)
		instance.replicas[catalogGroupID] = catalog
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("scan without a catalog: %v", err)
		}
		body := string(ops.renderMetrics())
		for _, expected := range []string{
			`hitch_store_raft_proposal_duration_seconds_count{group="data",phase="apply"} 4`,
			`hitch_store_read_fallbacks_total{operation="scan",reason="applied_intents"} 2`,
			`hitch_store_read_fallbacks_total{operation="scan",reason="overlapping_intents"} 2`,
			`hitch_store_read_timestamp_duration_seconds_count{operation="scan",outcome="ok"} 3`,
			`hitch_store_read_timestamp_duration_seconds_count{operation="scan",outcome="unavailable"} 1`,
			`hitch_store_read_fence_duration_seconds_count{operation="scan",outcome="ok"} 2`,
			`hitch_store_read_fence_duration_seconds_count{operation="scan",outcome="invalid_argument"} 1`,
			`hitch_store_read_snapshot_duration_seconds_count{operation="scan",outcome="ok"} 1`,
			`hitch_store_read_snapshot_duration_seconds_count{operation="scan",outcome="read_view_changed"} 1`,
		} {
			if !strings.Contains(body, expected+"\n") {
				t.Errorf("missing metric %q", expected)
			}
		}
		if strings.Contains(body, `hitch_store_read_snapshot_duration_seconds_count{operation="scan",outcome="invalid_argument"}`) {
			t.Error("failed read fence unexpectedly counted a snapshot read")
		}
		if !strings.Contains(body, `hitch_store_raft_ready_persist_duration_seconds_count{group="data",kind="entries",outcome="ok"} `) {
			t.Error("data-shard journal appends were not observed")
		}
		for _, phase := range []string{"fence", "snapshot"} {
			if strings.Contains(body, `hitch_store_read_`+phase+`_duration_seconds_count{operation="scan",outcome="unavailable"}`) {
				t.Errorf("failed read timestamp unexpectedly counted a %s observation", phase)
			}
		}
	})
}

func campaignForMetricsTest(t *testing.T, ctx context.Context, group *consensus.Replica) {
	t.Helper()
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	for !group.IsLeader() {
		select {
		case <-ctx.Done():
			t.Fatal("local Raft replica was not elected leader")
		case <-time.After(time.Millisecond):
		}
	}
}
