package node

import (
	"bytes"
	"context"
	"net/http"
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
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func installTxnRouteTestHint(t *testing.T, instance *Node, route *cluster.ShardRoute) {
	t.Helper()
	catalogState, err := catalog.Open(filepath.Join(t.TempDir(), "catalog"), []byte("transaction routing fixture"), false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = catalogState.Close() })
	if err := catalogState.BootstrapTopology(route.Target.ClusterIncarnation, []*cluster.ShardRoute{route},
		[]*cluster.StoreEndpoint{route.Replicas[0].Store}); err != nil {
		t.Fatal(err)
	}
	instance.catalog = catalogState
}

func TestExpiryRejectsConflictEvenAfterCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	instance, local, target := openRecoveryTestPrimary(t, ctx)
	txn := &cluster.TxnRef{ClusterIncarnation: target.ClusterIncarnation, Keyspace: "default", StartTs: 1,
		PrimaryKey: []byte("primary"), CoordinatorId: "gateway"}
	prepareRecoveryTestPrimary(t, ctx, local.raft, target, txn, [][]byte{txn.PrimaryKey})
	commitRecoveryTestPrimary(t, ctx, local.raft, target, txn)
	expiry := &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED, TransactionConflict: true}
	req := &cluster.FinishPrimaryRequest{Target: target, Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: expiry}}
	if _, err := instance.finishExpiredPrimary(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("expiry supplied conflict verdict: %v", err)
	}
	expiry.TransactionConflict = false
	if got, err := instance.finishExpiredPrimary(ctx, req); err != nil || got.Msg.GetStatus().GetCommitted().GetCommitTs() != 2 {
		t.Fatalf("valid expiry did not recover original commit: %v, %v", got, err)
	}
}

func TestTxnRouteHintFindsExactTerminalPrimaryWithoutCatalogQuorum(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	instance, local, target := openRecoveryTestPrimary(t, ctx)
	txn := &cluster.TxnRef{ClusterIncarnation: target.ClusterIncarnation, Keyspace: "default", StartTs: 1,
		PrimaryKey: []byte("primary"), CoordinatorId: "gateway"}
	prepareRecoveryTestPrimary(t, ctx, local.raft, target, txn, [][]byte{txn.PrimaryKey})
	commitRecoveryTestPrimary(t, ctx, local.raft, target, txn)
	installTxnRouteTestHint(t, instance, &cluster.ShardRoute{
		Target: target, Range: new(cluster.PhysicalKeyRange),
		Replicas: []*cluster.ShardReplica{{ReplicaId: 1, Store: &cluster.StoreEndpoint{StoreId: 1, Origin: "https://store.test"}}},
	})

	status, err := instance.lookupPrimary(ctx, txn)
	if err != nil || status.GetCommitted().GetCommitTs() != 2 {
		t.Fatalf("local applied hint could not read exact terminal primary: %v, %v", status, err)
	}
	var metrics bytes.Buffer
	instance.txnRecovery.writeMetrics(&metrics)
	for _, series := range []string{
		`hitch_store_recovery_routes_total{operation="primary_status",outcome="hint_success"} 1`,
		`hitch_store_recovery_routes_total{operation="primary_status",outcome="catalog_fallback"} 0`,
	} {
		if !strings.Contains(metrics.String(), series+"\n") {
			t.Fatalf("missing route counter %q", series)
		}
	}
}

type txnRouteTestPeer struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	clusterv1connect.UnimplementedTransactionServiceHandler
	current *cluster.ShardRoute
	calls   chan string
	timeout bool
}

func (p *txnRouteTestPeer) LookupShard(context.Context, *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
	p.calls <- "catalog"
	return connect.NewResponse(&cluster.LookupShardResponse{Route: p.current}), nil
}

func (p *txnRouteTestPeer) ResolveLocks(ctx context.Context, req *connect.Request[cluster.ResolveLocksRequest]) (*connect.Response[cluster.ResolveLocksResponse], error) {
	if len(req.Msg.GetEntries()) != 1 {
		return nil, rpcError(connect.CodeInvalidArgument, "expected single resolution entry")
	}
	keys := req.Msg.Entries[0].GetKeys()
	if !proto.Equal(req.Msg.Target, p.current.Target) {
		if len(keys) != 2 {
			return nil, rpcError(connect.CodeInvalidArgument, "old range did not contain both keys")
		}
		p.calls <- "hint"
		if p.timeout {
			// A caller cannot know whether a timed-out reply followed durable
			// resolution. The selected retry path must still refresh once.
			<-ctx.Done()
			return nil, proposalError(ctx.Err())
		}
		return nil, routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, nil)
	}
	p.calls <- "resolve"
	if len(keys) != 1 || string(keys[0]) != "b" {
		return nil, rpcError(connect.CodeInvalidArgument, "new range must clip the second key")
	}
	return connect.NewResponse(new(cluster.ResolveLocksResponse)), nil
}

func TestTxnRouteFailedHintRefreshesAndRegroupsSecondaryResolution(t *testing.T) {
	for _, test := range []struct {
		name    string
		timeout bool
	}{{"stale target", false}, {"uncertain result", true}} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			incarnation := []byte("test incarnation")
			endpoint := &cluster.StoreEndpoint{StoreId: 2, Origin: "https://recovery.test"}
			old := &cluster.ShardRoute{
				Target:   &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: incarnation},
				Range:    new(cluster.PhysicalKeyRange),
				Replicas: []*cluster.ShardReplica{{ReplicaId: 2, Store: endpoint}}, LeaderReplicaId: 2,
			}
			current := proto.CloneOf(old)
			current.Target.RangeEpoch++
			current.Range.End = mvcc.PhysicalPosition("default", []byte("c"))
			fake := &txnRouteTestPeer{current: current, calls: make(chan string, 8), timeout: test.timeout}
			mux := http.NewServeMux()
			mux.Handle(clusterv1connect.NewPlacementServiceHandler(fake))
			mux.Handle(clusterv1connect.NewTransactionServiceHandler(fake))
			server := httptest.NewServer(mux)
			defer server.Close()
			remote := &storePeer{storeID: endpoint.StoreId, origin: endpoint.Origin,
				placement: clusterv1connect.NewPlacementServiceClient(server.Client(), server.URL),
				txn:       clusterv1connect.NewTransactionServiceClient(server.Client(), server.URL),
			}
			instance := &Node{cfg: config.Config{StoreID: 1, Incarnation: incarnation},
				storePeers: map[uint64]*storePeer{endpoint.StoreId: remote}, seedStores: []*storePeer{remote},
			}
			installTxnRouteTestHint(t, instance, old)
			txn := &cluster.TxnRef{Keyspace: "default", StartTs: 1, ClusterIncarnation: incarnation,
				PrimaryKey: []byte("a"), CoordinatorId: "gateway"}
			got, err := instance.resolveSecondaryBatch(ctx, txn, [][]byte{[]byte("b"), []byte("c")})
			if err != nil || got != 1 {
				t.Fatalf("failed hint did not regroup on current ownership: %d, %v", got, err)
			}
			for _, want := range []string{"hint", "catalog", "resolve"} {
				select {
				case call := <-fake.calls:
					if call != want {
						t.Fatalf("got call %q, want %q", call, want)
					}
				default:
					t.Fatalf("missing call %q", want)
				}
			}
			if len(fake.calls) != 0 {
				t.Fatalf("hint or catalog retried unexpectedly: %q", <-fake.calls)
			}
			counts := &instance.txnRecovery.routes[txnResolveLocks]
			if counts[txnHintFailed].Load() != 1 || counts[txnCatalogFallback].Load() != 1 || counts[txnHintSuccess].Load() != 0 {
				t.Fatal("route metrics did not count the failed attempt and catalog fallback separately")
			}
		})
	}
}
