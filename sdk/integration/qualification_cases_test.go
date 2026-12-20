package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

func (q *parityFixture) lostResponses(t *testing.T, ctx context.Context) {
	for _, protocol := range []struct {
		name  string
		cross bool
	}{{"1pc", false}, {"2pc", true}} {
		t.Run(protocol.name, func(t *testing.T) {
			for _, phase := range []struct {
				name   string
				before bool
			}{{"before_forwarding", true}, {"after_durable_apply", false}} {
				t.Run(phase.name, func(t *testing.T) {
					f := *q.releaseFixture
					f.t = t
					write := f.pair(protocol.name+"-"+phase.name, 1, protocol.cross)
					a, b := f.shardRoute(ctx, write.key), f.shardRoute(ctx, write.receipt)
					if (a.Target.ShardId != b.Target.ShardId) != protocol.cross {
						t.Fatalf("unexpected shard layout for %s", protocol.name)
					}
					if q.mode == "direct" {
						q.directResponseLoss(t, ctx, write, protocol.cross, phase.before)
					} else {
						q.publicResponseLoss(t, ctx, write, phase.before)
					}
				})
			}
		})
	}
}

func (q *parityFixture) directResponseLoss(t *testing.T, ctx context.Context, write receiptWrite, cross, before bool) {
	t.Helper()
	procedure := clusterv1connect.StoreKVServiceApplyProcedure
	if cross {
		procedure = clusterv1connect.TransactionServiceFinishPrimaryProcedure + "/commit"
		if before {
			procedure = clusterv1connect.TransactionServicePrewriteProcedure + "/primary"
		}
	}
	cut := q.wire.arm(t, write.key, procedure, before, false)
	space := q.open(t, sdk.DefaultKeyspace)
	response, err := space.Apply(ctx, write.request())
	injected := waitWireCut(t, ctx, cut)
	if err != nil || len(response.GetApplied().GetRevision()) == 0 || injected.Forwarded == before {
		t.Fatalf("internal retry lost the result: %v, %v; injected %+v", response, err, injected)
	}
	events := q.wire.forKey(write.key)
	oldRolledBack, fresh := false, false
	for _, event := range events {
		if event.ref.CoordinatorId != "test-coordinator" || event.Caller != "hitch://coordinator/test-coordinator" {
			t.Fatalf("coordinator identity changed: %+v", event)
		}
		if event.identity() == injected.identity() {
			oldRolledBack = oldRolledBack || event.Outcome == "rolled_back"
		} else {
			if cross || !before || !oldRolledBack {
				t.Fatalf("new identity before durable no-effect decision: %+v", event)
			}
			fresh = true
		}
	}
	if fresh != (before && !cross) {
		t.Fatalf("unexpected change of attempt identity: %+v", events)
	}
	receipt := waitReceipt(t, ctx, space, write, response.GetApplied().Revision)
	if decision := q.resolveFault(ctx, t, write, receipt); !strings.HasPrefix(decision, "receipt confirmed:") {
		t.Fatalf("acknowledged write was not reconciled: %s", decision)
	}
}

func (q *parityFixture) publicResponseLoss(t *testing.T, ctx context.Context, write receiptWrite, before bool) {
	t.Helper()
	faulty, proxy := q.publicResponseDrop(t, before)
	healthy := keyspace(t, newGatewayClient(t, q.roots, q.client, q.origins[1]), sdk.DefaultKeyspace)
	_, err := faulty.Apply(ctx, write.request())
	if !errors.Is(err, sdk.ErrUnknownCommit) || proxy.calls.Load() != 1 || (proxy.forwards.Load() == 0) != before {
		t.Fatalf("Apply replayed or uncertainty lost: %v; received %d forwarded %d", err, proxy.calls.Load(), proxy.forwards.Load())
	}
	t.Logf("public operation=%s received=%d forwarded=%d outcome=unknown", write.value, proxy.calls.Load(), proxy.forwards.Load())
	// Both coordinators carry the same principal. Distinguish the two
	// Gateway processes by the verified test leaf serial instead.
	first := loadCertificate(t, filepath.Join(q.dir, "coordinator-1")).Leaf.SerialNumber.String()
	for _, event := range q.wire.forKey(write.key) {
		if event.ref.CoordinatorId != "test-client" || event.Serial != first {
			t.Fatalf("public Apply replayed against a second Gateway: %+v", event)
		}
	}
	receipt := waitReceipt(t, ctx, healthy, write, nil)
	if actual := q.resolveFault(ctx, t, write, receipt); (actual == "no write dispatch") != before {
		t.Fatalf("wrong original outcome: %s", actual)
	}
}

func (q *parityFixture) publicResponseDrop(t *testing.T, before bool) (kvKeyspace, *responseDropGateway) {
	t.Helper()
	proxy := &responseDropGateway{upstream: rawClient(t, q.roots, q.client, q.origins[0]), commit: !before}
	_, handler := kvv1connect.NewKVServiceHandler(proxy)
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: q.roots, Certificates: []tls.Certificate{loadCertificate(t, filepath.Join(q.dir, "gateway-1"))}}
	server.StartTLS()
	t.Cleanup(server.Close)
	return keyspace(t, newGatewayClient(t, q.roots, q.client, server.URL, q.origins[1]), sdk.DefaultKeyspace), proxy
}

func (q *parityFixture) topology(t *testing.T, ctx context.Context) {
	f := *q.releaseFixture
	f.t = t
	warm := f.keyspace()
	left, boundary, last := []byte{0x90}, []byte{0xa0}, []byte{0xa0, 0x00}
	parent := f.shardRoute(ctx, boundary)
	records := map[string][]byte{}
	for _, key := range [][]byte{left, boundary, last} {
		put(t, ctx, warm, key, key)
		record, err := warm.Get(ctx, &kv.GetRequest{Key: key})
		if err != nil || !bytes.Equal(record.GetRecord().GetValue(), key) || len(record.GetRecord().GetRevision()) == 0 {
			t.Fatalf("seed control key %x: %v, %v", key, record, err)
		}
		records[string(key)] = record.GetRecord().Revision
	}
	var cursor []byte
	req := &kv.ScanRequest{Range: &kv.KeyRange{Start: left, End: []byte{0xa1}}, Limit: 1}
	next := func(space kvKeyspace, key []byte, more bool) {
		t.Helper()
		req.PageToken = cursor
		result, err := space.Scan(ctx, req)
		if err != nil || (len(result.GetNextPageToken()) != 0) != more {
			t.Fatalf("Scan at %x with continuation=%t: %v, %v", key, more, result, err)
		}
		page := result.GetRecords()
		if key == nil {
			if len(page) != 0 {
				t.Fatalf("expected empty page carrying split continuation, got %v", page)
			}
		} else if len(page) != 1 || !bytes.Equal(page[0].Key, key) || !bytes.Equal(page[0].Value, key) ||
			!bytes.Equal(page[0].Revision, records[string(key)]) {
			t.Fatalf("Scan skipped, duplicated, or changed control key %x: %v", key, page)
		}
		cursor = result.GetNextPageToken()
	}
	next(warm, left, true)
	started := time.Now()
	f.change(ctx, parent, &cluster.SubmitTopologyChangeRequest{Change: &cluster.SubmitTopologyChangeRequest_SplitShard{
		SplitShard: &cluster.SplitShard{Target: parent.Target, PhysicalSplitKey: physicalKeyFor(sdk.DefaultKeyspace, boundary)},
	}})
	child := f.shardRoute(ctx, boundary)
	if child.Target.ShardId == parent.Target.ShardId {
		t.Fatal("split did not publish a child")
	}
	q.rejectStaleRead(t, ctx, parent, boundary)
	fresh := f.keyspace()
	next(fresh, nil, true)
	next(fresh, boundary, true)
	t.Logf("split elapsed_ms=%d parent=%s child=%s", time.Since(started).Milliseconds(), shardDescription(parent), shardDescription(child))
	compose(t, f.env, "up", "-d", "--no-build", "store-4")
	f.change(ctx, child, &cluster.SubmitTopologyChangeRequest{Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{
		RegisterStore: &cluster.StoreEndpoint{StoreId: 4, Origin: "https://store-4:8443"},
	}})
	started = time.Now()
	f.change(ctx, child, &cluster.SubmitTopologyChangeRequest{Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{
		MoveReplica: &cluster.MoveReplica{Target: child.Target, SourceReplicaId: child.LeaderReplicaId, DestinationStoreId: 4},
	}})
	// If the move removed the Catalog leader's local replica, its route has
	// no leader hint. The scan and point read below still require it to serve.
	_, moved := f.lookupPlacement(ctx, boundary, false)
	var replacement bool
	for _, replica := range moved.Replicas {
		if replica.ReplicaId == child.LeaderReplicaId || replica.Learner {
			t.Fatalf("retired voter or learner still present: %s", shardDescription(moved))
		}
		replacement = replacement || replica.Store.StoreId == 4
	}
	if !replacement || len(moved.Replicas) != 3 || moved.Target.MembershipVersion != child.Target.MembershipVersion+3 {
		t.Fatalf("relocation not published: %s", shardDescription(moved))
	}
	q.rejectStaleRead(t, ctx, child, boundary)
	next(f.keyspace(), last, false)
	got, err := warm.Get(ctx, &kv.GetRequest{Key: boundary})
	if err != nil || !bytes.Equal(got.GetRecord().GetRevision(), records[string(boundary)]) {
		t.Fatalf("warmed client failed to recover its routes: %v, %v", got, err)
	}
	t.Logf("relocation elapsed_ms=%d before=%s after=%s", time.Since(started).Milliseconds(), shardDescription(child), shardDescription(moved))
}

func (f *releaseFixture) change(ctx context.Context, route *cluster.ShardRoute, request *cluster.SubmitTopologyChangeRequest) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	request.Id = &cluster.TopologyChangeId{ClusterIncarnation: route.Target.ClusterIncarnation, RequestId: make([]byte, 16)}
	if _, err := rand.Read(request.Id.RequestId); err != nil {
		f.t.Fatal(err)
	}
	client := f.operatorHTTP()
	defer client.CloseIdleConnections()
	var last error
	for submitted := false; ctx.Err() == nil; {
		for id := uint64(1); id <= 3; id++ {
			admin := clusterv1connect.NewTopologyAdminServiceClient(client, f.storeOrigin(id))
			if !submitted {
				result, err := admin.SubmitTopologyChange(ctx, connect.NewRequest(request))
				last = err
				if err != nil {
					continue
				}
				if !proto.Equal(result.Msg.GetOperation().GetId(), request.Id) {
					f.t.Fatal("wrong topology operation ID")
				}
				submitted = true
			}
			result, err := admin.GetTopologyChange(ctx, connect.NewRequest(&cluster.GetTopologyChangeRequest{Id: request.Id}))
			last = err
			if err != nil {
				continue
			}
			switch op := result.Msg.GetOperation(); op.GetState() {
			case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED:
				f.t.Logf("topology operation=%x succeeded", request.Id.RequestId)
				return
			case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED:
				f.t.Fatalf("topology operation failed: %s", op.Detail)
			}
			break
		}
		time.Sleep(75 * time.Millisecond)
	}
	f.t.Fatalf("topology operation %x did not finish: %v", request.Id.RequestId, last)
}

func (q *parityFixture) rejectStaleRead(t *testing.T, ctx context.Context, route *cluster.ShardRoute, key []byte) {
	t.Helper()
	for _, replica := range route.Replicas {
		if replica.ReplicaId != route.LeaderReplicaId {
			continue
		}
		cert := loadCertificate(t, filepath.Join(q.dir, "coordinator"))
		transport := newFixtureTransport(q.roots, cert)
		defer transport.CloseIdleConnections()
		old := clusterv1connect.NewStoreKVServiceClient(&http.Client{Transport: transport}, backendOrigin(replica.Store.StoreId))
		_, err := old.Get(ctx, connect.NewRequest(&cluster.GetRequest{Target: route.Target, Request: &kv.GetRequest{Keyspace: sdk.DefaultKeyspace, Key: key}}))
		if routingDetail(err) == nil {
			t.Fatalf("expected stale target to be rejected with a route failure, got %v", err)
		}
		t.Logf("stale target shard=%d epoch=%d version=%d rejected: %s",
			route.Target.ShardId, route.Target.RangeEpoch, route.Target.MembershipVersion, routingDetail(err).Reason)
		return
	}
	t.Fatal("previous route has no leader")
}

func (q *parityFixture) rolesAndFence(t *testing.T, ctx context.Context) {
	f := *q.releaseFixture
	f.t = t
	key := []byte{0x10}
	warm := f.keyspace()
	waitGet(t, ctx, warm, key)
	_, route := f.placement(ctx, key)
	request := &cluster.GetRequest{Target: route.Target, Request: &kv.GetRequest{Keyspace: sdk.DefaultKeyspace, Key: key}}
	var store uint64
	for _, replica := range route.Replicas {
		if replica.ReplicaId == route.LeaderReplicaId {
			store = replica.Store.StoreId
		}
	}
	if store == 0 {
		t.Fatal("missing shard leader")
	}
	for _, role := range []string{"client", "gateway-1", "operator", "store-1"} {
		transport := newFixtureTransport(q.roots, loadCertificate(t, filepath.Join(q.dir, role)))
		t.Cleanup(transport.CloseIdleConnections)
		endpoint := clusterv1connect.NewStoreKVServiceClient(&http.Client{Transport: transport}, backendOrigin(store))
		if _, err := endpoint.Get(ctx, connect.NewRequest(request)); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("Store accepted %s for coordinator work: %v", role, err)
		}
	}
	coordinator := loadCertificate(t, filepath.Join(q.dir, "coordinator"))
	transport := newFixtureTransport(q.roots, coordinator)
	t.Cleanup(transport.CloseIdleConnections)
	httpClient := &http.Client{Transport: transport}
	if q.mode == "gateway" {
		caller := rawClient(t, q.roots, coordinator, q.origins[1])
		if _, err := caller.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: sdk.DefaultKeyspace, Key: key})); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("Gateway allowed a coordinator onto the public API: %v", err)
		}
	}
	admin := clusterv1connect.NewTopologyAdminServiceClient(httpClient, backendOrigin(store))
	if _, err := admin.GetTopologyChange(ctx, connect.NewRequest(new(cluster.GetTopologyChangeRequest))); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("coordinator gained topology administration: %v", err)
	}
	backupAdmin := clusterv1connect.NewBackupAdminServiceClient(httpClient, backendOrigin(store))
	if _, err := backupAdmin.BeginOnlineBackup(ctx, connect.NewRequest(new(cluster.BeginOnlineBackupRequest))); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("coordinator gained online backup administration: %v", err)
	}
	status := clusterv1connect.NewTransactionServiceClient(httpClient, backendOrigin(store))
	ref := &cluster.TxnRef{Keyspace: sdk.DefaultKeyspace, PrimaryKey: key, StartTs: 1, ClusterIncarnation: route.Target.ClusterIncarnation, CoordinatorId: "test-client"}
	if _, err := status.GetPrimaryStatus(ctx, connect.NewRequest(&cluster.GetPrimaryStatusRequest{Target: route.Target, Transaction: ref})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("coordinator could query another identity's transaction: %v", err)
	}
	proxied := clusterv1connect.NewStoreKVServiceClient(httpClient, q.wire.origins[store])
	var connection, reused atomic.Bool
	trace := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { connection.Store(true); reused.Store(info.Reused) },
	})
	if _, err := proxied.Get(trace, connect.NewRequest(request)); err != nil || !connection.Load() {
		t.Fatalf("open authenticated coordinator connection: %v", err)
	}
	cmd := exec.CommandContext(ctx, "sh", "../../deploy/compose/hitch-compose.sh", f.env,
		"-f", "../../deploy/compose/backup.yaml", "run", "--rm", "cluster-backup")
	cmd.Env = append(os.Environ(), "HITCH_COMPOSE_BACKUP_CUT_ID=parity-cut")
	start := time.Now()
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "logical_sha256=") {
		t.Fatalf("capture online fixture backup: %v\n%s", err, out)
	}
	_, route = f.placement(ctx, key)
	request.Target = route.Target
	if _, err := proxied.Get(trace, connect.NewRequest(request)); err != nil || !reused.Load() {
		t.Fatalf("pre-existing coordinator session was interrupted by online backup: reused=%t error=%v", reused.Load(), err)
	}
	if reply, err := warm.Apply(ctx, f.pair("post-online-backup", 1, true).request()); err != nil || reply.GetApplied() == nil {
		t.Fatalf("pre-existing KV client failed after online backup: %v, %v", reply, err)
	}
	t.Logf("wrong roles rejected; online backup completed without interrupting existing coordinator session elapsed_ms=%d", time.Since(start).Milliseconds())
}
