package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"google.golang.org/protobuf/proto"
)

func TestOnlineTopology(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_TOPOLOGY_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_TOPOLOGY_ENV to the Store topology fixture")
	}
	f := &fixture{t: t, env: env, setup: make(map[uint64]endpoint)}
	var admins []endpoint
	for id := uint64(1); id <= 4; id++ {
		f.setup[id] = f.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
		if id < 4 {
			admins = append(admins, f.client(id, "operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"}))
		}
	}
	key := []byte{0xa0}
	physical := txnPhysical(key)
	parent := f.lookup(physical, 0)
	original := f.onePhase(parent, "default", key, []byte("split boundary"), nil)
	written, err := f.storeApply(parent, original)
	if err != nil || written.GetResponse().GetApplied() == nil {
		t.Fatalf("write at split key = %v, %v", written, err)
	}
	beforeBoundary := []byte{0x90}
	written, err = f.storeApply(parent, f.onePhase(parent, "default", beforeBoundary, []byte("before split boundary"), nil))
	if err != nil || written.GetResponse().GetApplied() == nil {
		t.Fatalf("write before split key = %v, %v", written, err)
	}
	public := topologyGateway(t, env)
	waitForPublicValue(t, public, key)
	scan := &kv.ScanRequest{Keyspace: "default", Limit: 1, Range: &kv.KeyRange{Start: beforeBoundary, End: []byte{0xa1}}}
	page := readTopologyScanPage(t, public, scan)
	if len(page.GetRecords()) != 1 || !bytes.Equal(page.GetRecords()[0].GetKey(), beforeBoundary) || len(page.GetNextPageToken()) == 0 {
		t.Fatalf("page before split lost its exclusive continuation: %v", page)
	}
	stopTraffic := watchPublicValue(t, public, key, "split boundary")
	defer stopTraffic()
	f.compose("stop", "store-3")
	t.Cleanup(func() { f.compose("start", "store-3") })
	parent = f.lookup(physical, 3)
	id := operationID(t, parent.Target.ClusterIncarnation)
	request := &cluster.SubmitTopologyChangeRequest{
		Id: id, Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: parent.Target, PhysicalSplitKey: physical,
		}},
	}
	submitChange(t, admins, request)
	awaitSplitDetail(t, admins, id, "pre-fence capacity deferred")
	f.checkValue(parent, "default", key, "split boundary")
	f.checkValue(parent, "default", beforeBoundary, "before split boundary")
	f.compose("start", "store-3")
	submitChange(t, admins, request) // Same ID after an unobserved reply.
	awaitChange(t, admins, id)
	child := f.lookup(physical, 0)
	if child.Target.ShardId == parent.Target.ShardId || !bytes.Equal(child.Range.Start, physical) {
		t.Fatalf("published child = %v", child)
	}
	scan.PageToken = page.GetNextPageToken()
	empty := readTopologyScanPage(t, public, scan)
	if len(empty.GetRecords()) != 0 || len(empty.GetNextPageToken()) == 0 {
		t.Fatalf("empty remainder of the parent lost its inclusive boundary continuation: %v", empty)
	}
	scan.PageToken = empty.GetNextPageToken()
	boundary := readTopologyScanPage(t, public, scan)
	if len(boundary.GetRecords()) != 1 || !bytes.Equal(boundary.GetRecords()[0].GetKey(), key) ||
		string(boundary.GetRecords()[0].GetValue()) != "split boundary" || len(boundary.GetNextPageToken()) != 0 {
		t.Fatalf("first child page skipped the boundary key or continued outside the range: %v", boundary)
	}
	legacy := proto.CloneOf(original)
	legacy.Transaction.AttemptId = newAttemptID(t)
	if answer, err := f.storeApply(parent, legacy); err == nil {
		t.Fatalf("previous parent accepted a write at the child boundary: %v", answer)
	}
	cutLeader := leaderStore(child)
	f.compose("kill", fmt.Sprintf("store-%d", cutLeader))
	t.Cleanup(func() { f.compose("start", fmt.Sprintf("store-%d", cutLeader)) })
	child = f.lookup(physical, cutLeader)
	f.checkValue(child, "default", key, "split boundary")
	if status := f.status(child, original.Transaction); status.GetCommitted() == nil {
		t.Fatalf("primary decision did not follow split key: %v", status)
	}
	f.compose("start", fmt.Sprintf("store-%d", cutLeader))
	f.compose("up", "-d", "--no-build", "store-4")
	registerID := operationID(t, child.Target.ClusterIncarnation)
	register := &cluster.SubmitTopologyChangeRequest{
		Id: registerID, Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{StoreId: 4, Origin: "https://store-4:8443"}},
	}
	submitChange(t, admins, register)
	awaitChange(t, admins, registerID)
	moveID := operationID(t, child.Target.ClusterIncarnation)
	move := &cluster.SubmitTopologyChangeRequest{
		Id: moveID, Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target: child.Target, SourceReplicaId: child.LeaderReplicaId, DestinationStoreId: 4,
		}},
	}
	submitChange(t, admins, move)
	awaitChange(t, admins, moveID)
	submitChange(t, admins, move)
	awaitChange(t, admins, moveID)
	final := lookupPublished(t, f, physical)
	if len(final.Replicas) != 3 || final.Target.MembershipVersion != child.Target.MembershipVersion+3 {
		t.Fatalf("unexpected final replica configuration: %v", final)
	}
	var destination uint64
	for _, replica := range final.Replicas {
		if replica.ReplicaId == child.LeaderReplicaId || replica.Learner {
			t.Fatalf("retired voter or learner still present: %v", final)
		}
		if replica.Store.StoreId == 4 {
			destination = replica.ReplicaId
		}
	}
	if destination == 0 {
		t.Fatalf("fourth Store not in final config: %v", final)
	}
	final.LeaderReplicaId = destination
	f.checkValue(final, "default", key, "split boundary")
	waitForPublicValue(t, public, key)

	catalogLeader := uint64(0)
	for i, peer := range admins {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		_, err := peer.admin.GetTopologyChange(ctx, connect.NewRequest(&cluster.GetTopologyChangeRequest{Id: moveID}))
		cancel()
		if err == nil {
			catalogLeader = uint64(i + 1)
			break
		}
	}
	if catalogLeader == 0 {
		t.Fatal("could not identify the catalog leader")
	}
	f.compose("kill", fmt.Sprintf("store-%d", catalogLeader))
	t.Cleanup(func() { f.compose("start", fmt.Sprintf("store-%d", catalogLeader)) })
	awaitChange(t, admins, moveID)
	submitChange(t, admins, move)
}

func operationID(t *testing.T, incarnation []byte) *cluster.TopologyChangeId {
	t.Helper()
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		t.Fatal(err)
	}
	return &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: id}
}

func submitChange(t *testing.T, peers []endpoint, request *cluster.SubmitTopologyChangeRequest) {
	t.Helper()
	timeout, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var last error
	for timeout.Err() == nil {
		for _, peer := range peers {
			ctx, stop := context.WithTimeout(timeout, 1200*time.Millisecond)
			response, err := peer.admin.SubmitTopologyChange(ctx, connect.NewRequest(request))
			stop()
			if err == nil && proto.Equal(response.Msg.Operation.Id, request.Id) {
				return
			}
			if connect.CodeOf(err) != connect.CodeUnavailable {
				last = err
			}
		}
		time.Sleep(75 * time.Millisecond)
	}
	t.Fatalf("submit topology operation: %v", last)
}

func awaitChange(t *testing.T, peers []endpoint, id *cluster.TopologyChangeId) {
	t.Helper()
	awaitChangeWithin(t, peers, id, 35*time.Second)
}

func awaitSplitDetail(t *testing.T, peers []endpoint, id *cluster.TopologyChangeId, detail string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		for _, peer := range peers {
			call, done := context.WithTimeout(ctx, 500*time.Millisecond)
			response, err := peer.admin.GetTopologyChange(call, connect.NewRequest(&cluster.GetTopologyChangeRequest{Id: id}))
			done()
			if err == nil {
				if op := response.Msg.GetOperation(); op.GetState() != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS {
					t.Fatalf("split changed ownership or failed before required admission: %v", op)
				} else if strings.Contains(op.GetDetail(), detail) {
					t.Logf("split admission detail: %s", op.GetDetail())
					return
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("split did not report %q within the test deadline", detail)
}

func awaitChangeWithin(t *testing.T, peers []endpoint, id *cluster.TopologyChangeId, wait time.Duration) {
	t.Helper()
	timeout, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	var last *cluster.TopologyChange
	var lastErr error
	for timeout.Err() == nil {
		for _, peer := range peers {
			ctx, stop := context.WithTimeout(timeout, 1200*time.Millisecond)
			response, err := peer.admin.GetTopologyChange(ctx, connect.NewRequest(&cluster.GetTopologyChangeRequest{Id: id}))
			stop()
			if err != nil {
				lastErr = err
				continue
			}
			last = response.Msg.GetOperation()
			switch last.GetState() {
			case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED:
				return
			case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED:
				t.Fatalf("topology operation %x failed: %s", id.RequestId, last.GetDetail())
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("topology operation %x did not complete: last state=%s detail=%q last RPC error=%v",
		id.RequestId, last.GetState(), last.GetDetail(), lastErr)
}

func lookupPublished(t *testing.T, f *fixture, physical []byte) *cluster.ShardRoute {
	t.Helper()
	for id := uint64(1); id <= 3; id++ {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		response, err := f.setup[id].placement.LookupShard(ctx, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: physical}))
		cancel()
		if err == nil {
			return response.Msg.Route
		}
	}
	t.Fatal("catalog failed all route lookups")
	return nil
}

func leaderStore(route *cluster.ShardRoute) uint64 {
	for _, replica := range route.Replicas {
		if replica.ReplicaId == route.LeaderReplicaId {
			return replica.Store.StoreId
		}
	}
	return 0
}

func topologyGateway(t *testing.T, env string) kvv1connect.KVServiceClient {
	t.Helper()
	dir := filepath.Dir(env)
	credentials, err := identity.Load(identity.Files{
		CertFile: filepath.Join(dir, "client", "cert.pem"), KeyFile: filepath.Join(dir, "client", "key.pem"),
		CAFile: filepath.Join(dir, "ca.pem"),
	}, identity.Identity{Role: identity.ClientRole, ID: "test-client"})
	if err != nil {
		t.Fatal(err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = credentials.ClientTLS(identity.Identity{Role: identity.GatewayRole, ID: "gateway-1"})
	t.Cleanup(transport.CloseIdleConnections)
	return kvv1connect.NewKVServiceClient(&http.Client{Transport: transport}, "https://localhost:18451")
}

func waitForPublicValue(t *testing.T, public kvv1connect.KVServiceClient, key []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	var last error
	for ctx.Err() == nil {
		reply, err := public.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: key}))
		if err == nil && string(reply.Msg.GetRecord().GetValue()) == "split boundary" {
			return
		}
		last = err
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("Gateway did not return split-boundary value: %v", last)
}

func readTopologyScanPage(t *testing.T, public kvv1connect.KVServiceClient, request *kv.ScanRequest) *kv.ScanResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	var last error
	for ctx.Err() == nil {
		reply, err := public.Scan(ctx, connect.NewRequest(request))
		if err == nil {
			return reply.Msg
		}
		last = err
		switch connect.CodeOf(err) {
		case connect.CodeUnavailable, connect.CodeDeadlineExceeded:
			time.Sleep(50 * time.Millisecond)
		default:
			t.Fatalf("Gateway scan during topology change: %v", err)
		}
	}
	t.Fatalf("Gateway scan did not recover after topology change: %v", last)
	return nil
}

func watchPublicValue(t *testing.T, public kvv1connect.KVServiceClient, key []byte, value string) func() {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				done <- nil
				return
			case <-ticker.C:
			}
			request, stop := context.WithTimeout(ctx, time.Second)
			reply, err := public.Get(request, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: key}))
			stop()
			if err == nil && string(reply.Msg.GetRecord().GetValue()) != value {
				done <- fmt.Errorf("successful Gateway read lost the acknowledged value: %v", reply.Msg)
				return
			}
		}
	}()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}
