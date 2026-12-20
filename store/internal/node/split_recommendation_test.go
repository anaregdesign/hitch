package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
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
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestTrafficSplitRecommendationDoesNotWriteTopology(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	now := time.Now()
	route := testSplitRoute()
	route.Range = &cluster.PhysicalKeyRange{} // Catalog owns the entire physical domain.
	nodes := openSplitRecommendationFixture(t, ctx, route, func() time.Time { return now })
	n := nodes[1]
	const coordinator = "split-test"
	coord := identity.Identity{Role: identity.CoordinatorRole, ID: coordinator}
	operator := identity.Identity{Role: identity.OperatorRole, ID: "split-test"}
	auth := context.WithValue(ctx, callerIdentityKey{}, coord)
	keys := [][]byte{{'a', 0xff}, {'m', 0}}
	values := [][]byte{{0xff, 0}, []byte("upper value")}
	revisions := make([][]byte, len(keys))
	matchesRecord := func(record *kv.Record, i int) bool {
		return bytes.Equal(record.GetKey(), keys[i]) && bytes.Equal(record.GetValue(), values[i]) &&
			bytes.Equal(record.GetRevision(), revisions[i])
	}
	getReq := func(key []byte, attempt string) *connect.Request[cluster.GetRequest] {
		req := connect.NewRequest(&cluster.GetRequest{Target: route.Target, Request: &kv.GetRequest{Keyspace: "default", Key: key}})
		if attempt != "" {
			req.Header().Set(workloadAttemptHeader, attempt)
		}
		return req
	}
	for i, key := range keys {
		attempt := make([]byte, 16)
		attempt[15] = byte(i + 1)
		msg := &cluster.ApplyRequest{
			Target: route.Target,
			Transaction: &cluster.TxnRef{
				AttemptId: attempt, Keyspace: "default", PrimaryKey: key, ClusterIncarnation: route.Target.ClusterIncarnation, CoordinatorId: coordinator,
			},
			Request: &kv.ApplyRequest{Keyspace: "default", Mutations: []*kv.Mutation{{
				Key: key, Operation: &kv.Mutation_PutValue{PutValue: values[i]},
			}}},
		}
		req := connect.NewRequest(msg)
		req.Header().Set(workloadAttemptHeader, "first")
		result, err := n.Apply(auth, req)
		if err != nil || len(result.Msg.GetResponse().GetApplied().GetRevision()) == 0 {
			t.Fatalf("fixture write did not acknowledge a revision: %v, %v", result, err)
		}
		revisions[i] = result.Msg.GetResponse().GetApplied().GetRevision()
		replay := connect.NewRequest(msg)
		replay.Header().Set(workloadAttemptHeader, "retry")
		again, err := n.Apply(auth, replay)
		if err != nil || !proto.Equal(result.Msg, again.Msg) {
			t.Fatalf("retry changed the acknowledged Apply: %v, %v", again, err)
		}
	}
	recordTestSplitWork(n.splitSampler, &now, func(_, _ int) {
		for range 6 {
			for i, key := range keys {
				result, err := n.Get(auth, getReq(key, "first"))
				if err != nil || !matchesRecord(result.Msg.GetResponse().GetRecord(), i) {
					t.Fatalf("leader read did not return the acknowledged record: %v, %v", result, err)
				}
			}
		}
	}, splitHistoryWindows)
	if _, err := nodes[2].Get(auth, getReq(keys[0], "first")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("follower accepted a serving request: %v", err)
	}
	if nodes[2].splitSampler.observed[splitFirst] != 0 {
		t.Fatal("follower or Raft replay inflated the demand sample")
	}

	input := splitAssessmentInput{Target: route.Target, Policy: testSplitPolicy(), Evidence: testSplitEvidence(now, route)}
	// Window zero contains two exact Apply retries. Permit their known
	// write work in the dry run without treating it as demand.
	input.Policy.MaxUnattributed = 0.6
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	call := func(caller identity.Identity, node *Node) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, splitRecommendationPath, bytes.NewReader(body))
		reply := httptest.NewRecorder()
		node.inspectSplitRecommendation(reply, req.WithContext(context.WithValue(ctx, callerIdentityKey{}, caller)))
		return reply
	}
	assess := func(node *Node) splitAssessment {
		t.Helper()
		reply := call(operator, node)
		var answer splitAssessment
		if reply.Code != http.StatusOK || json.Unmarshal(reply.Body.Bytes(), &answer) != nil {
			t.Fatalf("assessment = status %d, body %s", reply.Code, reply.Body.String())
		}
		return answer
	}
	if code := call(coord, n).Code; code != http.StatusForbidden {
		t.Fatalf("coordinator obtained access to operator assessment: HTTP %d", code)
	}
	if got := assess(new(Node)); got.Reason != "off" || got.Recommendation != nil {
		t.Fatalf("off mode evaluated a candidate: %+v", got)
	}
	if err := inspectionBarrier(ctx, nodes[2].localReplica(catalogGroupID)); err != nil {
		t.Fatal(err)
	}
	beforeCatalog, err := nodes[2].catalog.Applied()
	if err != nil {
		t.Fatal(err)
	}
	data := n.localReplica(route.Target.ShardId).shardState
	beforeShard := data.Applied()
	beforeRoute := data.Route()
	answer := assess(n)
	rec := answer.Recommendation
	if answer.Reason != "recommended" || rec == nil || !bytes.Equal(rec.Boundary, mvcc.PhysicalPosition("default", keys[1])) ||
		rec.ParentEncodedBytes == 0 || rec.ChildSeedUpperBytes == 0 || rec.RequiredBytesPerStore != 2*rec.ChildSeedUpperBytes ||
		rec.Windows[0].Retry.Writes == 0 || rec.PossibleChildLeaderStore != 2 {
		t.Fatalf("expected a bounded read-only recommendation, got %+v: %+v", answer, rec)
	}
	for i, key := range keys {
		result, err := n.Get(auth, getReq(key, "first"))
		if err != nil || !matchesRecord(result.Msg.GetResponse().GetRecord(), i) {
			t.Fatalf("dry run changed a value, revision or key: %v, %v", result, err)
		}
	}
	afterCatalog, err := nodes[2].catalog.Applied()
	if err != nil {
		t.Fatal(err)
	}
	afterShard := data.Applied()
	routes := nodes[2].catalog.Routes()
	if beforeCatalog != afterCatalog || beforeShard != afterShard ||
		len(routes) != 1 || !proto.Equal(routes[0], route) || !proto.Equal(data.Route(), beforeRoute) {
		t.Fatalf("dry run wrote state: catalog %d -> %d, shard %d -> %d, routes %v", beforeCatalog, afterCatalog, beforeShard, afterShard, routes)
	}
	var metrics bytes.Buffer
	n.splitSampler.writeMetrics(&metrics)
	if output := metrics.String(); !strings.Contains(output, `attempt="retry"} 2`) ||
		!strings.Contains(output, `reason="recommended"} 1`) ||
		strings.Contains(output, "shard_id") || strings.Contains(output, "keyspace") {
		t.Fatalf("split metrics were not bounded: %s", output)
	}

	scan := &cluster.ScanRequest{Target: route.Target, Keyspace: "default", Limit: 1,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("default", nil), End: mvcc.KeyspaceEnd("default")}}
	page, err := n.Scan(auth, connect.NewRequest(scan))
	if err != nil || !page.Msg.GetHasMore() || len(page.Msg.Records) != 1 || !matchesRecord(page.Msg.Records[0], 0) {
		t.Fatalf("first Scan page changed: %v, %v", page, err)
	}
	scan.PhysicalAfterKey = mvcc.PhysicalPosition("default", page.Msg.Records[0].Key)
	next, err := n.Scan(auth, connect.NewRequest(scan))
	if err != nil || next.Msg.GetHasMore() || len(next.Msg.Records) != 1 || !matchesRecord(next.Msg.Records[0], 1) {
		t.Fatalf("resumed Scan page changed: %v, %v", next, err)
	}
	epoch, _ := localSplitEpoch(n.localReplica(route.Target.ShardId), route.Target)
	shard := n.splitSampler.shards[route.Target.ShardId]
	if shard.epoch != epoch || shard.windows[3].work[splitUnknown].Examined != 3 {
		t.Fatal("scan work did not include lookahead or keep unmarked work out of demand")
	}

	// A remote assigned Store without staging slots must block even though
	// its disk and the preferred child-leader Store are otherwise healthy.
	for range cap(nodes[3].snapSlots) {
		nodes[3].snapSlots <- struct{}{}
	}
	if got := assess(n); got.Reason != "maintenance" || got.Recommendation != nil {
		t.Fatalf("candidate ignored an assigned Store's staging pressure: %+v", got)
	}
	for range cap(nodes[3].snapSlots) {
		<-nodes[3].snapSlots
	}
	nodes[3].inspection.Store(true)
	if got := assess(n); got.Reason != "maintenance" || got.Recommendation != nil {
		t.Fatalf("candidate ignored an assigned Store's restore inspection: %+v", got)
	}
	nodes[3].inspection.Store(false)

	manual := &cluster.SubmitTopologyChangeRequest{
		Id: &cluster.TopologyChangeId{ClusterIncarnation: route.Target.ClusterIncarnation, RequestId: bytes.Repeat([]byte{1}, 16)},
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: route.Target, PhysicalSplitKey: rec.Boundary,
		}},
	}
	ops := context.WithValue(ctx, callerIdentityKey{}, operator)
	if _, err := nodes[2].SubmitTopologyChange(ops, connect.NewRequest(manual)); err != nil {
		t.Fatal(err)
	}
	if got := assess(n); got.Reason != "topology_busy" || got.Recommendation != nil {
		t.Fatalf("candidate ignored the accepted manual split: %+v", got)
	}
	group := n.localReplica(route.Target.ShardId).raft
	if err := group.TransferLeader(ctx, 3); err != nil {
		t.Fatal(err)
	}
	for !nodes[3].localReplica(route.Target.ShardId).raft.IsLeader() || group.IsLeader() {
		select {
		case <-ctx.Done():
			t.Fatal("shard leadership did not move")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if got := assess(n); got.Reason != "not_leader" {
		t.Fatalf("former leader returned %+v", got)
	}
	if got := assess(nodes[3]); got.Reason != "missing_samples" {
		t.Fatalf("new leader inherited demand samples: %+v", got)
	}
}

func openSplitRecommendationFixture(t *testing.T, ctx context.Context, route *cluster.ShardRoute, now func() time.Time) map[uint64]*Node {
	t.Helper()
	nodes := make(map[uint64]*Node)
	type envelope struct {
		group uint64
		msg   *raftpb.Message
	}
	queue := make(chan envelope, 256)
	peers := []uint64{1, 2, 3}
	stores := []*cluster.StoreEndpoint{route.Replicas[0].Store, route.Replicas[1].Store, route.Replicas[2].Store}
	for _, id := range peers {
		dir := t.TempDir()
		n := &Node{
			cfg: config.Config{KeyspaceGrants: testGrants("split-test"), StoreID: id, DataDir: dir, Incarnation: route.Target.ClusterIncarnation}, ctx: ctx,
			replicas: make(map[uint64]*raftReplica), storePeers: make(map[uint64]*storePeer), splitSampler: newSplitSampler(now, splitWindowDuration),
			snapshotStaging: filepath.Join(dir, "staging"), snapSlots: make(chan struct{}, 2), captureSlots: make(chan struct{}, 2),
		}
		nodes[id] = n
		if err := os.Mkdir(n.snapshotStaging, 0700); err != nil {
			t.Fatal(err)
		}
		var err error
		n.catalog, err = catalog.Open(filepath.Join(dir, "catalog"), []byte("split-test"), false, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.catalog.Close() })
		if err := n.catalog.BootstrapTopology(route.Target.ClusterIncarnation, []*cluster.ShardRoute{route}, stores); err != nil {
			t.Fatal(err)
		}
		data, err := mvcc.Open(filepath.Join(dir, "shard"), route.Target, route.Range, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = data.Close() })
		open := func(group uint64, apply func(uint64, []byte) ([]byte, error), recover func() (uint64, error)) *consensus.Replica {
			g, err := consensus.Open(consensus.Config{
				ID: id, InitialVoters: peers, Dir: filepath.Join(dir, fmt.Sprintf("raft-%d", group)),
				Tick: 10 * time.Millisecond, HeartbeatTicks: 10, ElectionTicks: 10000, Apply: apply, RecoverApplied: recover,
				Send: func(messages []*raftpb.Message) {
					for _, msg := range messages {
						select {
						case queue <- envelope{group, msg}:
						case <-ctx.Done():
							return
						}
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := g.Close(); err != nil {
					t.Error(err)
				}
			})
			return g
		}
		catReplica := &raftReplica{
			raft: open(catalogGroupID, n.catalog.Apply, n.catalog.Applied), replicaID: id,
			replicaStores: map[uint64]uint64{1: 1, 2: 2, 3: 3},
		}
		n.replicas[catalogGroupID] = catReplica
		local := &raftReplica{
			raft:       open(route.Target.ShardId, data.Apply, func() (uint64, error) { return data.Applied(), nil }),
			shardState: data, replicaID: id,
		}
		local.route.Store(proto.CloneOf(route))
		local.onePhase.init(n, local)
		t.Cleanup(local.onePhase.stop)
		n.replicas[route.Target.ShardId] = local
	}
	for id, remote := range nodes {
		placementPath, placementHandler := clusterv1connect.NewPlacementServiceHandler(remote)
		mux := http.NewServeMux()
		mux.Handle(placementPath, placementHandler)
		mux.HandleFunc(splitProbePath, remote.inspectSplitProbe)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// The production handler supplies this identity after Store mTLS.
			mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerIdentityKey{}, identity.Store(1))))
		}))
		t.Cleanup(server.Close)
		transport := new(http.Transport)
		t.Cleanup(transport.CloseIdleConnections)
		client := server.Client()
		placement := clusterv1connect.NewPlacementServiceClient(client, server.URL)
		for other, n := range nodes {
			if other != id {
				peer := &storePeer{storeID: id, origin: server.URL, transport: transport, client: client, placement: placement}
				n.storePeers[id] = peer
				n.seedStores = append(n.seedStores, peer)
			}
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case e := <-queue:
				receiver := nodes[e.msg.GetTo()].localReplica(e.group)
				if err := receiver.raft.Step(ctx, e.msg); err != nil && ctx.Err() == nil {
					t.Errorf("deliver in-process Raft: %v", err)
					return
				}
			}
		}
	}()
	t.Cleanup(func() { <-done })
	for _, n := range nodes {
		for _, local := range n.replicas {
			status, err := local.raft.Status(ctx)
			if err != nil || len(status.Config.Voters[0]) != len(peers) {
				t.Fatalf("Raft fixture did not load bootstrap membership: %v, %v", status.Config, err)
			}
		}
	}
	campaignForMetricsTest(t, ctx, nodes[2].localReplica(catalogGroupID).raft)
	campaignForMetricsTest(t, ctx, nodes[1].localReplica(route.Target.ShardId).raft)
	return nodes
}
