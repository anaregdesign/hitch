package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const coordinator = "test-coordinator"

type fixture struct {
	t     *testing.T
	env   string
	setup map[uint64]endpoint
}

type endpoint struct {
	placement clusterv1connect.PlacementServiceClient
	kv        clusterv1connect.StoreKVServiceClient
	txn       clusterv1connect.TransactionServiceClient
	raft      clusterv1connect.RaftTransportServiceClient
	admin     clusterv1connect.TopologyAdminServiceClient
}

func TestFixedRangeStore(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_FIXTURE_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_FIXTURE_ENV to the running Compose fixture's environment file")
	}
	f := &fixture{t: t, env: env, setup: make(map[uint64]endpoint)}
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
	}

	a := f.lookup(mvcc.PhysicalPosition("default", []byte("a")), 0)
	b := f.lookup(mvcc.PhysicalPosition("default", []byte{0x80}), 0)
	if a.Target.ShardId == b.Target.ShardId {
		t.Fatal("fixed range boundary did not select separate Raft shards")
	}
	f.checkCoordinatorAdmission(a)
	f.checkMaximumApply(b)
	key := bytes.Repeat([]byte{0xff}, 16*1024)
	maxKeyspace := strings.Repeat("z", 64)
	written := f.onePhase(b, "default", key, []byte("first"), nil)
	applied, err := f.storeApply(b, written)
	if err != nil || len(applied.GetResponse().GetApplied().GetRevision()) == 0 {
		t.Fatalf("first Apply = %v, %v", applied, err)
	}
	other := f.onePhase(b, maxKeyspace, key, []byte("second"), nil)
	if answer, err := f.storeApply(b, other); err != nil || answer.GetResponse().GetApplied() == nil {
		t.Fatalf("second namespace Apply = %v, %v", answer, err)
	}
	f.checkValue(b, "default", key, "first")
	f.checkValue(b, maxKeyspace, key, "second")

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	nilScan, err := f.setup[leaderStore(b)].kv.Scan(ctx, connect.NewRequest(&cluster.ScanRequest{
		Target: b.Target, Keyspace: maxKeyspace,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition(maxKeyspace, nil), End: mvcc.KeyspaceEnd(maxKeyspace)},
	}))
	cancel()
	if err != nil || len(nilScan.Msg.Records) != 1 || !bytes.Equal(nilScan.Msg.Records[0].Key, key) {
		t.Fatalf("max Keyspace scan = %v, %v", nilScan, err)
	}
	failed := f.onePhase(b, "default", key, nil, &kv.Check{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}})
	if answer, err := f.storeApply(b, failed); err != nil || answer.GetResponse().GetConditionFailed() == nil {
		t.Fatalf("guarded Apply on an existing key = %v, %v", answer, err)
	}
	late := f.onePhase(b, "default", key, []byte("late"), nil)
	// An unknown status still allows delayed dispatch. Fence the attempt itself.
	if f.status(b, late.Transaction).GetUnknown() == nil {
		t.Fatal("the delayed transaction was already visible before dispatch")
	}
	rollbackCtx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	fenced, err := f.setup[leaderStore(b)].txn.FinishPrimary(rollbackCtx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target: b.Target, Transaction: late.Transaction,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}},
	}))
	stop()
	if err != nil || fenced.Msg.GetStatus().GetRolledBack() == nil {
		t.Fatalf("coordinator failed to fence delayed dispatch: %v, %v", fenced, err)
	}
	if answer, err := f.storeApply(b, late); err != nil || answer.GetRetry() == nil {
		t.Fatalf("delayed 1PC did not return its durable rejection: %v, %v", answer, err)
	}

	victim := leaderStore(b)
	f.compose("kill", fmt.Sprintf("store-%d", victim))
	t.Cleanup(func() { f.compose("start", fmt.Sprintf("store-%d", victim)) })
	next := f.lookup(mvcc.PhysicalPosition("default", []byte{0x80}), victim)
	f.checkValue(next, "default", key, "first")
	committedStatus := f.status(next, written.Transaction)
	revision := applied.GetResponse().GetApplied().GetRevision()
	if !bytes.Equal(committedStatus.GetOnePhaseResult().GetApplied().GetRevision(), revision) {
		t.Fatal("recovered Apply response did not preserve the published revision")
	}
	if check := f.status(next, failed.Transaction).GetOnePhaseResult().GetConditionFailed(); check == nil || check.CheckIndex != 0 {
		t.Fatalf("recovered condition failure = %v, want index zero", check)
	}
	if f.status(next, late.Transaction).GetRolledBack() == nil {
		t.Fatal("coordinator rollback marker did not survive leader loss")
	}
	f.compose("start", fmt.Sprintf("store-%d", victim))
	high := f.allocate()
	f.compose("restart")
	if nextTS := f.allocate(); nextTS <= high {
		t.Fatalf("timestamp after rolling restart = %d, before = %d", nextTS, high)
	}
	b = f.lookup(mvcc.PhysicalPosition("default", []byte{0x80}), 0)
	f.checkValue(b, "default", key, "first")
	f.checkValue(b, maxKeyspace, key, "second")
	f.checkRaftIdentity(b)
}

func (f *fixture) checkCoordinatorAdmission(route *cluster.ShardRoute) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), 5*time.Second)
	defer cancel()
	for _, credential := range []struct {
		folder string
		peer   identity.Identity
	}{
		{folder: "client", peer: identity.Identity{Role: identity.ClientRole, ID: "test-client"}},
		{folder: "gateway-1", peer: identity.Identity{Role: identity.GatewayRole, ID: "gateway-1"}},
	} {
		client := f.client(leaderStore(route), credential.folder, credential.peer)
		_, err := client.kv.Get(ctx, connect.NewRequest(&cluster.GetRequest{
			Target:  route.Target,
			Request: &kv.GetRequest{Keyspace: "default", Key: []byte("a")},
		}))
		if connect.CodeOf(err) != connect.CodePermissionDenied {
			f.t.Fatalf("%s role on a Store read returned %v", credential.peer.Role, err)
		}
	}
}

func (f *fixture) client(server uint64, certFolder string, localIdentity identity.Identity) endpoint {
	return f.clientAt(server, fmt.Sprintf("https://localhost:%d", 18440+server), certFolder, localIdentity)
}

// A Store probe must pass the same peer policy check as live replication
// before it can test routing, source identity or incarnation fencing.
type fixturePeerTransport struct {
	http.RoundTripper
	policy string
}

func (p fixturePeerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("Hitch-Messaging-Policy", p.policy)
	return p.RoundTripper.RoundTrip(r)
}

func (f *fixture) peerPolicy(id uint64) string {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), 10*time.Second)
	defer cancel()
	service := fmt.Sprintf("store-%d", id)
	// The effective Compose configuration may contain credentials. Never log it.
	raw, err := exec.CommandContext(ctx, "sh", "../../deploy/compose/hitch-compose.sh", f.env,
		"config", "--format", "json", service).Output()
	if err != nil {
		f.t.Fatalf("read %s configuration: %v", service, err)
	}
	var fixtureConfig struct {
		Services map[string]struct{ Environment map[string]string }
	}
	if err := json.Unmarshal(raw, &fixtureConfig); err != nil {
		f.t.Fatalf("decode %s configuration: %v", service, err)
	}
	env := fixtureConfig.Services[service].Environment
	cfg, err := config.Parse(nil, func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	})
	if err != nil || cfg.StoreID != id {
		f.t.Fatalf("invalid configuration for %s", service)
	}
	return cfg.PeerPolicy()
}

func (f *fixture) clientAt(server uint64, origin string, certFolder string, localIdentity identity.Identity) endpoint {
	f.t.Helper()
	root := filepath.Dir(f.env)
	credentials, err := identity.Load(identity.Files{
		CertFile: filepath.Join(root, certFolder, "cert.pem"), KeyFile: filepath.Join(root, certFolder, "key.pem"),
		CAFile: filepath.Join(root, "ca.pem"),
	}, localIdentity)
	if err != nil {
		f.t.Fatal(err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = credentials.ClientTLS(identity.Store(server))
	f.t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}
	if id, ok := localIdentity.StoreID(); ok {
		client.Transport = fixturePeerTransport{transport, f.peerPolicy(id)}
	}
	return endpoint{
		placement: clusterv1connect.NewPlacementServiceClient(client, origin),
		kv:        clusterv1connect.NewStoreKVServiceClient(client, origin),
		txn:       clusterv1connect.NewTransactionServiceClient(client, origin),
		raft:      clusterv1connect.NewRaftTransportServiceClient(client, origin),
		admin:     clusterv1connect.NewTopologyAdminServiceClient(client, origin),
	}
}

func (f *fixture) lookup(physical []byte, skip uint64) *cluster.ShardRoute {
	f.t.Helper()
	deadline, cancel := context.WithTimeout(f.t.Context(), 20*time.Second)
	defer cancel()
	observed := make(map[uint64]string)
	for deadline.Err() == nil {
		for id, store := range f.setup {
			ctx, cancel := context.WithTimeout(deadline, time.Second)
			answer, err := store.placement.LookupShard(ctx, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: physical}))
			cancel()
			if err == nil && leaderStore(answer.Msg.Route) != 0 && leaderStore(answer.Msg.Route) != skip {
				return answer.Msg.Route
			}
			if err != nil {
				observed[id] = err.Error()
			} else {
				observed[id] = fmt.Sprintf("shard=%d leader=%d", answer.Msg.Route.Target.ShardId, answer.Msg.Route.LeaderReplicaId)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.t.Fatalf("no route for %x with a live leader: %v", physical, observed)
	return nil
}

func (f *fixture) allocate() uint64 {
	f.t.Helper()
	deadline, cancel := context.WithTimeout(f.t.Context(), 20*time.Second)
	defer cancel()
	for deadline.Err() == nil {
		for _, store := range f.setup {
			ctx, cancel := context.WithTimeout(deadline, time.Second)
			answer, err := store.placement.AllocateTimestamp(ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
			cancel()
			if err == nil {
				return answer.Msg.FirstTimestamp
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.t.Fatal("catalog did not allocate a timestamp")
	return 0
}

func newAttemptID(t *testing.T) []byte {
	t.Helper()
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	return id[:]
}

func (f *fixture) onePhase(route *cluster.ShardRoute, namespace string, key, value []byte, check *kv.Check) *cluster.ApplyRequest {
	request := &kv.ApplyRequest{Keyspace: namespace}
	if check != nil {
		request.Checks = []*kv.Check{check}
	}
	request.Mutations = []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}}
	txn := &cluster.TxnRef{
		Keyspace: namespace, AttemptId: newAttemptID(f.t), PrimaryKey: key,
		ClusterIncarnation: route.Target.ClusterIncarnation, CoordinatorId: coordinator,
	}
	return &cluster.ApplyRequest{Target: route.Target, Transaction: txn, Request: request}
}

func (f *fixture) storeApply(route *cluster.ShardRoute, request *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
	ctx, cancel := context.WithTimeout(f.t.Context(), 5*time.Second)
	defer cancel()
	answer, err := f.setup[leaderStore(route)].kv.Apply(ctx, connect.NewRequest(request))
	if err != nil {
		return nil, err
	}
	return answer.Msg, nil
}

func (f *fixture) checkMaximumApply(route *cluster.ShardRoute) {
	f.t.Helper()
	const maxRequestBytes = 4 << 20
	const keyspace = "secondary"
	logical := &kv.ApplyRequest{Keyspace: keyspace}
	for i := range 128 {
		key := make([]byte, 16<<10)
		binary.BigEndian.PutUint16(key[len(key)-2:], uint16(i))
		put := &kv.Mutation_PutValue{}
		if i < 4 {
			put.PutValue = make([]byte, 512<<10)
		}
		logical.Mutations = append(logical.Mutations, &kv.Mutation{Key: key, Operation: put})
	}
	lastLargePut := logical.Mutations[3].Operation.(*kv.Mutation_PutValue)
	lastLargePut.PutValue = lastLargePut.PutValue[:len(lastLargePut.PutValue)-(proto.Size(logical)-maxRequestBytes)]
	if size := proto.Size(logical); size != maxRequestBytes {
		f.t.Fatalf("fixture Apply size = %d, want %d", size, maxRequestBytes)
	}
	request := &cluster.ApplyRequest{
		Target: route.Target, Request: logical,
		Transaction: &cluster.TxnRef{
			Keyspace: keyspace, PrimaryKey: logical.Mutations[0].Key, CoordinatorId: coordinator,
			AttemptId: newAttemptID(f.t), ClusterIncarnation: route.Target.ClusterIncarnation,
		},
	}
	applied, err := f.storeApply(route, request)
	if err != nil || len(applied.GetResponse().GetApplied().GetRevision()) == 0 {
		f.t.Fatalf("maximum Apply = %v, %v", applied, err)
	}
}

func (f *fixture) checkValue(route *cluster.ShardRoute, namespace string, key []byte, expected string) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), 5*time.Second)
	defer cancel()
	answer, err := f.setup[leaderStore(route)].kv.Get(ctx, connect.NewRequest(&cluster.GetRequest{
		Target: route.Target, Request: &kv.GetRequest{Keyspace: namespace, Key: key},
	}))
	if err != nil {
		f.t.Fatal(err)
	}
	if actual := string(answer.Msg.Response.GetRecord().GetValue()); actual != expected {
		f.t.Fatalf("namespace %q returned %q, want %q", namespace, actual, expected)
	}
}

func (f *fixture) checkRaftIdentity(route *cluster.ShardRoute) {
	test := f.client(1, "store-2", identity.Store(2))
	request := &cluster.SendMessagesRequest{SourceStoreId: 3, TargetStoreId: 1, ClusterIncarnation: route.Target.ClusterIncarnation}
	ctx, cancel := context.WithTimeout(f.t.Context(), 5*time.Second)
	defer cancel()
	if _, err := test.raft.SendMessages(ctx, connect.NewRequest(request)); connect.CodeOf(err) != connect.CodePermissionDenied {
		f.t.Fatalf("wrong source identity returned %v", err)
	}
	request.SourceStoreId = 2
	request.ClusterIncarnation = bytes.Repeat([]byte{0xff}, 16)
	if _, err := test.raft.SendMessages(ctx, connect.NewRequest(request)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		f.t.Fatalf("old incarnation returned %v", err)
	}
	oldTarget := proto.CloneOf(route.Target)
	oldTarget.ClusterIncarnation = request.ClusterIncarnation
	stream := test.raft.InstallSnapshot(ctx)
	if err := stream.Send(&cluster.InstallSnapshotRequest{
		Frame: &cluster.InstallSnapshotRequest_Header{Header: &cluster.SnapshotHeader{
			Shard:  oldTarget,
			Source: &cluster.RaftPeer{StoreId: 2, ReplicaId: 2}, Target: &cluster.RaftPeer{StoreId: 1, ReplicaId: 1},
		}},
	}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := stream.CloseAndReceive(); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		f.t.Fatalf("snapshot from old incarnation returned %v", err)
	}
	f.checkFailedSnapshots(ctx, test, route)
}

func (f *fixture) checkFailedSnapshots(ctx context.Context, test endpoint, route *cluster.ShardRoute) {
	f.t.Helper()
	conf := &raftpb.ConfState{}
	for _, replica := range route.Replicas {
		conf.Voters = append(conf.Voters, replica.ReplicaId)
	}
	msg := &raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(1),
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(1), Term: proto.Uint64(1), ConfState: conf}},
	}
	wire, err := proto.Marshal(msg)
	if err != nil {
		f.t.Fatal(err)
	}
	const snapshotFormat = 13
	header := &cluster.SnapshotHeader{
		Shard:  route.Target,
		Source: &cluster.RaftPeer{StoreId: 2, ReplicaId: 2}, Target: &cluster.RaftPeer{StoreId: 1, ReplicaId: 1},
		LastIncludedIndex: 1, LastIncludedTerm: 1, RaftMessage: append([]byte{0, snapshotFormat}, wire...),
		SizeBytes: 2, PayloadSha256: make([]byte, 32), FormatVersion: snapshotFormat, TotalChunks: 1,
	}
	for _, trial := range []struct {
		name string
		data []byte
		code connect.Code
	}{
		{"incomplete", []byte{1}, connect.CodeDataLoss},
		{"wrong digest", []byte{1, 2}, connect.CodeDataLoss},
		{"oversized frame", make([]byte, 2<<20), connect.CodeResourceExhausted},
	} {
		stream := test.raft.InstallSnapshot(ctx)
		if err := stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Header{Header: header}}); err != nil {
			f.t.Fatal(err)
		}
		chunkSum := sha256.Sum256(trial.data)
		if err := stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Chunk{
			Chunk: &cluster.SnapshotChunk{
				ChunkIndex:  0,
				OffsetBytes: 0,
				Kind:        cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_METADATA,
				ChunkSha256: chunkSum[:],
				Data:        trial.data,
			},
		}}); err != nil &&
			!errors.Is(err, io.EOF) {
			f.t.Fatal(err)
		}
		if _, err := stream.CloseAndReceive(); connect.CodeOf(err) != trial.code {
			f.t.Fatalf("%s snapshot returned %v", trial.name, err)
		}
	}
}

func (f *fixture) status(route *cluster.ShardRoute, txn *cluster.TxnRef) *cluster.PrimaryStatus {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), 5*time.Second)
	defer cancel()
	answer, err := f.setup[leaderStore(route)].txn.GetPrimaryStatus(ctx, connect.NewRequest(&cluster.GetPrimaryStatusRequest{
		Target: route.Target, Transaction: txn,
	}))
	if err != nil {
		f.t.Fatal(err)
	}
	return answer.Msg.Status
}

func (f *fixture) compose(args ...string) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	base := []string{"../../deploy/compose/hitch-compose.sh", f.env}
	command := exec.CommandContext(ctx, "sh", append(base, args...)...)
	out, err := command.CombinedOutput()
	if err != nil {
		f.t.Fatalf("docker compose %v: %v\n%s", args, err, out)
	}
}
