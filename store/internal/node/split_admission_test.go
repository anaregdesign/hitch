package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestSplitChecksAllVotersBeforeFenceAndRetainsFrozenSeedOnDiskFailure(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("split-test-inc!!")}
	route := &cluster.ShardRoute{Target: target, Range: &cluster.PhysicalKeyRange{}}
	key := []byte("moving")
	child := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 3, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: target.ClusterIncarnation},
		Range:  &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("default", key)},
	}
	for id := uint64(1); id <= 3; id++ {
		endpoint := &cluster.StoreEndpoint{StoreId: id}
		route.Replicas = append(route.Replicas, &cluster.ShardReplica{Store: endpoint, ReplicaId: id})
		child.Replicas = append(child.Replicas, &cluster.ShardReplica{Store: endpoint, ReplicaId: id + 3})
	}
	step := &cluster.TopologyStep{
		Id: &cluster.TopologyStepId{Change: &cluster.TopologyChangeId{
			ClusterIncarnation: target.ClusterIncarnation, RequestId: bytes.Repeat([]byte{7}, 16),
		}, Kind: cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT},
		Source: route, Assignment: &cluster.TopologyStep_Child{Child: child},
	}
	machine, err := mvcc.Open(filepath.Join(dir, "data"), target, route.Range, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer machine.Close()
	fenceCtx, loseReply := context.WithCancel(ctx)
	defer loseReply()
	workerReturned := make(chan struct{})
	var dropFenceReply atomic.Bool
	group, err := consensus.Open(consensus.Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: func(index uint64, command []byte) ([]byte, error) {
			result, err := machine.Apply(index, command)
			if err == nil && dropFenceReply.Load() && machine.Target().RangeEpoch == target.RangeEpoch+1 &&
				dropFenceReply.CompareAndSwap(true, false) {
				// Lose the worker's reply after durable apply, but before Raft can deliver it.
				loseReply()
				<-workerReturned
			}
			return result, err
		},
		RecoverApplied: func() (uint64, error) { return machine.Applied(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	campaignForMetricsTest(t, ctx, group)
	replica := &raftReplica{raft: group, shardState: machine, replicaID: 1, replicaStores: map[uint64]uint64{1: 1}}
	var low atomic.Bool
	low.Store(true)
	var seen [2]atomic.Uint64
	n := &Node{
		cfg: config.Config{StoreID: 1, DataDir: dir, Incarnation: target.ClusterIncarnation},
		ctx: ctx, replicas: map[uint64]*raftReplica{2: replica}, captureSlots: make(chan struct{}, 2),
		storePeers: make(map[uint64]*storePeer), snapshotStaging: dir,
	}
	for i := range seen {
		peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var check splitCapacityRequest
			if r.URL.Path != splitCapacityPath || json.NewDecoder(r.Body).Decode(&check) != nil ||
				!proto.Equal(check.Target, target) || check.Term == 0 || check.Index == 0 {
				t.Error("capacity check was not bound to the active parent")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			seen[i].Store(check.SeedBytes)
			if i == 1 && check.SeedBytes != 0 && low.Load() {
				http.Error(w, "voter staging would exhaust its disk", http.StatusInsufficientStorage)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		defer peer.Close()
		n.storePeers[uint64(i+2)] = &storePeer{origin: peer.URL, client: peer.Client()}
	}
	write := func(start uint64, value []byte) []byte {
		t.Helper()
		attempt := make([]byte, 16)
		binary.BigEndian.PutUint64(attempt[8:], start)
		command, err := mvcc.ApplyCommand(&cluster.ApplyRequest{
			Target: target,
			Transaction: &cluster.TxnRef{
				AttemptId: attempt, Keyspace: "default", PrimaryKey: key, ClusterIncarnation: target.ClusterIncarnation, CoordinatorId: "test",
			},
			Request: &kv.ApplyRequest{Keyspace: "default", Mutations: []*kv.Mutation{{
				Key: key, Operation: &kv.Mutation_PutValue{PutValue: value},
			}}},
		}, start+1)
		if err != nil {
			t.Fatal(err)
		}
		outcome, err := group.Propose(ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		result, err := mvcc.DecodeApply(outcome)
		if err != nil || len(result.GetResponse().GetApplied().GetRevision()) == 0 {
			t.Fatalf("parent did not acknowledge a write: %v, %v", result, err)
		}
		return result.GetResponse().GetApplied().GetRevision()
	}
	write(1, []byte("before deferral"))
	// A fresh preflight can become stale before the drained proposal window.
	// Recheck the actual size before proving or publishing the fence.
	prepare := func(context.Context, *raftReplica, *cluster.TopologyStep) (*splitFenceGuard, error) {
		epoch, _ := localSplitEpoch(replica, target)
		deadline := time.Now().Add(time.Minute)
		return &splitFenceGuard{epoch: epoch, freshTil: deadline, until: deadline.Unix(), minBytes: 1 << 20}, nil
	}
	if kind, err := n.admitSplit(replica, step, prepare); kind != cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW ||
		err == nil || !strings.Contains(err.Error(), "below the automatic split threshold") || !proto.Equal(machine.Target(), target) {
		t.Fatalf("an undersized shard did not defer the automatic fence: %v, %v", kind, err)
	}
	started := time.Now()
	if kind, err := n.admitSplit(replica, step, nil); kind != cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY || err == nil ||
		!proto.Equal(machine.Target(), target) || !proto.Equal(machine.Bounds(), route.Range) {
		t.Fatalf("a low-disk voter failed to defer without fencing: %v, %v", kind, err)
	} else {
		t.Logf("pre-fence remote refusal after %s: %v", time.Since(started).Round(time.Millisecond), err)
	}
	if seen[0].Load() == 0 || seen[0].Load() != seen[1].Load() {
		t.Fatalf("did not confirm the same exact seed cost on both peers: %d / %d", seen[0].Load(), seen[1].Load())
	}
	value := []byte("after deferral")
	revision := write(3, value)
	tight := os.Getenv("HITCH_TEST_LOW_SPACE_DIR")
	wantDiskError := checkpoint.ErrSpace
	if tight == "" {
		tight = filepath.Join(dir, "unavailable-staging-dir")
		wantDiskError = os.ErrNotExist
	}
	n.snapshotStaging = tight
	if kind, err := n.admitSplit(replica, step, nil); kind != cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY || !errors.Is(err, wantDiskError) {
		t.Fatalf("local staging failure was not detected before fencing: %v, %v", kind, err)
	} else {
		t.Logf("pre-fence local refusal: %v", err)
	}
	n.snapshotStaging = dir
	low.Store(false)
	before, err := group.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dropFenceReply.Store(true)
	n.ctx = fenceCtx
	func() {
		defer close(workerReturned)
		if kind, err := n.admitSplit(replica, step, nil); kind != cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_AWAIT_SPLIT_FENCE || !errors.Is(err, context.Canceled) {
			t.Fatalf("a lost reply was not reconciled as an unknown fence outcome: %v, %v", kind, err)
		}
	}()
	n.ctx = ctx
	if err := group.Step(ctx, &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Term: proto.Uint64(before.GetTerm() + 1),
	}); err != nil {
		t.Fatal(err)
	}
	campaignForMetricsTest(t, ctx, group)
	after, err := group.Status(ctx)
	if err != nil || after.GetTerm() <= before.GetTerm() {
		t.Fatalf("expected a replacement leadership term: %v, %v", after, err)
	}
	n.snapshotStaging = tight
	if _, err := n.installSplitSeed(replica, child); !errors.Is(err, wantDiskError) {
		t.Fatalf("expected a post-fence staging failure: %v", err)
	} else {
		t.Logf("post-fence staging refusal: %v", err)
	}
	if kind, err := n.admitSplit(replica, step, nil); kind != step.Id.Kind || err != nil {
		t.Fatalf("the new term could not recover the lost fence outcome despite low disk: %v, %v", kind, err)
	}
	if _, err := machine.PinCurrentRead(ctx, &cluster.GetRequest{
		Target: machine.Target(), Request: &kv.GetRequest{Keyspace: "default", Key: key},
	}); !errors.Is(err, mvcc.ErrWrongShard) {
		t.Fatalf("parent regained ownership after the bootstrap failure: %v", err)
	}
	receiver, err := mvcc.Open(filepath.Join(dir, "child"), child.Target, child.Range, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	seed, err := machine.SplitSeed(ctx, child)
	if err != nil || uint64(len(seed)) != seen[0].Load() {
		t.Fatalf("seed after failure differs from admitted size: %d, %v", len(seed), err)
	}
	if err := receiver.Restore(0, seed); err != nil {
		t.Fatal(err)
	}
	read := &cluster.GetRequest{Target: child.Target, Request: &kv.GetRequest{Keyspace: "default", Key: key}}
	pin, err := receiver.PinCurrentRead(ctx, read)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	got, err := pin.Get(ctx, read)
	if err != nil || !bytes.Equal(got.GetResponse().GetRecord().GetValue(), value) ||
		!bytes.Equal(got.GetResponse().GetRecord().GetRevision(), revision) {
		t.Fatalf("child did not recover exact acknowledged boundary revision: %v, %v", got, err)
	}
}
