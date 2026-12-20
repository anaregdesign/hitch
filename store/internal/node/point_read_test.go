package node

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"go.etcd.io/raft/v3/raftpb"
)

func TestPointReadUsesAppliedBarrierWithoutCatalog(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	dir := t.TempDir()
	instance := &Node{ctx: ctx, cfg: config.Config{KeyspaceGrants: testGrants("gateway"), StoreID: 1, Incarnation: []byte("point read fixture")}, replicas: make(map[uint64]*raftReplica)}
	instance.operations = instance.StartMaintenance(MaintenanceOptions{Interval: -1})
	target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: instance.cfg.Incarnation}
	data, err := mvcc.Open(filepath.Join(dir, "state"), target, &cluster.PhysicalKeyRange{}, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()
	group, err := consensus.Open(consensus.Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(dir, "raft"),
		Apply: data.Apply, RecoverApplied: func() (uint64, error) { return data.Applied(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	campaignForMetricsTest(t, ctx, group)
	current := &raftReplica{shardState: data, raft: group, replicaID: 1}
	instance.replicas[target.ShardId] = current
	key := []byte("key")
	put := &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte("value")}}
	command, err := mvcc.ApplyCommand(&cluster.ApplyRequest{
		Target: target,
		Transaction: &cluster.TxnRef{
			AttemptId: bytes.Repeat([]byte{1}, 16), Keyspace: "default", PrimaryKey: key, ClusterIncarnation: target.ClusterIncarnation, CoordinatorId: "gateway",
		},
		Request: &kv.ApplyRequest{Keyspace: "default", Mutations: []*kv.Mutation{put}},
	}, 2)
	if err != nil {
		t.Fatal(err)
	}
	propose := func(command []byte) {
		t.Helper()
		result, err := group.Propose(ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		if err := mvcc.CheckOutcome(result); err != nil {
			t.Fatal(err)
		}
	}
	propose(command)
	auth := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: identity.CoordinatorRole, ID: "gateway"})
	get := &cluster.GetRequest{Target: target, Request: &kv.GetRequest{Keyspace: "default", Key: key}}
	applied := group.Applied()
	latest, err := instance.Get(auth, connect.NewRequest(get))
	if err != nil || string(latest.Msg.GetResponse().GetRecord().GetValue()) != "value" {
		t.Fatalf("Get without catalog did not read the committed record: %v, %v", latest, err)
	}
	batch := &cluster.BatchGetRequest{Target: target, Request: &kv.BatchGetRequest{
		Keyspace: "default", Keys: [][]byte{key, []byte("missing"), key}, ReadView: latest.Msg.GetResponse().GetReadView(),
	}}
	answer, err := instance.BatchGet(auth, connect.NewRequest(batch))
	if err != nil {
		t.Fatalf("guarded BatchGet without catalog: %v", err)
	}
	records := answer.Msg.GetResponse().GetResults()
	if len(records) != 3 || string(records[0].GetRecord().GetValue()) != "value" || records[1].GetRecord() != nil ||
		string(records[2].GetRecord().GetValue()) != "value" || group.Applied() != applied {
		t.Fatalf("point reads changed the durable index or returned incorrect records: %v", answer.Msg)
	}
	scan := &cluster.ScanRequest{Target: target, Keyspace: "default",
		PhysicalRange: &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("default", nil), End: mvcc.KeyspaceEnd("default")},
		ReadView:      latest.Msg.GetResponse().GetReadView(),
	}
	page, err := instance.Scan(auth, connect.NewRequest(scan))
	if err != nil || len(page.Msg.GetRecords()) != 1 || string(page.Msg.GetRecords()[0].GetValue()) != "value" ||
		group.Applied() != applied {
		t.Fatalf("Scan used a durable fence or failed to read the committed page without the catalog: %v, %v", page, err)
	}
	intent, err := mvcc.PrewriteCommand(&cluster.PrewriteRequest{
		Target: target, Transaction: &cluster.TxnRef{
			StartTs: 3, Keyspace: "default", PrimaryKey: []byte("other shard"), ClusterIncarnation: target.ClusterIncarnation, CoordinatorId: "gateway",
		},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put}},
	})
	if err != nil {
		t.Fatal(err)
	}
	propose(intent)
	disjoint := &cluster.GetRequest{Target: target, Request: &kv.GetRequest{Keyspace: "default", Key: []byte("unrelated")}}
	if answer, err := instance.Get(auth, connect.NewRequest(disjoint)); err != nil ||
		answer.Msg.GetResponse().GetRecord() != nil || len(answer.Msg.GetResponse().GetReadView()) != 0 {
		t.Fatalf("Get outside an intent-bearing scope could not read without the catalog: %v, %v", answer, err)
	}
	if answer, err := instance.Get(auth, connect.NewRequest(get)); answer != nil || connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("Get returned local state with an unresolved intent and no timestamp oracle: %v, %v", answer, err)
	}
	if answer, err := instance.BatchGet(auth, connect.NewRequest(batch)); answer != nil || connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("BatchGet returned local state with an unresolved intent and no timestamp oracle: %v, %v", answer, err)
	}
	if answer, err := instance.Scan(auth, connect.NewRequest(scan)); answer != nil || connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("Scan returned local state with an unresolved intent and no timestamp oracle: %v, %v", answer, err)
	}
	metrics := string(instance.operations.renderMetrics())
	for _, series := range []string{
		`hitch_store_read_barrier_duration_seconds_count{operation="get",outcome="ok"} 1`,
		`hitch_store_read_barrier_duration_seconds_count{operation="batch_get",outcome="ok"} 1`,
		`hitch_store_read_barrier_duration_seconds_count{operation="scan",outcome="ok"} 1`,
		`hitch_store_read_barrier_duration_seconds_count{operation="get",outcome="ok_scoped"} 1`,
		`hitch_store_read_barrier_duration_seconds_count{operation="get",outcome="overlapping_intents"} 1`,
		`hitch_store_read_fallbacks_total{operation="get",reason="overlapping_intents"} 1`,
		`hitch_store_read_fallbacks_total{operation="batch_get",reason="applied_intents"} 1`,
		`hitch_store_read_fallbacks_total{operation="scan",reason="applied_intents"} 1`,
		`hitch_store_read_timestamp_duration_seconds_count{operation="get",outcome="unavailable"} 1`,
		`hitch_store_read_timestamp_duration_seconds_count{operation="batch_get",outcome="unavailable"} 1`,
	} {
		if !strings.Contains(metrics, series+"\n") {
			t.Errorf("missing path metric %q", series)
		}
	}
	for _, operation := range []string{"get", "batch_get", "scan"} {
		if strings.Contains(metrics, `hitch_store_read_barrier_duration_seconds_count{operation="`+operation+`",outcome="intents"}`) {
			t.Errorf("%s with a positive intent hint attempted a read barrier", operation)
		}
	}
	delete(instance.replicas, target.ShardId)
	if pin, err := instance.pinCurrentRead(auth, current, target, get); pin != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("removed replica was eligible for snapshot capture: %v, %v", pin, err)
	}
}

func TestPointReadRejectsIsolatedLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	peers := []uint64{1, 2, 3}
	incarnation := []byte("quorum fixture")
	target := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: incarnation}
	groups := make(map[uint64]*consensus.Replica)
	var data *mvcc.Machine
	queue := make(chan *raftpb.Message, 64)
	var isolated atomic.Bool
	for _, id := range peers {
		dir := t.TempDir()
		machine, err := mvcc.Open(filepath.Join(dir, "state"), target, &cluster.PhysicalKeyRange{}, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := machine.Close(); err != nil {
				t.Error(err)
			}
		})
		group, err := consensus.Open(consensus.Config{
			ID: id, InitialVoters: peers, Dir: filepath.Join(dir, "raft"), ElectionTicks: 40,
			Apply: machine.Apply, RecoverApplied: func() (uint64, error) { return machine.Applied(), nil },
			Send: func(messages []*raftpb.Message) {
				for _, message := range messages {
					select {
					case queue <- message:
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
			if err := group.Close(); err != nil {
				t.Error(err)
			}
		})
		groups[id] = group
		if id == 1 {
			data = machine
		}
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-ctx.Done():
				return
			case message := <-queue:
				if isolated.Load() && (message.GetFrom() == 1 || message.GetTo() == 1) {
					continue
				}
				if err := groups[message.GetTo()].Step(ctx, message); err != nil && ctx.Err() == nil {
					t.Errorf("deliver Raft message: %v", err)
					return
				}
			}
		}
	}()
	defer func() {
		cancel()
		<-stopped
	}()
	leader := groups[1]
	campaignForMetricsTest(t, ctx, leader)
	instance := &Node{cfg: config.Config{KeyspaceGrants: testGrants("gateway"), StoreID: 1, Incarnation: incarnation}, replicas: map[uint64]*raftReplica{
		target.ShardId: {shardState: data, raft: leader, replicaID: 1},
	}}
	auth := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: identity.CoordinatorRole, ID: "gateway"})
	key := []byte("absent")
	get := &cluster.GetRequest{Target: target, Request: &kv.GetRequest{Keyspace: "default", Key: key}}
	if _, err := instance.Get(auth, connect.NewRequest(get)); err != nil {
		t.Fatalf("healthy majority read: %v", err)
	}
	isolated.Store(true)
	minority, stopRead := context.WithTimeout(auth, 80*time.Millisecond)
	defer stopRead()
	batch := &cluster.BatchGetRequest{Target: target, Request: &kv.BatchGetRequest{Keyspace: "default", Keys: [][]byte{key}}}
	if answer, err := instance.BatchGet(minority, connect.NewRequest(batch)); answer != nil || connect.CodeOf(err) != connect.CodeDeadlineExceeded {
		t.Fatalf("quorumless leader served a fresh BatchGet: %v, %v", answer, err)
	}
	scanCtx, stopScan := context.WithTimeout(auth, 80*time.Millisecond)
	defer stopScan()
	scan := &cluster.ScanRequest{Target: target, Keyspace: "default",
		PhysicalRange: &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("default", nil), End: mvcc.KeyspaceEnd("default")},
	}
	if answer, err := instance.Scan(scanCtx, connect.NewRequest(scan)); answer != nil || connect.CodeOf(err) != connect.CodeDeadlineExceeded {
		t.Fatalf("quorumless leader served a fresh Scan: %v, %v", answer, err)
	}
}
