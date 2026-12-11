//go:build ignore

// Workspace Tier 1 suite (imports sibling sdk module): cd store && go test -tags=tier1 ./internal/node/*.go

package node

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func tier1Placement(f *qualificationCluster, store *qualificationStore) clusterv1connect.PlacementServiceClient {
	return clusterv1connect.NewPlacementServiceClient(f.client(store, f.writer), store.origin)
}

func tier1Txn(f *qualificationCluster, store *qualificationStore) clusterv1connect.TransactionServiceClient {
	return clusterv1connect.NewTransactionServiceClient(f.client(store, f.writer), store.origin)
}

func tier1SafetyOptions(opt tier1Options) tier1Options {
	if os.Getenv("HITCH_TIER1_SAFETY_DEFAULTS") == "1" {
		return tier1Options{Shipping: true}
	}
	return opt
}

func TestTier1SafetyWindowIsolation(t *testing.T) {
	const old = 3
	var isolated atomic.Bool
	var dropped atomic.Uint64
	opt := tier1Core
	opt.Window = 256
	f := tier1StartWith(t, tier1SafetyOptions(opt), "", nil, func(dest uint64, next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isolated.Load() && (r.URL.Path == clusterv1connect.RaftTransportServiceSendMessagesProcedure ||
				r.URL.Path == clusterv1connect.RaftTransportServiceInstallSnapshotProcedure) {
				if sender, _ := identity.Peer(r.TLS); dest == old || sender == identity.Store(old) {
					dropped.Add(1)
					http.Error(w, "fixture isolates the old voter", http.StatusServiceUnavailable)
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	})
	tier1Must(t, tier1Align(f))
	window := uint64(max(1, f.stores[old].cfg.CatalogTimestampWindow))
	split := tier1Placement(f, f.stores[old])
	first, err := split.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	tier1Must(t, err)
	cut := f.stores[old].node.localReplica(1).raft.Applied()
	f.wait("initial reservation durably applied by the majority", func() bool {
		return f.stores[1].node.localReplica(1).raft.Applied() >= cut &&
			f.stores[2].node.localReplica(1).raft.Applied() >= cut
	})
	isolated.Store(true)
	ctx, cancel := context.WithTimeout(f.ctx, 450*time.Millisecond)
	rejected, err := split.AllocateTimestamp(ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	cancel()
	if rejected != nil || (connect.CodeOf(err) != connect.CodeUnavailable && connect.CodeOf(err) != connect.CodeDeadlineExceeded) {
		t.Fatalf("isolated old allocator returned %v, %v", rejected, err)
	}
	var replacement *qualificationStore
	f.wait("Catalog majority replaces isolated leader", func() bool {
		for _, p := range f.stores[1:3] {
			if p.node.localReplica(1).raft.IsLeader() {
				replacement = p
				return true
			}
		}
		return false
	})
	fresh := tier1Placement(f, replacement)
	after, err := fresh.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{Count: 2}))
	tier1Must(t, err)
	upper := first.Msg.FirstTimestamp + window - 1
	if after.Msg.FirstTimestamp <= upper || after.Msg.LastTimestamp != after.Msg.FirstTimestamp+1 || dropped.Load() == 0 {
		t.Fatalf("replacement reused the old range or failed to exercise the cut: old upper %d, next %v", upper, after.Msg)
	}
	isolated.Store(false)
	f.wait("old leader learns replacement term", func() bool {
		return f.stores[old].node.localReplica(1).raft.Leader() == replacement.ID
	})
	for _, p := range f.stores[1:4] {
		p.node.cancel()
	}
	for _, p := range f.stores[1:4] {
		f.stop(p)
	}
	for _, p := range f.stores[1:4] {
		f.start(p.ID)
	}
	reopened, err := tier1Placement(f, f.leader(1)).AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	tier1Must(t, err)
	if reopened.Msg.FirstTimestamp <= max(after.Msg.FirstTimestamp+window-1, after.Msg.LastTimestamp) {
		t.Fatalf("reopened journal reused a retired reservation: %v", reopened.Msg)
	}
	t.Logf("tier1_fault window_isolation old_upper=%d replacement_start=%d restarted=%d dropped=%d",
		upper, after.Msg.FirstTimestamp, reopened.Msg.FirstTimestamp, dropped.Load())
}

func TestTier1SafetyPendingAndProtectedRead(t *testing.T) {
	var prevented atomic.Int64
	f := tier1StartWith(t, tier1SafetyOptions(tier1Core), "", nil, func(_ uint64, next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if sender, _ := identity.Peer(r.TLS); sender == identity.Store(1) &&
				r.URL.Path == clusterv1connect.TransactionServiceResolveLocksProcedure {
				prevented.Add(1)
				http.Error(w, "fixture holds background resolution", http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	tier1Must(t, tier1Align(f))
	primary, secondary := f.stores[1], f.stores[2]
	pk, sk := []byte("a/fault-pending"), []byte("d/fault-pending")
	pTarget := primary.node.localReplica(2).shardState.Target()
	sReplica := secondary.node.localReplica(3)
	get := func(token []byte) (*pb.GetResponse, error) {
		client := clusterv1connect.NewStoreKVServiceClient(f.client(secondary, f.writer), secondary.origin)
		reply, err := client.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{Target: sReplica.shardState.Target(),
			Request: &pb.GetRequest{Keyspace: "default", Key: sk, ReadView: token}}))
		if err != nil {
			return nil, err
		}
		return reply.Msg.GetResponse(), nil
	}
	guarded, err := get(nil)
	tier1Must(t, err)
	if len(guarded.GetReadView()) == 0 {
		t.Fatal("clean read did not provide a Read View")
	}
	clock := tier1Placement(f, f.stores[3])
	begin, err := clock.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	tier1Must(t, err)
	ref := &cluster.TxnRef{Keyspace: "default", PrimaryKey: pk, StartTs: begin.Msg.FirstTimestamp,
		ClusterIncarnation: pTarget.ClusterIncarnation, CoordinatorId: "test-coordinator"}
	value := []byte("published")
	prewrite := func(store *qualificationStore, target *cluster.ShardTarget, key []byte, manifest *cluster.PrimaryPrewrite) {
		req := &cluster.PrewriteRequest{Target: target, Transaction: ref, Primary: manifest, WriteSet: &cluster.TxnWriteSet{
			Mutations: []*pb.Mutation{{Key: key, Operation: &pb.Mutation_PutValue{PutValue: value}}},
		}}
		reply, err := tier1Txn(f, store).Prewrite(f.ctx, connect.NewRequest(req))
		tier1Must(t, err)
		if reply.Msg.GetPrepared().GetMinCommitTs() <= ref.StartTs {
			t.Fatalf("prewrite did not install an intent: %v", reply.Msg)
		}
	}
	prewrite(primary, pTarget, pk, &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pk, sk}})
	prewrite(secondary, sReplica.shardState.Target(), sk, nil)
	probe, err := tier1Txn(f, primary).GetTerminalPrimaryStatus(f.ctx, connect.NewRequest(&cluster.GetTerminalPrimaryStatusRequest{
		Target:       pTarget,
		Transactions: []*cluster.TxnRef{ref},
	}))
	wantCode := connect.CodeUnimplemented
	if primary.cfg.ResolveTerminalIntentsOnRead || primary.cfg.BatchTerminalResolution {
		wantCode = connect.CodePermissionDenied
	}
	if probe != nil || connect.CodeOf(err) != wantCode {
		t.Fatalf("terminal-only probe returned %v, %v; want %v", probe, err, wantCode)
	}
	if got, err := get(nil); got != nil || connect.CodeOf(err) != connect.CodeUnavailable ||
		!strings.Contains(err.Error(), mvcc.ErrPending.Error()) || sReplica.shardState.AppliedIntents() != 1 {
		t.Fatalf("read resolved or exposed an undecided primary: %v, %v", got, err)
	}
	decision, err := clock.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	tier1Must(t, err)
	reply, err := tier1Txn(f, primary).FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target: pTarget, Transaction: ref, Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: decision.Msg.FirstTimestamp}},
	}))
	tier1Must(t, err)
	if reply.Msg.GetStatus().GetCommitted().GetCommitTs() != decision.Msg.FirstTimestamp {
		t.Fatalf("incorrect primary decision: %v", reply.Msg)
	}
	before := sReplica.raft.Applied()
	if got, err := get(guarded.GetReadView()); got != nil || connect.CodeOf(err) != connect.CodeAborted ||
		sReplica.raft.Applied() != before+1 || sReplica.shardState.AppliedIntents() != 1 {
		t.Fatalf("protected read bypassed its fence or cleared an intent: %v, %v", got, err)
	}
	exact, err := get(nil)
	tier1Must(t, err)
	want := &pb.Record{Key: sk, Value: value, Revision: mvcc.Revision(pTarget.ClusterIncarnation, decision.Msg.FirstTimestamp)}
	intents := uint64(1)
	if secondary.cfg.ResolveTerminalIntentsOnRead {
		intents = 0
	}
	if !proto.Equal(exact.GetRecord(), want) || sReplica.raft.Applied() != before+2 || sReplica.shardState.AppliedIntents() != intents {
		t.Fatalf("terminal read returned wrong data or used the wrong resolution path: %v, index=%d intents=%d",
			exact, sReplica.raft.Applied(), sReplica.shardState.AppliedIntents())
	}
	t.Logf("tier1_fault pending_preserved=1 protected_fences=1 unguarded_resolutions=%d blocked=%d", 1-intents, prevented.Load())
}

func TestTier1SafetyFinishTransport(t *testing.T) {
	for _, execute := range []bool{true, false} {
		name := "decision_unreachable"
		if execute {
			name = "reply_lost_after_commit"
		}
		t.Run(name, func(t *testing.T) {
			var drops atomic.Int64
			var committed atomic.Bool
			opt := tier1SafetyOptions(tier1Core)
			f := tier1StartWith(t, opt, "", nil, func(_ uint64, next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					who, _ := identity.Peer(r.TLS)
					if who.Role == identity.CoordinatorRole {
						switch r.URL.Path {
						case clusterv1connect.TransactionServiceFinishPrimaryProcedure:
							if drops.Add(1) == 1 && execute {
								result := httptest.NewRecorder()
								next.ServeHTTP(result, r)
								committed.Store(result.Code == http.StatusOK && result.Body.Len() != 0)
							}
							panic(http.ErrAbortHandler)
						case clusterv1connect.TransactionServiceGetPrimaryStatusProcedure:
							if !execute {
								http.Error(w, "fixture hides the primary outcome", http.StatusServiceUnavailable)
								return
							}
						}
					}
					next.ServeHTTP(w, r)
				})
			})
			tier1Must(t, tier1Align(f))
			var mu sync.Mutex
			var events []sdk.Event
			space := tier1Client(f, opt, func(e sdk.Event) {
				if e.Kind == sdk.EventStoreRPC && (e.Operation == "lookup_shard" || e.Operation == "get_primary_status") {
					mu.Lock()
					events = append(events, e)
					mu.Unlock()
				}
			})
			job := tier1Job{Keys: [][]byte{[]byte("a/lost"), []byte("d/lost")}, Value: []byte("retained")}
			ctx, cancel := context.WithTimeout(f.ctx, 4*time.Second)
			start := time.Now()
			tier1Apply(ctx, space, &job)
			cancel()
			if drops.Load() == 0 {
				t.Fatalf("fault did not reach FinishPrimary: %+v", job)
			}
			if !execute {
				if job.Outcome != "unknown" || time.Since(start) > 4500*time.Millisecond {
					t.Fatalf("unreachable decision did not return bounded unknown: %+v", job)
				}
				t.Logf("tier1_fault unreachable_unknown=1 finish_attempts=%d", drops.Load())
				return
			}
			status := slices.IndexFunc(events, func(e sdk.Event) bool { return e.Operation == "get_primary_status" && e.Outcome == "committed" })
			if !committed.Load() || job.Outcome != "ack" || status <= 0 || events[status-1].Operation != "lookup_shard" {
				t.Fatalf("missing exact recovered result after authoritative refresh: %+v, %v", job, events)
			}
			expected := make(map[string]*pb.Record)
			for _, key := range job.Keys {
				got, err := space.Get(f.ctx, &pb.GetRequest{Key: key})
				tier1Must(t, err)
				want := &pb.Record{Key: key, Value: job.Value, Revision: job.Revision}
				if !proto.Equal(want, got.GetRecord()) {
					t.Fatalf("recovered ACK does not match the record: %v", got)
				}
				expected[string(key)] = want
			}
			f.wait("lost-response recovery removes all intents", func() bool {
				for _, p := range f.stores[1:4] {
					for group := uint64(2); group <= 5; group++ {
						if p.node.localReplica(group).shardState.AppliedIntents() != 0 {
							return false
						}
					}
				}
				return true
			})
			proof := tier1Trial{Options: opt}
			tier1CutAndRestore(f, &proof, expected)
			t.Logf("tier1_fault response_executed=1 finish_attempts=%d authoritative_refresh=1 cuts=%d restored=%d",
				drops.Load(), len(proof.Cuts), proof.Restored)
		})
	}
}

func TestTier1SafetySplitWithSharedStoreJournal(t *testing.T) {
	opt := tier1SafetyOptions(tier1Core)
	f := tier1Start(t, opt, "", nil)
	tier1Must(t, tier1Align(f))
	space := tier1Client(f, opt, nil)
	job := tier1Job{Keys: [][]byte{[]byte("a/split-retained")}, Value: []byte("before split")}
	tier1Apply(f.ctx, space, &job)
	if job.Outcome != "ack" {
		t.Fatalf("cannot write split precondition: %+v", job)
	}
	old := f.stores[1].node.localReplica(2).shardState.Target()
	pivot := mvcc.PhysicalPosition("default", []byte("a/"))
	id := qualificationChangeID(old.ClusterIncarnation, 33)
	f.topology(&cluster.SubmitTopologyChangeRequest{Id: id,
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{Target: old, PhysicalSplitKey: pivot}}})
	leader := f.leader(1)
	child := leader.node.catalog.Lookup(mvcc.PhysicalPosition("default", job.Keys[0]))
	if child.GetTarget().GetShardId() == old.ShardId || !bytes.Equal(child.GetRange().GetStart(), pivot) {
		t.Fatalf("split did not establish a new owner: %v", child)
	}
	record, err := space.Get(f.ctx, &pb.GetRequest{Key: job.Keys[0]})
	if err != nil || !proto.Equal(record.GetRecord(), &pb.Record{Key: job.Keys[0], Value: job.Value, Revision: job.Revision}) {
		t.Fatalf("SDK did not recover exact data after the split: %v, %v", record, err)
	}
	coordinator := clusterv1connect.NewStoreKVServiceClient(f.client(f.stores[1], f.writer), f.stores[1].origin)
	oldRead, err := coordinator.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{Target: old, Request: &pb.GetRequest{Keyspace: "default", Key: job.Keys[0]}}))
	if oldRead != nil || err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stale target served data or timed out rather than rejecting: %v, %v", oldRead, err)
	}
	t.Logf("tier1_fault split old=%d child=%d revision_preserved=1", old.ShardId, child.Target.ShardId)
}

func TestTier1SafetyReadSetCrossShardWriteSkewAndPushedResolve(t *testing.T) {
	ensureTestPKI(t)
	var primaryPulls atomic.Int64
	opt := tier1SafetyOptions(tier1Core)
	f := tier1StartWith(t, opt, "", nil, func(_ uint64, next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case clusterv1connect.TransactionServiceGetPrimaryStatusProcedure,
				clusterv1connect.TransactionServiceGetTerminalPrimaryStatusProcedure:
				primaryPulls.Add(1)
			}
			next.ServeHTTP(w, r)
		})
	})
	tier1Must(t, tier1Align(f))
	space := tier1Client(f, opt, nil)

	// Keys "a/doctor" and "d/doctor" live on distinct shards in tier1Core.
	docA := []byte("a/doctor")
	docD := []byte("d/doctor")
	_, err := space.Apply(f.ctx, &pb.ApplyRequest{Mutations: []*pb.Mutation{sdk.PutMutation(docA, []byte("on"))}})
	tier1Must(t, err)
	_, err = space.Apply(f.ctx, &pb.ApplyRequest{Mutations: []*pb.Mutation{sdk.PutMutation(docD, []byte("on"))}})
	tier1Must(t, err)
	initA, err := space.Get(f.ctx, &pb.GetRequest{Key: docA})
	tier1Must(t, err)
	initD, err := space.Get(f.ctx, &pb.GetRequest{Key: docD})
	tier1Must(t, err)

	primaryPulls.Store(0)
	var wg sync.WaitGroup
	var resA, resD *pb.ApplyResponse
	var errA, errD error
	wg.Add(2)
	go func() {
		defer wg.Done()
		rs := sdk.NewReadSet()
		if bErr := rs.ObserveGet(docD, initD); bErr != nil {
			errA = bErr
			return
		}
		resA, errA = space.Apply(f.ctx, rs.ApplyRequest(sdk.PutMutation(docA, []byte("off"))))
	}()
	go func() {
		defer wg.Done()
		rs := sdk.NewReadSet()
		if bErr := rs.ObserveGet(docA, initA); bErr != nil {
			errD = bErr
			return
		}
		resD, errD = space.Apply(f.ctx, rs.ApplyRequest(sdk.PutMutation(docD, []byte("off"))))
	}()
	wg.Wait()

	committedA := errA == nil && resA.GetApplied() != nil
	committedD := errD == nil && resD.GetApplied() != nil
	if committedA && committedD {
		t.Fatal("sdk.ReadSet failed to prevent concurrent cross-shard write skew")
	}

	getA, err := space.Get(f.ctx, &pb.GetRequest{Key: docA})
	tier1Must(t, err)
	getD, err := space.Get(f.ctx, &pb.GetRequest{Key: docD})
	tier1Must(t, err)
	if string(getA.GetRecord().GetValue()) != "on" && string(getD.GetRecord().GetValue()) != "on" {
		t.Fatalf("both doctors off-call: a=%q d=%q", getA.GetRecord().GetValue(), getD.GetRecord().GetValue())
	}

	// Now perform a clean cross-shard 2PC commit via SDK and verify Primary-pushed ResolveLocks
	// clears secondary intents with zero GetPrimaryStatus / GetTerminalPrimaryStatus pull RPCs.
	f.wait("all intents drained before clean 2PC check", func() bool {
		for _, p := range f.stores[1:4] {
			for group := uint64(2); group <= 5; group++ {
				if p.node.localReplica(group).shardState.AppliedIntents() != 0 {
					return false
				}
			}
		}
		return true
	})
	primaryPulls.Store(0)
	cleanRes, err := space.Apply(f.ctx, &pb.ApplyRequest{
		Mutations: []*pb.Mutation{
			sdk.PutMutation([]byte("a/pushed-1"), []byte("v1")),
			sdk.PutMutation([]byte("d/pushed-2"), []byte("v2")),
		},
	})
	tier1Must(t, err)
	if cleanRes.GetApplied() == nil {
		t.Fatalf("clean cross-shard 2PC did not apply: %v", cleanRes)
	}
	f.wait("secondary intents resolved via pushed status", func() bool {
		for _, p := range f.stores[1:4] {
			for group := uint64(2); group <= 5; group++ {
				if p.node.localReplica(group).shardState.AppliedIntents() != 0 {
					return false
				}
			}
		}
		return true
	})
	if pulls := primaryPulls.Load(); pulls != 0 {
		t.Fatalf("clean SDK 2PC issued %d primary status pull RPCs during secondary resolution, want 0", pulls)
	}
}
