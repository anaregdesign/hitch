package kv

import (
	"context"
	"encoding/binary"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

type secondaryTestRouter struct {
	*transactionRouter
	lookup func(context.Context, []byte) (*cluster.ShardRoute, error)
	store  Replica
}

func (r secondaryTestRouter) Lookup(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
	if r.lookup != nil {
		return r.lookup(ctx, key)
	}
	return r.testRouter.Lookup(ctx, key)
}

func (r secondaryTestRouter) Refresh(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
	return r.Lookup(ctx, key)
}

func (r secondaryTestRouter) Replica(*cluster.ShardReplica) (Replica, error) { return r.store, nil }

type secondaryTestStore struct {
	transactionStore
	send func(context.Context, *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error)
}

func (s secondaryTestStore) Prewrite(ctx context.Context, req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
	return s.send(ctx, req)
}

func secondaryApply(keys ...string) *pb.ApplyRequest {
	r := &pb.ApplyRequest{Keyspace: "default"}
	for _, key := range keys {
		r.Checks = append(r.Checks, absent(key))
		r.Mutations = append(r.Mutations, &pb.Mutation{Key: []byte(key), Operation: &pb.Mutation_PutValue{PutValue: []byte("value")}})
	}
	return r
}

func secondaryTestRoutes(splits ...string) []*cluster.ShardRoute {
	var out []*cluster.ShardRoute
	var start []byte
	for i, split := range splits {
		end := physicalPosition("default", []byte(split))
		out = append(out, makeRoute(uint64(i+2), start, end))
		start = end
	}
	return append(out, makeRoute(uint64(len(splits)+2), start, nil))
}

func takeSecondary[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case value := <-ch:
		return value
	case <-timer.C:
		t.Fatal("timed out waiting for a prewrite boundary")
		panic("unreachable")
	}
}

type secondaryReply struct {
	response *pb.ApplyResponse
	err      error
}

func asyncSecondaryApply(ctx context.Context, h *Coordinator, req *pb.ApplyRequest) <-chan secondaryReply {
	result := make(chan secondaryReply, 1)
	go func() {
		reply, err := h.coordinateTwoPhaseApply(ctx, req, false)
		result <- secondaryReply{reply, err}
	}()
	return result
}

func TestSecondaryPrewritePrimaryBarrierAndConcurrencyLimit(t *testing.T) {
	for _, c := range []struct {
		name          string
		limit, active int
		concurrent    bool
	}{
		{"default", 0, 1, false},
		{"limit_one", 1, 1, false},
		{"bounded", 2, 2, true},
		{"all_shards_one_wave", 8, 4, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered, release := make(chan uint64, 4), make(chan struct{})
			req := secondaryApply("l", "d", "a", "h")
			var allocations atomic.Int32
			r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("d", "h", "l")}}
			r.allocate = func() uint64 {
				return [...]uint64{10, 50, 90}[allocations.Add(1)-1]
			}
			store := secondaryTestStore{
				transactionStore: transactionStore{finish: func(f *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
					return committed(f.GetCommit().GetCommitTs()), nil
				}},
				send: func(ctx context.Context, p *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
					id := p.GetTarget().GetShardId()
					if id == 2 {
						if keys := p.GetPrimary().GetParticipantKeys(); !slices.EqualFunc(keys, []string{"a", "d", "h", "l"},
							func(got []byte, want string) bool { return string(got) == want }) {
							t.Errorf("primary manifest = %q", keys)
						}
					} else if p.GetPrimary() != nil {
						t.Errorf("secondary shard %d received primary manifest: %v", id, p.GetPrimary())
					}
					entered <- id
					select {
					case <-release:
						return prepared(map[uint64]uint64{2: 30, 3: 90, 4: 50, 5: 40}[id]), nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				},
			}
			h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
			h.SetParallelSecondaryPrewriteLimit(c.limit)
			result := asyncSecondaryApply(ctx, h, req)
			assertBlocked := func() {
				t.Helper()
				select {
				case id := <-entered:
					t.Fatalf("shard %d exceeded concurrency limit", id)
				case <-time.After(15 * time.Millisecond):
				}
			}
			takeRelease := func() {
				select {
				case release <- struct{}{}:
				case <-time.After(time.Second):
					t.Fatal("no prewrite waiting for release")
				}
			}
			seen := make(map[uint64]bool)
			receiveAny := func() {
				id := takeSecondary(t, entered)
				if seen[id] {
					t.Fatalf("duplicate prewrite for shard %d", id)
				}
				seen[id] = true
			}
			if !c.concurrent {
				if id := takeSecondary(t, entered); id != 2 {
					t.Fatalf("first serial prewrite reached shard %d", id)
				}
				seen[2] = true
				assertBlocked()
				for len(seen) < 4 {
					takeRelease()
					receiveAny()
					assertBlocked()
				}
				takeRelease()
			} else {
				for range c.active {
					receiveAny()
				}
				assertBlocked()
				for len(seen) < 4 {
					takeRelease()
					receiveAny()
				}
				for range c.active {
					takeRelease()
				}
			}
			reply := takeSecondary(t, result)
			if rev := reply.response.GetApplied().GetRevision(); reply.err != nil || len(rev) < 8 ||
				binary.BigEndian.Uint64(rev[len(rev)-8:]) != 90 || allocations.Load() != 3 {
				t.Fatalf("commit did not honor the greatest secondary bound: %v %v (%d allocations)", reply.response, reply.err, allocations.Load())
			}
		})
	}
}

func TestParallelSecondaryPrewriteRegroupsOnlyItsOwnKeys(t *testing.T) {
	for _, scenario := range []string{"primary_split", "secondary_split", "lookup_failure"} {
		t.Run(scenario, func(t *testing.T) {
			old := secondaryTestRoutes("d", "h", "l")
			newRoutes := secondaryTestRoutes("d", "f", "h", "l")
			splitKey, splitShard := "d", uint64(3)
			keys := []string{"l", "h", "f", "d", "a"}
			if scenario == "primary_split" {
				newRoutes = secondaryTestRoutes("b", "d", "h", "l")
				splitKey, splitShard = "a", 2
				keys = []string{"l", "h", "d", "b", "a"}
			}
			newRoutes[splitShard-2].Target.RangeEpoch++
			var didSplit atomic.Bool
			var lookupFailures atomic.Int32
			r := &transactionRouter{testRouter: testRouter{shardRoutes: old}}
			var alloc atomic.Uint64
			r.allocate = func() uint64 { return alloc.Add(10) }
			var mu sync.Mutex
			preparedKeys := make(map[string]int)
			store := secondaryTestStore{transactionStore: transactionStore{finish: func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				return committed(req.GetCommit().GetCommitTs()), nil
			}}, send: func(_ context.Context, req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				if req.Primary != nil {
					want := slices.Clone(keys)
					slices.Sort(want)
					if !slices.EqualFunc(req.Primary.ParticipantKeys, want, func(a []byte, b string) bool { return string(a) == b }) {
						t.Errorf("incomplete primary manifest: %q", req.Primary.ParticipantKeys)
					}
				}
				if scenario != "lookup_failure" && string(req.WriteSet.Mutations[0].Key) == splitKey && didSplit.CompareAndSwap(false, true) {
					return nil, &Failure{Code: CodeFailedPrecondition, StoreReplied: true, Cause: context.Canceled,
						Routing: &cluster.RoutingFailure{Reason: cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET}}
				}
				mu.Lock()
				defer mu.Unlock()
				for i, item := range req.WriteSet.Mutations {
					key := string(item.Key)
					preparedKeys[key]++
					if !validTransactionRoute(routeByTarget(t, req.Target, old, newRoutes),
						physicalPosition("default", item.Key), req.Transaction) || req.WriteSet.Checks[i].RequestIndex != uint32(slices.Index(keys, key)) {
						t.Errorf("prewrite escaped its range or check index changed: %v", req)
					}
				}
				return prepared(11), nil
			}}
			h := New(secondaryTestRouter{transactionRouter: r, store: store, lookup: func(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
				_, logicalKey, ok := SplitPhysicalPosition(key)
				if scenario == "lookup_failure" && ok && string(logicalKey) == "h" && lookupFailures.Add(1) <= 2 {
					return nil, status(CodeUnavailable, "planning route temporarily absent")
				}
				if didSplit.Load() {
					return (testRouter{shardRoutes: newRoutes}).Lookup(ctx, key)
				}
				return r.testRouter.Lookup(ctx, key)
			}}, "coordinator")
			h.SetParallelSecondaryPrewriteLimit(8)
			reply, err := h.coordinateTwoPhaseApply(t.Context(), secondaryApply(keys...), false)
			if err != nil || reply.GetApplied() == nil || len(preparedKeys) != len(keys) || alloc.Load() != 20 {
				t.Fatalf("uncovered keys or wrong outcome: %v %v %v", preparedKeys, reply, err)
			}
			for _, key := range keys {
				if preparedKeys[key] != 1 {
					t.Fatalf("key %q prepared %d times", key, preparedKeys[key])
				}
			}
		})
	}
}

func routeByTarget(t *testing.T, target *cluster.ShardTarget, layouts ...[]*cluster.ShardRoute) *cluster.ShardRoute {
	t.Helper()
	for _, routes := range layouts {
		for _, r := range routes {
			if r.Target == target {
				return r
			}
		}
	}
	t.Errorf("unknown test target %v", target)
	return nil
}

func TestParallelSecondaryPrewriteJoinsCanceledSiblingBeforeRollback(t *testing.T) {
	for _, kind := range []string{"condition", "conflict"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			success, waiting, canceled, released, rollback := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(released) })
			defer unblock()
			var alloc atomic.Int32
			r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("d", "h", "l")}}
			r.allocate = func() uint64 { return uint64(alloc.Add(1)) }
			conflict := &Failure{Code: CodeAborted, Reason: pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT,
				StoreReplied: true, Cause: context.DeadlineExceeded}
			store := secondaryTestStore{transactionStore: transactionStore{finish: func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				if req.GetRollback() == nil {
					t.Errorf("rollback was not ordered: %v", req)
				}
				close(rollback)
				return rolledBack(), nil
			}}, send: func(ctx context.Context, req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				switch req.Target.ShardId {
				case 2:
					return prepared(20), nil
				case 3:
					close(success)
					return prepared(40), nil
				case 4:
					close(waiting)
					<-ctx.Done()
					close(canceled)
					<-released
					return nil, ctx.Err()
				default:
					<-success
					<-waiting
					if kind == "conflict" {
						return nil, conflict
					}
					return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_ConditionFailed{
						ConditionFailed: &pb.ConditionFailed{CheckIndex: 1}}}, nil
				}
			}}
			h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
			h.SetParallelSecondaryPrewriteLimit(8)
			result := asyncSecondaryApply(ctx, h, secondaryApply("h", "l", "a", "d"))
			takeSecondary(t, canceled)
			select {
			case <-rollback:
				t.Fatal("rollback overtook a dispatched secondary")
			case <-time.After(15 * time.Millisecond):
			}
			unblock()
			got := takeSecondary(t, result)
			takeSecondary(t, rollback)
			if alloc.Load() != 1 {
				t.Fatalf("timestamp allocated after failed prewrite: %d calls", alloc.Load())
			}
			if kind == "condition" {
				if failure := got.response.GetConditionFailed(); got.err != nil || failure == nil || failure.CheckIndex != 1 {
					t.Fatalf("condition hidden by cancellation: %v %v", got.response, got.err)
				}
			} else if got.err != conflict {
				t.Fatalf("conflict hidden by cancellation: %v", got.err)
			}
		})
	}
}

type resolvingSecondaryTestStore struct {
	secondaryTestStore
	resolve func(context.Context, *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error)
}

func (s resolvingSecondaryTestStore) ResolveLocks(ctx context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
	return s.resolve(ctx, req)
}

func TestConcurrentWavePrimaryFailureJoinsSecondariesAndResolves(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	secondaryPrepared, secondaryWaiting, secondaryCanceled, released, rollback := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(released) })
	defer unblock()
	var alloc atomic.Int32
	r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("d", "h")}}
	r.allocate = func() uint64 { return uint64(alloc.Add(1)) }
	conflict := &Failure{Code: CodeAborted, Reason: pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT,
		StoreReplied: true, Cause: context.DeadlineExceeded}
	var resolvedMu sync.Mutex
	var resolvedShards []uint64
	store := resolvingSecondaryTestStore{
		secondaryTestStore: secondaryTestStore{
			transactionStore: transactionStore{finish: func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				if req.GetRollback() == nil {
					t.Errorf("rollback was not ordered: %v", req)
				}
				close(rollback)
				return rolledBack(), nil
			}},
			send: func(ctx context.Context, req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				switch req.Target.ShardId {
				case 2:
					<-secondaryPrepared
					<-secondaryWaiting
					return nil, conflict
				case 3:
					close(secondaryPrepared)
					return prepared(25), nil
				default:
					close(secondaryWaiting)
					<-ctx.Done()
					close(secondaryCanceled)
					<-released
					return nil, ctx.Err()
				}
			},
		},
		resolve: func(_ context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
			resolvedMu.Lock()
			resolvedShards = append(resolvedShards, req.GetTarget().GetShardId())
			resolvedMu.Unlock()
			return &cluster.ResolveLocksResponse{}, nil
		},
	}
	h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
	h.SetParallelSecondaryPrewriteLimit(8)
	result := asyncSecondaryApply(ctx, h, secondaryApply("a", "d", "h"))
	takeSecondary(t, secondaryCanceled)
	select {
	case <-rollback:
		t.Fatal("rollback overtook an in-flight secondary when primary failed")
	case <-time.After(15 * time.Millisecond):
	}
	unblock()
	got := takeSecondary(t, result)
	takeSecondary(t, rollback)
	if got.err != conflict {
		t.Fatalf("expected primary conflict error, got %v", got.err)
	}
	resolvedMu.Lock()
	slices.Sort(resolvedShards)
	gotResolved := slices.Clone(resolvedShards)
	resolvedMu.Unlock()
	if !slices.Equal(gotResolved, []uint64{3, 4}) {
		t.Fatalf("expected prompt secondary lock cleanup on shards [3 4], got %v", gotResolved)
	}
}

func TestConcurrentWaveConditionFailedResolvesCheckOnlySecondaries(t *testing.T) {
	var alloc atomic.Int32
	r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("d", "h")}}
	r.allocate = func() uint64 { return uint64(alloc.Add(1)) }
	secondaryPrepared := make(chan struct{})
	var resolvedMu sync.Mutex
	var resolvedKeys []string
	store := resolvingSecondaryTestStore{
		secondaryTestStore: secondaryTestStore{
			transactionStore: transactionStore{finish: func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				if req.GetRollback() == nil {
					t.Errorf("rollback was not ordered: %v", req)
				}
				return rolledBack(), nil
			}},
			send: func(_ context.Context, req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				if req.Target.ShardId == 2 {
					<-secondaryPrepared
					return &cluster.PrewriteResponse{
						Result: &cluster.PrewriteResponse_ConditionFailed{
							ConditionFailed: &pb.ConditionFailed{CheckIndex: 0},
						},
					}, nil
				}
				close(secondaryPrepared)
				return prepared(25), nil
			},
		},
		resolve: func(_ context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
			resolvedMu.Lock()
			for _, entry := range req.GetEntries() {
				if entry.GetPushedPrimaryStatus().GetRolledBack() == nil {
					t.Errorf("expected pushed RolledBack status on secondary cleanup, got %v", entry)
				}
				for _, k := range entry.GetKeys() {
					resolvedKeys = append(resolvedKeys, string(k))
				}
			}
			resolvedMu.Unlock()
			return &cluster.ResolveLocksResponse{}, nil
		},
	}
	h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
	h.SetParallelSecondaryPrewriteLimit(8)
	resp, err := h.Apply(t.Context(), &pb.ApplyRequest{
		Keyspace:  "default",
		Checks:    []*pb.Check{absent("a"), absent("e")},
		Mutations: []*pb.Mutation{{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("v")}}},
	})
	if err != nil || resp.GetConditionFailed() == nil || resp.GetConditionFailed().GetCheckIndex() != 0 {
		t.Fatalf("expected ConditionFailed(0), got resp=%v err=%v", resp, err)
	}
	resolvedMu.Lock()
	gotKeys := slices.Clone(resolvedKeys)
	resolvedMu.Unlock()
	if !slices.Equal(gotKeys, []string{"e"}) {
		t.Fatalf("expected check-only secondary key [e] to be resolved on rollback, got %v", gotKeys)
	}
}

type causalTestRouter struct {
	secondaryTestRouter
	afterCalls atomic.Int32
	minAfter   atomic.Uint64
}

func (r *causalTestRouter) AllocateTimestampAfter(_ context.Context, _ []byte, minAfterTs uint64) (uint64, error) {
	r.afterCalls.Add(1)
	r.minAfter.Store(minAfterTs)
	return minAfterTs + 1, nil
}

func TestCommitUsesSingleStepCausalTimestampAndPushesCoalescedSecondaryResolves(t *testing.T) {
	base := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("d", "h")}}
	var startAlloc atomic.Uint64
	base.allocate = func() uint64 { return startAlloc.Add(1) }

	firstResolveEntered := make(chan struct{})
	releaseFirstResolve := make(chan struct{})
	var resolveCalls atomic.Int32
	var resolvedMu sync.Mutex
	var batches [][]*cluster.ResolveLocksEntry

	store := resolvingSecondaryTestStore{
		secondaryTestStore: secondaryTestStore{
			transactionStore: transactionStore{finish: func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				return committed(req.GetCommit().GetCommitTs()), nil
			}},
			send: func(_ context.Context, req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				if req.Target.ShardId == 3 {
					return prepared(90), nil
				}
				return prepared(req.Transaction.StartTs + 5), nil
			},
		},
		resolve: func(_ context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
			if req.Target.ShardId == 3 && resolveCalls.Add(1) == 1 {
				close(firstResolveEntered)
				<-releaseFirstResolve
			}
			resolvedMu.Lock()
			batches = append(batches, slices.Clone(req.GetEntries()))
			resolvedMu.Unlock()
			return &cluster.ResolveLocksResponse{}, nil
		},
	}

	router := &causalTestRouter{secondaryTestRouter: secondaryTestRouter{transactionRouter: base, store: store}}
	h := New(router, "coordinator")
	h.SetParallelSecondaryPrewriteLimit(8)

	// Transaction 1: start_ts = 1, secondary minCommitTs = 90 -> single-step AllocateTimestampAfter(minAfterTs=89) -> commit_ts = 90.
	resp, err := h.Apply(t.Context(), &pb.ApplyRequest{
		Keyspace: "default",
		Mutations: []*pb.Mutation{
			{Key: []byte("a1"), Operation: &pb.Mutation_PutValue{PutValue: []byte("v1")}},
			{Key: []byte("e1"), Operation: &pb.Mutation_PutValue{PutValue: []byte("v1")}},
		},
	})
	if err != nil || resp.GetApplied() == nil {
		t.Fatalf("first Apply = (%v, %v), want Applied", resp, err)
	}
	if router.afterCalls.Load() != 1 || router.minAfter.Load() != 89 {
		t.Fatalf("causal AllocateTimestampAfter calls=%d minAfter=%d, want 1 and 89", router.afterCalls.Load(), router.minAfter.Load())
	}
	<-firstResolveEntered

	// While shard 3's first ResolveLocks RPC is in flight, commit two more 2PC transactions touching shard 3.
	for _, suffix := range []string{"2", "3"} {
		r, applyErr := h.Apply(t.Context(), &pb.ApplyRequest{
			Keyspace: "default",
			Mutations: []*pb.Mutation{
				{Key: []byte("a" + suffix), Operation: &pb.Mutation_PutValue{PutValue: []byte("v")}},
				{Key: []byte("e" + suffix), Operation: &pb.Mutation_PutValue{PutValue: []byte("v")}},
			},
		})
		if applyErr != nil || r.GetApplied() == nil {
			t.Fatalf("Apply(%s) = (%v, %v), want Applied", suffix, r, applyErr)
		}
	}

	close(releaseFirstResolve)
	h.Close()

	if got := resolveCalls.Load(); got != 2 {
		t.Fatalf("shard 3 ResolveLocks RPC count = %d, want 2 (1 initial + 1 coalesced batch of 2)", got)
	}
	resolvedMu.Lock()
	defer resolvedMu.Unlock()
	if len(batches) != 2 || len(batches[0]) != 1 || len(batches[1]) != 2 {
		t.Fatalf("pushed ResolveLocks batch sizes = %d/%v, want [1, 2]", len(batches), batches)
	}
	for _, group := range batches {
		for _, entry := range group {
			if entry.GetPushedPrimaryStatus().GetCommitted().GetCommitTs() != 90 {
				t.Fatalf("entry missing pushed Committed(90) status: %v", entry)
			}
		}
	}
}



