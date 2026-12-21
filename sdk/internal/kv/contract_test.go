package kv

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

type scanStore struct {
	Replica
	scan func(*cluster.ScanRequest) *cluster.ScanResponse
}

func (s scanStore) Scan(_ context.Context, request *cluster.ScanRequest) (*cluster.ScanResponse, error) {
	return s.scan(request), nil
}

type testRouter struct {
	routes
	shardRoutes []*cluster.ShardRoute
	store       Replica
}

func (r testRouter) Lookup(_ context.Context, key []byte) (*cluster.ShardRoute, error) {
	for _, route := range r.shardRoutes {
		if contains(route.Range, key) {
			return route, nil
		}
	}
	return nil, status(CodeUnavailable, "no fixture shard")
}

func (r testRouter) Refresh(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
	return r.Lookup(ctx, key)
}

func (r testRouter) Replica(*cluster.ShardReplica) (Replica, error) {
	return r.store, nil
}

func (testRouter) ObserveLeaderHint(*cluster.ShardRoute, uint64) {}

func makeRoute(id uint64, start, end []byte) *cluster.ShardRoute {
	return &cluster.ShardRoute{
		Target:          &cluster.ShardTarget{ShardId: id, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("incarnation")},
		Range:           &cluster.PhysicalKeyRange{Start: start, End: end},
		Replicas:        []*cluster.ShardReplica{{ReplicaId: 1, Store: &cluster.StoreEndpoint{StoreId: 1, Origin: "https://store:8443"}}},
		LeaderReplicaId: 1,
	}
}

func TestScanResumesAfterSplitAcrossEmptyLeftShard(t *testing.T) {
	before := makeRoute(2, nil, nil)
	initial := &Coordinator{routes: testRouter{shardRoutes: []*cluster.ShardRoute{before}, store: scanStore{scan: func(_ *cluster.ScanRequest) *cluster.ScanResponse {
		return &cluster.ScanResponse{Records: []*pb.Record{{Key: []byte("a")}}, HasMore: true, PhysicalAfterKey: physicalPosition("default", []byte("a"))}
	}}}}
	first, err := initial.Scan(t.Context(), &pb.ScanRequest{Keyspace: "default", Limit: 1})
	if err != nil || len(first.NextPageToken) == 0 {
		t.Fatalf("first page = %v, %v", first, err)
	}
	boundary := physicalPosition("default", []byte("m"))
	left, right := makeRoute(2, nil, boundary), makeRoute(3, boundary, nil)
	left.Target.RangeEpoch++
	fresh := &Coordinator{routes: testRouter{shardRoutes: []*cluster.ShardRoute{left, right}, store: scanStore{scan: func(req *cluster.ScanRequest) *cluster.ScanResponse {
		if req.Target.ShardId == 2 {
			if !bytes.Equal(req.PhysicalAfterKey, physicalPosition("default", []byte("a"))) {
				t.Errorf("exclusive resume was %x", req.PhysicalAfterKey)
			}
			return new(cluster.ScanResponse)
		}
		if req.PhysicalAfterKey != nil || !bytes.Equal(req.PhysicalRange.Start, boundary) {
			t.Errorf("boundary resume was not inclusive: %v", req)
		}
		return &cluster.ScanResponse{Records: []*pb.Record{{Key: []byte("m")}}}
	}}}}
	empty, err := fresh.Scan(t.Context(), &pb.ScanRequest{Keyspace: "default", PageToken: first.NextPageToken})
	if err != nil || len(empty.Records) != 0 || len(empty.NextPageToken) == 0 {
		t.Fatalf("empty left page = %v, %v", empty, err)
	}
	last, err := fresh.Scan(t.Context(), &pb.ScanRequest{Keyspace: "default", PageToken: empty.NextPageToken})
	if err != nil || len(last.Records) != 1 || string(last.Records[0].Key) != "m" || len(last.NextPageToken) != 0 {
		t.Fatalf("last page = %v, %v", last, err)
	}
	for _, wrong := range []*pb.ScanRequest{
		{Keyspace: "secondary", PageToken: empty.NextPageToken},
		{Keyspace: "default", Range: &pb.KeyRange{Start: []byte("b")}, PageToken: empty.NextPageToken},
	} {
		_, err := fresh.Scan(t.Context(), wrong)
		if failure := failureOf(err); failure == nil || failure.Reason != pb.ErrorReason_ERROR_REASON_INVALID_CURSOR {
			t.Fatalf("bad cursor returned %v", err)
		}
	}
	right.Target.ClusterIncarnation = []byte("restored")
	_, err = fresh.Scan(t.Context(), &pb.ScanRequest{Keyspace: "default", PageToken: empty.NextPageToken})
	if failure := failureOf(err); failure == nil || failure.Reason != pb.ErrorReason_ERROR_REASON_INVALID_CURSOR {
		t.Fatalf("pre-restore cursor returned %v", err)
	}
}

func TestScanBudgetsCompleteResponse(t *testing.T) {
	route := makeRoute(2, nil, nil)
	start, end := physicalPosition("default", nil), keyspaceEnd("default")
	rangeWithin := &cluster.PhysicalKeyRange{Start: start, End: end}
	data := &cluster.ScanResponse{}
	for i := range 8 {
		data.Records = append(data.Records, &pb.Record{Key: []byte{byte(i)}, Value: make([]byte, maxValueBytes)})
	}
	page, err := scanPage("default", start, end, scanCursor{position: start}, route, rangeWithin, data)
	if err != nil || len(page.Records) != 7 || proto.Size(page) > MaxMessageBytes {
		t.Fatalf("oversized supplied page was not truncated safely: %v", err)
	}
	next, err := parseScanCursor(page.NextPageToken, "default", start, end)
	if err != nil || !next.exclusive || !bytes.Equal(next.position, physicalPosition("default", page.Records[len(page.Records)-1].Key)) {
		t.Fatalf("cursor did not preserve the last delivered position: %+v, %v", next, err)
	}
}

func TestMultiShardApplyPreservesOriginalCheckIndexes(t *testing.T) {
	route := makeRoute(2, nil, physicalPosition("default", []byte("m")))
	input := &pb.ApplyRequest{
		Keyspace: "default",
		Checks: []*pb.Check{
			{Key: []byte("p"), Condition: &pb.Check_Existence{Existence: pb.Existence_EXISTENCE_ABSENT}},
			{Key: []byte("a"), Condition: &pb.Check_Existence{Existence: pb.Existence_EXISTENCE_PRESENT}},
		},
		Mutations: []*pb.Mutation{{Key: []byte("b"), Operation: &pb.Mutation_PutValue{}}},
	}
	h := &Coordinator{routes: testRouter{shardRoutes: []*cluster.ShardRoute{route}}, applyTwoPhase: func(_ context.Context, received *pb.ApplyRequest, _ bool) (*pb.ApplyResponse, error) {
		if !proto.Equal(received, input) {
			t.Fatalf("request changed during routing: %v", received)
		}
		return &pb.ApplyResponse{Result: &pb.ApplyResponse_ConditionFailed{ConditionFailed: &pb.ConditionFailed{CheckIndex: 0}}}, nil
	}}
	result, err := h.Apply(t.Context(), input)
	if err != nil || result.GetConditionFailed() == nil {
		t.Fatalf("coordinator result = %v, %v", result, err)
	}
}

type restoredRouter struct {
	testRouter
	restored *cluster.ShardRoute
}

func (r restoredRouter) Refresh(context.Context, []byte) (*cluster.ShardRoute, error) {
	return r.restored, nil
}

type applyStore struct {
	Replica
	apply func(*cluster.ApplyRequest) error
}

func (s applyStore) Apply(_ context.Context, request *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
	if err := s.apply(request); err != nil {
		return nil, err
	}
	return &cluster.ApplyResponse{
		Result: &cluster.ApplyResponse_Response{Response: &pb.ApplyResponse{
			Result: &pb.ApplyResponse_Applied{Applied: &pb.Applied{}},
		}},
	}, nil
}

func TestApplyRefreshesAndGeneratesNewAttemptWhenStoreRejectsStaleIncarnation(t *testing.T) {
	old := makeRoute(2, nil, nil)
	fresh := makeRoute(2, nil, nil)
	fresh.Target.ClusterIncarnation = []byte("restored")
	var dispatches int
	var staleAttempt []byte
	h := &Coordinator{coordinatorID: "gateway", routes: &restoredRouter{
		restored: fresh, testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{old}, store: applyStore{apply: func(req *cluster.ApplyRequest) error {
			dispatches++
			if !bytes.Equal(req.Target.ClusterIncarnation, fresh.Target.ClusterIncarnation) {
				staleAttempt = bytes.Clone(req.Transaction.AttemptId)
				return &Failure{Code: CodeFailedPrecondition, StoreReplied: true, Cause: errors.New("different cluster incarnation")}
			}
			if !bytes.Equal(req.Transaction.ClusterIncarnation, fresh.Target.ClusterIncarnation) {
				t.Fatal("Apply dispatched with a stale transaction incarnation")
			}
			if len(req.Transaction.AttemptId) != 16 || bytes.Equal(req.Transaction.AttemptId, staleAttempt) {
				t.Fatalf("Apply reused stale attempt ID across incarnation refresh: %x", req.Transaction.AttemptId)
			}
			return nil
		}}},
	}}
	reply, err := h.Apply(t.Context(), &pb.ApplyRequest{
		Keyspace: "default", Mutations: []*pb.Mutation{{Key: []byte("x"), Operation: &pb.Mutation_PutValue{}}},
	})
	if err != nil || reply.GetApplied() == nil || dispatches != 2 {
		t.Fatalf("first Apply after restore = %v, %v, dispatches %d", reply, err, dispatches)
	}
}

type onePhaseFixtureRouter struct {
	testRouter
	status func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error)
	finish func(*cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error)
}

func (r onePhaseFixtureRouter) Replica(*cluster.ShardReplica) (Replica, error) {
	return transactionStore{Replica: r.store, status: r.status, finish: r.finish}, nil
}

func TestOnePhaseTimeoutReconcilesExactAttemptIdentity(t *testing.T) {
	for _, unknownThenRetry := range []bool{false, true} {
		name := "reconcile committed receipt"
		if unknownThenRetry {
			name = "coordinator rollback then fresh attempt"
		}
		t.Run(name, func(t *testing.T) {
			var dispatches, lookups, rollbacks int
			var firstAttempt, secondAttempt *cluster.TxnRef
			r := onePhaseFixtureRouter{
				testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{makeRoute(2, nil, nil)}, store: applyStore{apply: func(req *cluster.ApplyRequest) error {
					dispatches++
					if len(req.Transaction.AttemptId) != 16 || req.Transaction.StartTs != 0 || req.MinAfterTs != 0 {
						t.Fatalf("unexpected 1PC Apply request: %v", req)
					}
					if dispatches == 1 {
						firstAttempt = proto.CloneOf(req.Transaction)
						return context.DeadlineExceeded
					}
					secondAttempt = proto.CloneOf(req.Transaction)
					if bytes.Equal(secondAttempt.AttemptId, firstAttempt.AttemptId) {
						t.Fatalf("retried 1PC reused rolled-back attempt ID %x", secondAttempt.AttemptId)
					}
					return nil
				}}},
				status: func(req *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
					lookups++
					if !proto.Equal(req.Transaction, firstAttempt) {
						t.Fatalf("reconciliation used a different transaction: %v, want %v", req.Transaction, firstAttempt)
					}
					if unknownThenRetry {
						return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Unknown{Unknown: new(cluster.Unknown)}}, nil
					}
					decision := committed(42)
					decision.OnePhaseResult = &pb.ApplyResponse{Result: &pb.ApplyResponse_Applied{Applied: new(pb.Applied)}}
					return decision, nil
				},
				finish: func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
					rollbacks++
					if !proto.Equal(req.Transaction, firstAttempt) || req.GetRollback().GetMode() != cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR {
						t.Fatalf("unexpected 1PC coordinator rollback: %v", req)
					}
					return rolledBack(), nil
				},
			}
			h := &Coordinator{routes: r, coordinatorID: "gateway"}
			response, err := h.Apply(t.Context(), &pb.ApplyRequest{
				Keyspace: "default", Mutations: []*pb.Mutation{{Key: []byte("x"), Operation: &pb.Mutation_PutValue{}}},
			})
			if err != nil || response.GetApplied() == nil {
				t.Fatalf("Apply returned %v, %v", response, err)
			}
			if !unknownThenRetry && (dispatches != 1 || lookups != 1 || rollbacks != 0) {
				t.Fatalf("reconciled committed receipt mismatch: dispatches=%d lookups=%d rollbacks=%d", dispatches, lookups, rollbacks)
			}
			if unknownThenRetry && (dispatches != 2 || lookups != 1 || rollbacks != 1) {
				t.Fatalf("rollback-and-retry mismatch: dispatches=%d lookups=%d rollbacks=%d", dispatches, lookups, rollbacks)
			}
		})
	}
}

func TestApplySurfacesEffectFreeBusyFromShardStore(t *testing.T) {
	var attempts int
	r := onePhaseFixtureRouter{
		testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{makeRoute(2, nil, nil)}, store: applyStore{apply: func(*cluster.ApplyRequest) error {
			attempts++
			return &Failure{Code: CodeResourceExhausted, StoreReplied: true, Cause: errors.New("busy")}
		}}},
		status: func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
			t.Fatal("effect-free busy response triggered primary status reconciliation")
			return nil, nil
		},
	}
	h := &Coordinator{routes: r, coordinatorID: "direct"}
	_, err := h.Apply(t.Context(), &pb.ApplyRequest{
		Keyspace: "default", Mutations: []*pb.Mutation{{Key: []byte("x"), Operation: &pb.Mutation_PutValue{}}},
	})
	var failure *Failure
	if !errors.As(err, &failure) || failure.Code != CodeResourceExhausted || attempts != 1 {
		t.Fatalf("Apply returned %v after %d attempts, want immediate CodeResourceExhausted", err, attempts)
	}
}

type dynamicSplitRouter struct {
	routes
	mu      sync.Mutex
	split   bool
	initial []*cluster.ShardRoute
	after   []*cluster.ShardRoute
	store   Replica
}

func (r *dynamicSplitRouter) Lookup(_ context.Context, key []byte) (*cluster.ShardRoute, error) {
	r.mu.Lock()
	list := r.initial
	if r.split {
		list = r.after
	}
	r.mu.Unlock()
	for _, route := range list {
		if contains(route.Range, key) {
			return route, nil
		}
	}
	return nil, status(CodeUnavailable, "no fixture shard")
}

func (r *dynamicSplitRouter) Refresh(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
	return r.Lookup(ctx, key)
}

func (r *dynamicSplitRouter) Replica(*cluster.ShardReplica) (Replica, error) {
	return r.store, nil
}

func (*dynamicSplitRouter) ObserveLeaderHint(*cluster.ShardRoute, uint64) {}
func (*dynamicSplitRouter) ObserveRouteHint(*cluster.ShardRoute)          {}

func TestApplySingleShardAndPartitionedMutationsAvoidTwoPhase(t *testing.T) {
	split := physicalPosition("default", []byte("m"))
	left := makeRoute(2, nil, split)
	right := makeRoute(3, split, nil)

	var mu sync.Mutex
	var appliedBatches []*cluster.ApplyRequest
	h := &Coordinator{
		coordinatorID: "direct",
		routes: testRouter{shardRoutes: []*cluster.ShardRoute{left, right}, store: applyStore{apply: func(req *cluster.ApplyRequest) error {
			mu.Lock()
			appliedBatches = append(appliedBatches, proto.CloneOf(req))
			mu.Unlock()
			return nil
		}}},
		applyTwoPhase: func(context.Context, *pb.ApplyRequest, bool) (*pb.ApplyResponse, error) {
			t.Fatal("batch helper unexpectedly invoked 2PC")
			return nil, nil
		},
	}

	_, err := h.ApplySingleShard(t.Context(), &pb.ApplyRequest{
		Keyspace: "default",
		Mutations: []*pb.Mutation{
			{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("1")}},
			{Key: []byte("z"), Operation: &pb.Mutation_PutValue{PutValue: []byte("2")}},
		},
	})
	if failure := failureOf(err); failure == nil || failure.Code != CodeFailedPrecondition || failure.Reason != pb.ErrorReason_ERROR_REASON_CROSS_SHARD {
		t.Fatalf("cross-shard ApplySingleShard error = %v, want ERROR_REASON_CROSS_SHARD", err)
	}
	if len(appliedBatches) != 0 {
		t.Fatalf("cross-shard ApplySingleShard dispatched %d Store calls", len(appliedBatches))
	}

	var bulk []*pb.Mutation
	for i := range 150 {
		bulk = append(bulk,
			&pb.Mutation{Key: []byte{'z', byte(i)}, Operation: &pb.Mutation_PutValue{PutValue: []byte("r")}},
			&pb.Mutation{Key: []byte{'a', byte(i)}, Operation: &pb.Mutation_Delete{Delete: new(pb.Delete)}},
		)
	}
	results, err := h.ApplyMutations(t.Context(), "default", bulk)
	if err != nil {
		t.Fatalf("ApplyMutations: %v", err)
	}
	// 150 keys on left shard (128 + 22) + 150 keys on right shard (128 + 22) = 4 1PC batches.
	if len(results) != 4 {
		t.Fatalf("partitioned batch count = %d, want 4", len(results))
	}
	totalMutations := 0
	for i, batch := range results {
		if batch.Err != nil || batch.Applied == nil || len(batch.Mutations) == 0 || len(batch.Mutations) > maxOperations {
			t.Fatalf("batch %d invalid: len=%d err=%v applied=%v", i, len(batch.Mutations), batch.Err, batch.Applied)
		}
		totalMutations += len(batch.Mutations)
	}
	if totalMutations != 300 {
		t.Fatalf("total committed mutations = %d, want 300", totalMutations)
	}

	// Verify mid-flight shard split re-partitions without triggering 2PC.
	parent := makeRoute(2, nil, nil)
	childLeft := makeRoute(2, nil, split)
	childLeft.Target.RangeEpoch = 2
	childRight := makeRoute(4, split, nil)
	childRight.Target.RangeEpoch = 2
	var splitRouter *dynamicSplitRouter
	var committedAfterSplit int
	splitRouter = &dynamicSplitRouter{
		initial: []*cluster.ShardRoute{parent},
		after:   []*cluster.ShardRoute{childLeft, childRight},
		store: applyStore{apply: func(req *cluster.ApplyRequest) error {
			if req.Target.RangeEpoch == 1 {
				splitRouter.mu.Lock()
				splitRouter.split = true
				splitRouter.mu.Unlock()
				return &Failure{
					Code:         CodeFailedPrecondition,
					StoreReplied: true,
					Routing:      &cluster.RoutingFailure{Reason: cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET},
					Cause:        errors.New("stale target"),
				}
			}
			mu.Lock()
			committedAfterSplit += len(req.Request.Mutations)
			mu.Unlock()
			return nil
		}},
	}
	splitCoord := &Coordinator{
		coordinatorID: "direct",
		routes:        splitRouter,
		applyTwoPhase: func(context.Context, *pb.ApplyRequest, bool) (*pb.ApplyResponse, error) {
			t.Fatal("mid-split ApplyMutations unexpectedly invoked 2PC")
			return nil, nil
		},
	}
	splitResults, err := splitCoord.ApplyMutations(t.Context(), "default", []*pb.Mutation{
		{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("left")}},
		{Key: []byte("z"), Operation: &pb.Mutation_PutValue{PutValue: []byte("right")}},
	})
	if err != nil || len(splitResults) != 2 || committedAfterSplit != 2 {
		t.Fatalf("mid-split ApplyMutations = len(%d), committed=%d, err=%v", len(splitResults), committedAfterSplit, err)
	}
}

func TestGuardedScanAtFirstLogicalKey(t *testing.T) {
	for _, split := range []byte{0, 1} {
		boundary := physicalPosition("app", []byte{split})
		h := &Coordinator{routes: testRouter{
			shardRoutes: []*cluster.ShardRoute{makeRoute(2, nil, boundary), makeRoute(3, boundary, nil)},
			store: scanStore{scan: func(q *cluster.ScanRequest) *cluster.ScanResponse {
				return &cluster.ScanResponse{ReadView: bytes.Repeat([]byte{byte(q.Target.ShardId)}, 32)}
			}},
		}}
		// Each empty shard that can hold a record needs a distinct, routable guard.
		want := []*pb.Check{{Key: []byte{split}, ReadView: bytes.Repeat([]byte{3}, 32)}}
		if split != 0 {
			want = append([]*pb.Check{{Key: []byte{0}, ReadView: bytes.Repeat([]byte{2}, 32)}}, want...)
		}
		for _, bounds := range []*pb.KeyRange{nil, {}, {Start: []byte{0}}} {
			rows, guards, err := GuardedScan(t.Context(), "app", bounds, h.Scan)
			if err != nil || len(rows) != 0 || len(guards) != len(want) {
				t.Fatalf("split %02x, bounds %v: records %v, guards %v, error %v", split, bounds, rows, guards, err)
			}
			for i, check := range guards {
				if !proto.Equal(check, want[i]) {
					t.Fatalf("split %02x, guard %d = %v, want %v", split, i, check, want[i])
				}
			}
		}
	}
}

func TestGuardedScanBeforeFirstKey(t *testing.T) {
	bounds := &pb.KeyRange{End: []byte{0}}
	scan := func(context.Context, *pb.ScanRequest) (*pb.ScanResponse, error) {
		return &pb.ScanResponse{ReadView: make([]byte, 32)}, nil
	}
	rows, guards, err := GuardedScan(t.Context(), "app", bounds, scan)
	if err != nil || len(rows) != 0 || len(guards) != 0 || bounds.Start != nil {
		t.Fatalf("uninhabitable interval: %v %v %v %v", bounds, rows, guards, err)
	}
	denied := errors.New("denied")
	_, _, err = GuardedScan(t.Context(), "app", bounds, func(context.Context, *pb.ScanRequest) (*pb.ScanResponse, error) {
		return nil, denied
	})
	if !errors.Is(err, denied) {
		t.Fatalf("missing access check: %v", err)
	}
	for _, bad := range []*pb.KeyRange{{Start: []byte{}}, {Start: []byte{0}, End: []byte{0}}} {
		if _, _, err := GuardedScan(t.Context(), "app", bad, scan); err == nil {
			t.Fatalf("accepted invalid explicit range %v", bad)
		}
	}
}

func TestScanCursorPositionLengths(t *testing.T) {
	start, end := physicalPosition("app", nil), keyspaceEnd("app")
	for _, exclusive := range []bool{false, true} {
		for _, n := range []int{0, 1, maxKeyBytes, maxKeyBytes + 1} {
			cursor := scanCursor{incarnation: []byte{1}, position: physicalPosition("app", make([]byte, n)), exclusive: exclusive}
			got, err := parseScanCursor(encodeScanCursor(cursor, "app", start, end), "app", start, end)
			if n > maxKeyBytes || (exclusive && n == 0) {
				if f := failureOf(err); f == nil || f.Reason != pb.ErrorReason_ERROR_REASON_INVALID_CURSOR {
					t.Fatalf("exclusive %t, length %d: want invalid cursor, got %v", exclusive, n, err)
				}
			} else if err != nil || got.exclusive != exclusive || !bytes.Equal(got.position, cursor.position) {
				t.Fatalf("exclusive %t, length %d: failed to round trip: %v", exclusive, n, err)
			}
		}
	}
}
