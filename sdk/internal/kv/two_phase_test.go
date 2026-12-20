package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"maps"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

type transactionStore struct {
	Replica
	prewrite func(*cluster.PrewriteRequest) (*cluster.PrewriteResponse, error)
	finish   func(*cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error)
	status   func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error)
}

func (s transactionStore) Prewrite(_ context.Context, request *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
	return s.prewrite(request)
}

func (s transactionStore) FinishPrimary(_ context.Context, request *cluster.FinishPrimaryRequest) (*cluster.FinishPrimaryResponse, error) {
	result, err := s.finish(request)
	if err != nil {
		return nil, err
	}
	return &cluster.FinishPrimaryResponse{Status: result}, nil
}

func (s transactionStore) GetPrimaryStatus(_ context.Context, request *cluster.GetPrimaryStatusRequest) (*cluster.GetPrimaryStatusResponse, error) {
	result, err := s.status(request)
	if err != nil {
		return nil, err
	}
	return &cluster.GetPrimaryStatusResponse{Status: result}, nil
}

type transactionRouter struct {
	testRouter
	transactions transactionStore
	allocate     func() uint64
}

func (r *transactionRouter) AllocateTimestamp(_ context.Context, _ []byte) (uint64, error) {
	return r.allocate(), nil
}

func (r *transactionRouter) Replica(*cluster.ShardReplica) (Replica, error) {
	return r.transactions, nil
}

func (*transactionRouter) ObserveRouteHint(*cluster.ShardRoute) {}

func transactionHandler(r *transactionRouter) *Coordinator {
	return New(r, "gateway-a")
}

func prepared(bound uint64) *cluster.PrewriteResponse {
	return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_Prepared{Prepared: &cluster.Prepared{MinCommitTs: bound}}}
}

func committed(timestamp uint64) *cluster.PrimaryStatus {
	return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: timestamp}}}
}

func rolledBack() *cluster.PrimaryStatus {
	return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_RolledBack{RolledBack: new(cluster.RolledBack)}}
}

func absent(key string) *pb.Check {
	return &pb.Check{Key: []byte(key), Condition: &pb.Check_Existence{Existence: pb.Existence_EXISTENCE_ABSENT}}
}

type finishRouteProbe struct {
	routes
	lookup, refresh func(context.Context, []byte) (*cluster.ShardRoute, error)
	replica         func(*cluster.ShardReplica) (Replica, error)
	hints           []*cluster.ShardRoute
	leader          uint64
}

func (r *finishRouteProbe) Lookup(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
	if r.lookup != nil {
		return r.lookup(ctx, key)
	}
	return r.routes.Lookup(ctx, key)
}

func (r *finishRouteProbe) Refresh(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
	if r.refresh != nil {
		return r.refresh(ctx, key)
	}
	return r.routes.Refresh(ctx, key)
}

func (r *finishRouteProbe) Replica(replica *cluster.ShardReplica) (Replica, error) {
	if r.replica != nil {
		return r.replica(replica)
	}
	return r.routes.Replica(replica)
}

func (r *finishRouteProbe) ObserveRouteHint(hint *cluster.ShardRoute) {
	r.hints = append(r.hints, hint)
}

func (r *finishRouteProbe) ObserveLeaderHint(_ *cluster.ShardRoute, leader uint64) { r.leader = leader }

func finishRoutingError(reason cluster.RoutingFailureReason, hint *cluster.ShardRoute) error {
	return &Failure{Code: CodeAborted, StoreReplied: true, Cause: io.ErrUnexpectedEOF,
		Routing: &cluster.RoutingFailure{Reason: reason, RouteHint: hint}}
}

type cachedTransactionRouter struct{ *transactionRouter }

func (r cachedTransactionRouter) PeekCachedRoute(key []byte) (*cluster.ShardRoute, bool) {
	route, err := r.Lookup(context.Background(), key)
	return route, err == nil
}

func (r cachedTransactionRouter) AllocateTimestampWithIncarnation(context.Context, []byte, uint64) (uint64, []byte, error) {
	return r.allocate(), r.shardRoutes[0].Target.ClusterIncarnation, nil
}

var _ routeCacheInspector = cachedTransactionRouter{}

func TestCachedTwoShardPutsPrepareBeforeCommitAllocation(t *testing.T) {
	r := cachedTransactionRouter{&transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("m")}}}
	var primary, secondary, allocations, finishes atomic.Int32
	r.allocate = func() uint64 {
		if allocations.Add(1) == 1 {
			return 10
		}
		if primary.Load() != 1 || secondary.Load() != 1 {
			t.Error("allocated commit timestamp before both participants prepared")
		}
		return 30
	}
	r.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
		if req.Transaction.StartTs != 10 || string(req.Transaction.PrimaryKey) != "a" {
			t.Errorf("incorrect transaction identity: %v", req.Transaction)
		}
		if req.Target.ShardId == 2 {
			if !proto.Equal(req.Primary, &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("a"), []byte("z")}}) {
				t.Errorf("incorrect manifest: %v", req.Primary)
			}
			primary.Add(1)
			return prepared(11), nil
		}
		if req.Target.ShardId != 3 || req.Primary != nil {
			t.Errorf("incorrect secondary prewrite: %v", req)
		}
		secondary.Add(1)
		return prepared(30), nil
	}
	r.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
		if req.Target.ShardId != 2 || req.GetCommit().GetCommitTs() != 30 || allocations.Load() != 2 {
			t.Errorf("incorrect primary commit: %v", req)
		}
		finishes.Add(1)
		return committed(30), nil
	}
	h := New(r, "gateway-a")
	t.Cleanup(h.Close)
	h.SetParallelSecondaryPrewriteLimit(8)
	h.SetCachedPrimaryFinishRoute(true)
	in := secondaryApply("z", "a")
	in.Checks = nil
	got, err := h.Apply(t.Context(), in)
	if err != nil || got.GetApplied() == nil || finishes.Load() != 1 {
		t.Fatalf("Apply = %v, %v after %d primary completions", got, err, finishes.Load())
	}
}

func TestTwoPhaseApplyGroupsPrimaryShard(t *testing.T) {
	const keyspace = "ks-22"
	boundary := physicalPosition(keyspace, []byte("m"))
	left, right := makeRoute(2, nil, boundary), makeRoute(3, boundary, nil)
	split := physicalPosition(keyspace, []byte("g"))
	newLeft, child := makeRoute(2, nil, split), makeRoute(4, split, boundary)
	newLeft.Target.RangeEpoch++
	manifest := &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{[]byte("a"), []byte("d"), []byte("g"), []byte("z")}}
	type prewrite struct {
		target  *cluster.ShardTarget
		keys    []string
		primary bool
		minimum uint64
	}
	for _, tc := range []struct {
		name  string
		steps []prewrite
	}{
		{
			name: "one prewrite per range",
			steps: []prewrite{
				{left.Target, []string{"a", "d", "g"}, true, 40},
				{right.Target, []string{"z"}, false, 12},
			},
		},
		{
			name: "ambiguous reply followed by split",
			steps: []prewrite{
				{left.Target, []string{"a", "d", "g"}, true, 0},
				{newLeft.Target, []string{"a", "d"}, true, 40},
				{child.Target, []string{"g"}, false, 40},
				{right.Target, []string{"z"}, false, 12},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := &transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{left, right}}}
			timestamps := []uint64{10, 20, 40}
			allocations := 0
			router.allocate = func() uint64 {
				if allocations >= len(timestamps) {
					t.Fatal("unexpected timestamp allocation")
				}
				timestamp := timestamps[allocations]
				allocations++
				return timestamp
			}
			calls := 0
			var ref *cluster.TxnRef
			router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				if calls >= len(tc.steps) || allocations != 1 {
					t.Fatalf("unexpected prewrite %d with %d timestamp allocations: %v", calls, allocations, req)
				}
				step := tc.steps[calls]
				calls++
				if ref == nil {
					ref = proto.CloneOf(req.Transaction)
				}
				var keys []string
				for _, mutation := range req.WriteSet.Mutations {
					keys = append(keys, string(mutation.Key))
				}
				if !proto.Equal(req.Target, step.target) || !proto.Equal(req.Transaction, ref) ||
					!slices.Equal(keys, step.keys) || (req.Primary != nil) != step.primary ||
					(step.primary && !proto.Equal(req.Primary, manifest)) {
					t.Fatalf("prewrite %d did not preserve routing, coverage, identity or manifest: %v", calls, req)
				}
				if step.minimum == 0 {
					// The original write set and manifest may already be durable.
					router.shardRoutes = []*cluster.ShardRoute{newLeft, child, right}
					return nil, io.ErrUnexpectedEOF
				}
				return prepared(step.minimum), nil
			}
			router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				owner := router.shardRoutes[0].Target
				if calls != len(tc.steps) || !proto.Equal(req.Target, owner) ||
					!proto.Equal(req.Transaction, ref) || req.GetCommit().GetCommitTs() != 40 {
					t.Fatalf("commit did not follow all acknowledged groups and their minimum: %v", req)
				}
				return committed(40), nil
			}
			input := &pb.ApplyRequest{Keyspace: keyspace}
			for _, key := range []string{"z", "g", "a", "d"} {
				input.Mutations = append(input.Mutations, &pb.Mutation{Key: []byte(key), Operation: &pb.Mutation_PutValue{}})
			}
			reply, err := transactionHandler(router).Apply(t.Context(), input)
			if err != nil || reply.GetApplied() == nil || calls != len(tc.steps) || allocations != 3 {
				t.Fatalf("Apply = %v, %v after %d prewrites and %d allocations", reply, err, calls, allocations)
			}
		})
	}
}

func TestTwoPhaseApplyRejectsConditionInPrimaryShard(t *testing.T) {
	t.Run("refresh_first", func(t *testing.T) { testPrimaryConditionRollback(t, false) })
	t.Run("cached_finish", func(t *testing.T) { testPrimaryConditionRollback(t, true) })
}

func TestSavedTwoPhaseConflictReplay(t *testing.T) {
	const conflict = pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT
	r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("m")}}
	var allocations, prewrites, finishes int
	r.allocate = func() uint64 {
		allocations++
		return 10
	}
	decision := &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Unknown{Unknown: &cluster.Unknown{}}}
	r.transactions.status = func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
		return proto.CloneOf(decision), nil
	}
	rejection := &Failure{Code: CodeAborted, Reason: conflict, StoreReplied: true, Cause: io.ErrUnexpectedEOF}
	r.transactions.prewrite = func(*cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
		prewrites++
		return nil, rejection
	}
	r.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
		finishes++
		rollback := req.GetRollback()
		if !rollback.GetTransactionConflict() || rollback.ConditionFailed != nil ||
			rollback.Mode != cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR {
			t.Fatalf("conflict not proposed to primary: %v", req)
		}
		decision = rolledBack()
		decision.GetRolledBack().TransactionConflict = rollback.TransactionConflict
		return proto.CloneOf(decision), nil
	}
	first := transactionHandler(r)
	t.Cleanup(first.Close)
	saved, err := first.PrepareApply(t.Context(), secondaryApply("a", "z"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Apply(t.Context(), saved); err != rejection {
		t.Fatalf("original conflict lost: %v", err)
	}
	next := transactionHandler(r)
	t.Cleanup(next.Close)
	for _, replay := range []func(context.Context, *pb.ApplyRequest) (*pb.ApplyResponse, error){next.LookupApply, next.Apply} {
		got, err := replay(t.Context(), proto.CloneOf(saved))
		if f := failureOf(err); got != nil || f == nil || f.Code != CodeAborted || f.Reason != conflict {
			t.Fatalf("replay lost typed conflict: %v, %v", got, err)
		}
	}
	if allocations != 1 || prewrites != 1 || finishes != 1 {
		t.Fatalf("re-dispatched saved conflict: allocations=%d prewrites=%d finishes=%d", allocations, prewrites, finishes)
	}
}

func TestSavedTwoPhaseRollbackUsesWinningDecision(t *testing.T) {
	const conflict = pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT
	ref := &cluster.TxnRef{OperationId: []byte("saved"), StartTs: 10, PrimaryKey: []byte("a"), Keyspace: "default", ClusterIncarnation: []byte("incarnation")}
	rejection := &Failure{Code: CodeAborted, Reason: conflict, StoreReplied: true, Cause: io.ErrUnexpectedEOF}
	check := &pb.ConditionFailed{CheckIndex: 1}
	wonConflict, wonCheck := rolledBack(), rolledBack()
	wonConflict.GetRolledBack().TransactionConflict = true
	wonCheck.GetRolledBack().ConditionFailed = check
	for _, tc := range []struct {
		name      string
		condition *pb.ConditionFailed
		failure   error
		winner    *cluster.PrimaryStatus
		code      Code
		reason    pb.ErrorReason
	}{
		{"conflict beats local condition", check, nil, wonConflict, CodeAborted, conflict},
		{"condition beats local conflict", nil, rejection, wonCheck, 0, 0},
		{"expiry beats local conflict", nil, rejection, rolledBack(), CodeAborted, 0},
		{"permission denied", nil, &Failure{Code: CodePermissionDenied, StoreReplied: true, Cause: io.EOF}, rolledBack(), CodePermissionDenied, 0},
		{"unconfirmed conflict", nil, rejection, &cluster.PrimaryStatus{}, CodeUnavailable, pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT},
		{"transport failure", nil, io.EOF, rolledBack(), CodeAborted, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("m")}}
			r.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				rollback := req.GetRollback()
				if rollback.GetTransactionConflict() != (tc.failure == rejection) || !proto.Equal(rollback.GetConditionFailed(), tc.condition) {
					t.Fatalf("wrong rollback proposal: %v", rollback)
				}
				return tc.winner, nil
			}
			r.transactions.status = func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
				return tc.winner, nil
			}
			h := transactionHandler(r)
			t.Cleanup(h.Close)
			got, _, err := h.requestTwoPhaseRollback(t.Context(), secondaryApply("a", "z"), ref, tc.condition, tc.failure, nil)
			if tc.winner == wonCheck {
				if err != nil || !proto.Equal(got.GetConditionFailed(), check) {
					t.Fatalf("lost saved condition: %v, %v", got, err)
				}
			} else if f := failureOf(err); got != nil || f == nil || f.Code != tc.code || f.Reason != tc.reason {
				t.Fatalf("wrong rollback result: %v, %+v", got, err)
			}
		})
	}
}

func testPrimaryConditionRollback(t *testing.T, cached bool) {
	const keyspace = "ks-22"
	boundary := physicalPosition(keyspace, []byte("m"))
	left, right := makeRoute(2, nil, boundary), makeRoute(3, boundary, nil)
	router := &transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{left, right}}}
	allocations, prewrites, rollbacks, refreshes := 0, 0, 0, 0
	probe := &finishRouteProbe{routes: router, refresh: func(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
		refreshes++
		return router.Refresh(ctx, key)
	}}
	router.allocate = func() uint64 {
		allocations++
		return 10
	}
	var ref *cluster.TxnRef
	router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
		prewrites++
		checks := req.WriteSet.GetChecks()
		if prewrites != 1 || !proto.Equal(req.Target, left.Target) || req.Primary == nil ||
			string(req.Transaction.PrimaryKey) != "a" || len(checks) != 2 ||
			checks[0].RequestIndex != 2 || checks[1].RequestIndex != 1 || string(checks[1].Check.Key) != "d" {
			t.Fatalf("primary prewrite did not include the failing nonprimary check: %v", req)
		}
		ref = proto.CloneOf(req.Transaction)
		return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_ConditionFailed{
			ConditionFailed: &pb.ConditionFailed{CheckIndex: 1},
		}}, nil
	}
	router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
		rollbacks++
		if !proto.Equal(req.Target, left.Target) || !proto.Equal(req.Transaction, ref) ||
			req.GetRollback().GetMode() != cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR {
			t.Fatalf("condition failure did not fence the primary: %v", req)
		}
		return rolledBack(), nil
	}
	handler := New(probe, "gateway-a")
	handler.SetCachedPrimaryFinishRoute(cached)
	reply, err := handler.Apply(t.Context(), &pb.ApplyRequest{
		Keyspace: keyspace, Checks: []*pb.Check{absent("z"), absent("d"), absent("a")},
	})
	if err != nil || reply.GetConditionFailed().GetCheckIndex() != 1 || allocations != 1 || prewrites != 1 || rollbacks != 1 {
		t.Fatalf("Apply = %v, %v after %d allocations, %d prewrites and %d rollbacks", reply, err, allocations, prewrites, rollbacks)
	}
	if (refreshes == 0) != cached {
		t.Fatalf("condition rollback refreshes = %d (cached %t)", refreshes, cached)
	}
}

func TestTwoPhaseApplyRegroupsAmbiguousPrewritesAndFindsMovedPrimary(t *testing.T) {
	t.Run("refresh_first", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { testRegroupsAndFindsMovedPrimary(t, false) })
	})
	t.Run("cached_finish", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { testRegroupsAndFindsMovedPrimary(t, true) })
	})
}

func testRegroupsAndFindsMovedPrimary(t *testing.T, cached bool) {
	const keyspace = "ks-22"
	midpoint := physicalPosition(keyspace, []byte("m"))
	route2 := makeRoute(2, nil, midpoint)
	route3 := makeRoute(3, midpoint, nil)
	router := &transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{route2, route3}}}
	lastPrimaryRoute := ""
	probe := &finishRouteProbe{routes: router,
		lookup: func(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
			if bytes.Equal(key, physicalPosition(keyspace, []byte("a"))) {
				lastPrimaryRoute = "cached"
				return route2, nil
			}
			return router.Lookup(ctx, key)
		},
		refresh: func(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
			if bytes.Equal(key, physicalPosition(keyspace, []byte("a"))) {
				lastPrimaryRoute = "fresh"
			}
			return router.Refresh(ctx, key)
		},
	}
	calls := 0
	router.allocate = func() uint64 {
		calls++
		switch calls {
		case 1:
			return 10
		case 2:
			return 20 // Below a participant minimum, so cannot commit.
		default:
			return 41
		}
	}
	var ref *cluster.TxnRef
	var phases []uint64
	router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
		phases = append(phases, req.Target.ShardId)
		if ref == nil {
			ref = proto.CloneOf(req.Transaction)
			manifest := req.Primary.GetParticipantKeys()
			if req.Target.ShardId != 2 || string(ref.PrimaryKey) != "a" || ref.Keyspace != keyspace ||
				ref.StartTs != 10 || ref.CoordinatorId != "gateway-a" || len(manifest) != 3 ||
				string(manifest[0]) != "a" || string(manifest[1]) != "p" || string(manifest[2]) != "z" ||
				len(req.WriteSet.Checks) != 1 || req.WriteSet.Checks[0].RequestIndex != 1 {
				t.Fatalf("primary prewrite did not bind the full manifest and first key: %v", req)
			}
			return prepared(11), nil
		}
		if !proto.Equal(req.Transaction, ref) || req.Primary != nil || calls != 1 {
			t.Fatalf("secondary changed identity, repeated primary data or allocated a timestamp early: %v", req)
		}
		if len(phases) == 2 {
			if req.Target.ShardId != 3 || len(req.WriteSet.Checks) != 1 || req.WriteSet.Checks[0].RequestIndex != 0 ||
				len(req.WriteSet.Mutations) != 2 {
				t.Fatalf("initial participant group was incomplete: %v", req)
			}
			primaryBoundary := physicalPosition(keyspace, []byte("a"))
			secondaryBoundary := physicalPosition(keyspace, []byte("q"))
			router.shardRoutes = []*cluster.ShardRoute{
				makeRoute(2, nil, primaryBoundary), makeRoute(4, primaryBoundary, midpoint),
				makeRoute(3, midpoint, secondaryBoundary), makeRoute(5, secondaryBoundary, nil),
			}
			// Both intents may be durable, but their reply was lost.
			return nil, io.ErrUnexpectedEOF
		}
		if len(req.WriteSet.Mutations) != 1 {
			t.Fatalf("stale participant range did not regroup: %v", req)
		}
		switch req.Target.ShardId {
		case 3:
			if string(req.WriteSet.Mutations[0].Key) != "p" || len(req.WriteSet.Checks) != 0 {
				t.Fatalf("wrong lower participant payload: %v", req)
			}
		case 5:
			if string(req.WriteSet.Mutations[0].Key) != "z" || len(req.WriteSet.Checks) != 1 ||
				req.WriteSet.Checks[0].RequestIndex != 0 {
				t.Fatalf("wrong child participant payload: %v", req)
			}
		default:
			t.Fatalf("unexpected participant range: %v", req)
		}
		return prepared(40), nil
	}
	commits, reads := 0, 0
	var rejectedAt time.Time
	router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
		commits++
		if cached && commits == 1 {
			if req.Target.ShardId != 2 || lastPrimaryRoute != "cached" || !proto.Equal(req.Transaction, ref) {
				t.Fatalf("finish did not try the original cached owner: %v", req)
			}
			rejectedAt = time.Now()
			return nil, finishRoutingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, router.shardRoutes[1])
		}
		if cached && commits == 2 && !time.Now().Equal(rejectedAt) {
			t.Fatalf("stale route delayed the authoritative attempt by %v", time.Since(rejectedAt))
		}
		if req.Target.ShardId != 4 || !proto.Equal(req.Transaction, ref) || req.GetCommit().GetCommitTs() != 41 {
			t.Fatalf("commit did not follow the moved primary or honor participant fence: %v", req)
		}
		lastPrimaryRoute = ""
		return nil, io.ErrUnexpectedEOF
	}
	router.transactions.status = func(req *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
		reads++
		if lastPrimaryRoute != "fresh" || req.Target.ShardId != 4 || !proto.Equal(req.Transaction, ref) {
			t.Fatalf("terminal lookup was not authoritative or lost the primary identity: %v (%s)", req, lastPrimaryRoute)
		}
		return committed(41), nil
	}
	handler := New(probe, "gateway-a")
	handler.SetCachedPrimaryFinishRoute(cached)
	observed := make(map[string]int)
	handler.SetPhaseObserver(func(phase string, _ time.Duration, outcome string, err error) {
		if err != nil {
			t.Errorf("%s phase error: %v", phase, err)
		}
		observed[phase+" "+outcome]++
	})
	reply, err := handler.Apply(t.Context(), &pb.ApplyRequest{
		Keyspace: keyspace, Checks: []*pb.Check{absent("z"), absent("a")},
		Mutations: []*pb.Mutation{
			{Key: []byte("z"), Operation: &pb.Mutation_PutValue{}},
			{Key: []byte("p"), Operation: &pb.Mutation_PutValue{PutValue: []byte("value")}},
		},
	})
	want := binary.BigEndian.AppendUint64(bytes.Clone(route2.Target.ClusterIncarnation), 41)
	if err != nil || !bytes.Equal(reply.GetApplied().GetRevision(), want) || commits == 0 || reads != 1 ||
		!slices.Equal(phases, []uint64{2, 3, 3, 5}) {
		t.Fatalf("2PC Apply result = %v, %v (phases %v, commits %d, reads %d)", reply, err, phases, commits, reads)
	}
	wantPhases := map[string]int{
		"begin ":                   1,
		"prewrite_primary ":        1,
		"prewrite_secondary ":      2,
		"allocate_commit_ts ":      1,
		"commit_primary unknown":   1,
		"primary_status committed": 1,
	}
	if !maps.Equal(observed, wantPhases) {
		t.Fatalf("phase observations = %v, want %v", observed, wantPhases)
	}
	if cached && (len(probe.hints) != 1 || !proto.Equal(probe.hints[0], router.shardRoutes[1])) {
		t.Fatalf("route hint was not observed: %v", probe.hints)
	}
}

func TestCachedPrimaryFinishRetryBudget(t *testing.T) {
	fresh := []time.Duration{0, 25 * time.Millisecond, 75 * time.Millisecond, 175 * time.Millisecond}
	for _, tc := range []struct {
		name  string
		route func(*cluster.ShardRoute) (*cluster.ShardRoute, error)
		err   error
		want  []time.Duration
		calls int
	}{
		{"default", nil, nil, fresh, 0},
		{"invalid_cached_target", func(r *cluster.ShardRoute) (*cluster.ShardRoute, error) {
			r.Target.ClusterIncarnation = []byte("other")
			return r, nil
		}, nil, fresh, 0},
		{"stale_voter_set", func(r *cluster.ShardRoute) (*cluster.ShardRoute, error) { return r, nil },
			finishRoutingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, nil), fresh, 2},
		{"cache_lookup_error", func(*cluster.ShardRoute) (*cluster.ShardRoute, error) { return nil, io.ErrUnexpectedEOF }, nil, fresh[1:], 0},
		{"store_transport_error", func(r *cluster.ShardRoute) (*cluster.ShardRoute, error) { return r, nil },
			io.ErrUnexpectedEOF, fresh[1:], 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				route := makeRoute(2, nil, nil)
				route.Replicas = append(route.Replicas, &cluster.ShardReplica{ReplicaId: 2})
				ref := &cluster.TxnRef{Keyspace: "default", PrimaryKey: []byte("a"), ClusterIncarnation: bytes.Clone(route.Target.ClusterIncarnation)}
				start := time.Now()
				var requests []time.Duration
				lookups, calls := 0, 0
				probe := &finishRouteProbe{
					lookup: func(context.Context, []byte) (*cluster.ShardRoute, error) {
						lookups++
						if tc.route == nil {
							t.Fatal("default path consulted the cache")
						}
						return tc.route(route)
					},
					refresh: func(context.Context, []byte) (*cluster.ShardRoute, error) {
						requests = append(requests, time.Since(start))
						return nil, io.ErrUnexpectedEOF
					},
					replica: func(*cluster.ShardReplica) (Replica, error) {
						return transactionStore{finish: func(*cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
							calls++
							return nil, tc.err
						}}, nil
					},
				}
				h := New(probe, "gateway-a")
				h.SetCachedPrimaryFinishRoute(tc.route != nil)
				if result := h.finishPrimary(t.Context(), ref, 2); result != nil ||
					!slices.Equal(requests, tc.want) || calls != tc.calls || (lookups == 1) != (tc.route != nil) {
					t.Fatalf("finish=%v, refresh at %v, cache lookups=%d, dispatches=%d", result, requests, lookups, calls)
				}
			})
		})
	}
}

func TestCachedPrimaryFinishFollowsAnotherCachedVoter(t *testing.T) {
	route := makeRoute(2, nil, nil)
	route.Replicas = append(route.Replicas, &cluster.ShardReplica{ReplicaId: 2})
	hint := proto.CloneOf(route)
	hint.LeaderReplicaId = 2
	var calls []uint64
	probe := &finishRouteProbe{
		lookup: func(context.Context, []byte) (*cluster.ShardRoute, error) { return route, nil },
		refresh: func(context.Context, []byte) (*cluster.ShardRoute, error) {
			t.Fatal("unexpected refresh")
			return nil, nil
		},
		replica: func(replica *cluster.ShardReplica) (Replica, error) {
			return transactionStore{finish: func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				calls = append(calls, replica.ReplicaId)
				if replica.ReplicaId == 1 {
					return nil, finishRoutingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, hint)
				}
				if !proto.Equal(req.Target, route.Target) || req.GetCommit().GetCommitTs() != 2 {
					t.Fatalf("finish changed identity: %v", req)
				}
				return committed(2), nil
			}}, nil
		},
	}
	h := New(probe, "gateway-a")
	h.SetCachedPrimaryFinishRoute(true)
	ref := &cluster.TxnRef{Keyspace: "default", PrimaryKey: []byte("a"), StartTs: 1, ClusterIncarnation: route.Target.ClusterIncarnation}
	if status := h.finishPrimary(t.Context(), ref, 2); status.GetCommitted().GetCommitTs() != 2 ||
		!slices.Equal(calls, []uint64{1, 2}) || len(probe.hints) != 1 || probe.hints[0] != hint || probe.leader != 2 {
		t.Fatalf("finish=%v, voters=%v, hints=%v, leader=%d", status, calls, probe.hints, probe.leader)
	}
}

func TestCachedPrimaryFinishUnavailableIsUnknownWithinDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		split := physicalPosition("default", []byte("m"))
		r := &transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{
			makeRoute(2, nil, split), makeRoute(3, split, nil),
		}}}
		var ts uint64
		r.allocate = func() uint64 { ts++; return ts }
		r.transactions.prewrite = func(*cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) { return prepared(2), nil }
		var tries int
		r.transactions.finish = func(*cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
			tries++
			return nil, io.ErrUnexpectedEOF
		}
		r.transactions.status = func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
			t.Fatal("status contacted after deadline")
			return nil, nil
		}
		h := transactionHandler(r)
		h.SetCachedPrimaryFinishRoute(true)
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Millisecond)
		defer cancel()
		start := time.Now()
		got, err := h.Apply(ctx, &pb.ApplyRequest{Keyspace: "default", Checks: []*pb.Check{absent("a"), absent("z")}})
		failure := failureOf(err)
		if got != nil || failure == nil || failure.Reason != pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT ||
			failure.Code != CodeUnavailable || tries != 3 || time.Since(start) != 90*time.Millisecond {
			t.Fatalf("Apply=%v %v; finish count=%d, elapsed=%v", got, err, tries, time.Since(start))
		}
	})
}

func TestPrewriteRPCSeriesOnRetriedTransaction(t *testing.T) {
	route := makeRoute(2, nil, nil)
	route.Replicas = append(route.Replicas, &cluster.ShardReplica{ReplicaId: 2}, &cluster.ShardReplica{ReplicaId: 3})
	ref := &cluster.TxnRef{Keyspace: "default", PrimaryKey: []byte("a"), StartTs: 1, ClusterIncarnation: route.Target.ClusterIncarnation}
	var repeated []bool
	probe := &finishRouteProbe{replica: func(replica *cluster.ShardReplica) (Replica, error) {
		if replica.ReplicaId == 1 {
			return nil, io.ErrUnexpectedEOF // Setup failed before dispatch.
		}
		return secondaryTestStore{send: func(ctx context.Context, _ *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
			if retry, ok := WorkloadAttempt(ctx); !ok || !retry {
				t.Error("lost advisory transaction retry attribution")
			}
			repeated = append(repeated, StoreRPCRetry(ctx))
			if replica.ReplicaId == 2 {
				return nil, finishRoutingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, nil)
			}
			return prepared(2), nil
		}}, nil
	}}
	h := New(probe, "coordinator")
	defer h.Close()
	keys := [][]byte{ref.PrimaryKey}
	result, err := h.prewriteShard(t.Context(), ref, transactionKeys(secondaryApply("a"), keys),
		&cluster.PrimaryPrewrite{ParticipantKeys: keys}, true, route)
	if err != nil || result.dispatched != 2 || !slices.Equal(repeated, []bool{false, true}) {
		t.Fatalf("prewrite = %+v, %v, repeated dispatches = %v", result, err, repeated)
	}
}

func TestTwoPhaseApplyRetriesRolledBackConflictAndPreservesDeterministicOutcomes(t *testing.T) {
	const keyspace = "ks-22"
	midpoint := physicalPosition(keyspace, []byte("m"))
	routes := []*cluster.ShardRoute{makeRoute(2, nil, midpoint), makeRoute(3, midpoint, nil)}
	conflictErr := &Failure{
		Code:         CodeAborted,
		Reason:       pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT,
		StoreReplied: true,
		Cause:        io.ErrUnexpectedEOF,
	}
	checkRetries := func(t *testing.T, h *Coordinator, want ...string) {
		var got []string
		h.SetTransactionRetryObserver(func(mode, reason string) {
			got = append(got, mode+"/"+reason)
		})
		t.Cleanup(func() {
			if !slices.Equal(got, want) {
				t.Errorf("transaction retries = %v, want %v", got, want)
			}
		})
	}

	t.Run("unconditional_conflict_converges_to_applied", func(t *testing.T) {
		router := &transactionRouter{testRouter: testRouter{shardRoutes: routes}}
		var ts, rollbacks, commits atomic.Uint64
		router.allocate = func() uint64 {
			return ts.Add(10)
		}
		router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
			if req.Transaction.StartTs < 30 && req.Target.ShardId == 3 {
				return nil, conflictErr
			}
			return prepared(req.Transaction.StartTs + 1), nil
		}
		router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
			if req.GetRollback() != nil {
				rollbacks.Add(1)
				return rolledBack(), nil
			}
			commits.Add(1)
			return committed(req.GetCommit().GetCommitTs()), nil
		}
		h := transactionHandler(router)
		checkRetries(t, h, "2pc/conflict", "2pc/conflict")
		h.SetParallelSecondaryPrewriteLimit(8)
		h.SetCachedPrimaryFinishRoute(true)
		reply, err := h.Apply(t.Context(), &pb.ApplyRequest{
			Keyspace: keyspace,
			Mutations: []*pb.Mutation{
				{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("va")}},
				{Key: []byte("z"), Operation: &pb.Mutation_PutValue{PutValue: []byte("vz")}},
			},
		})
		// StartTs=10 (conflict), StartTs=20 (conflict), StartTs=30 (prepared) + CommitTs=40.
		if err != nil || reply.GetApplied() == nil || ts.Load() != 40 || rollbacks.Load() != 2 || commits.Load() != 1 {
			t.Fatalf("Apply = %v, %v (ts=%d, rollbacks=%d, commits=%d)", reply, err, ts.Load(), rollbacks.Load(), commits.Load())
		}
	})

	t.Run("conditional_conflict_converges_to_condition_failed", func(t *testing.T) {
		router := &transactionRouter{testRouter: testRouter{shardRoutes: routes}}
		var ts atomic.Uint64
		router.allocate = func() uint64 {
			return ts.Add(10)
		}
		router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
			if req.Transaction.StartTs == 10 && req.Target.ShardId == 3 {
				return nil, conflictErr
			}
			if req.Transaction.StartTs == 20 && req.Target.ShardId == 3 {
				return &cluster.PrewriteResponse{
					Result: &cluster.PrewriteResponse_ConditionFailed{
						ConditionFailed: &pb.ConditionFailed{CheckIndex: 1},
					},
				}, nil
			}
			return prepared(req.Transaction.StartTs + 1), nil
		}
		router.transactions.finish = func(*cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
			return rolledBack(), nil
		}
		h := transactionHandler(router)
		checkRetries(t, h, "2pc/conflict")
		h.SetParallelSecondaryPrewriteLimit(8)
		reply, err := h.Apply(t.Context(), &pb.ApplyRequest{
			Keyspace: keyspace,
			Checks:   []*pb.Check{absent("a"), absent("z")},
			Mutations: []*pb.Mutation{
				{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("va")}},
			},
		})
		if err != nil || reply.GetConditionFailed().GetCheckIndex() != 1 || ts.Load() != 20 {
			t.Fatalf("conditional Apply = %v, %v (ts=%d)", reply, err, ts.Load())
		}
	})

	t.Run("tight_deadline_surfaces_definite_conflict_not_unknown", func(t *testing.T) {
		router := &transactionRouter{testRouter: testRouter{shardRoutes: routes}}
		var ts atomic.Uint64
		router.allocate = func() uint64 { return ts.Add(10) }
		router.transactions.prewrite = func(*cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
			return nil, conflictErr
		}
		router.transactions.finish = func(*cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
			return rolledBack(), nil
		}
		h := transactionHandler(router)
		checkRetries(t, h)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer cancel()
		_, err := h.Apply(ctx, &pb.ApplyRequest{
			Keyspace: keyspace,
			Mutations: []*pb.Mutation{
				{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("va")}},
				{Key: []byte("z"), Operation: &pb.Mutation_PutValue{PutValue: []byte("vz")}},
			},
		})
		if !retryableTwoPhaseConflict(err) {
			t.Fatalf("tight deadline Apply error = %v, want definite transaction conflict", err)
		}
	})

	t.Run("hot_key_recent_conflict_orders_primary_before_secondary", func(t *testing.T) {
		router := &transactionRouter{testRouter: testRouter{shardRoutes: routes}}
		var ts, secondaryPrewrites atomic.Uint64
		router.allocate = func() uint64 { return ts.Add(10) }
		router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
			if req.Target.ShardId == 3 {
				secondaryPrewrites.Add(1)
			}
			if req.Transaction.StartTs == 10 || req.Transaction.StartTs == 40 {
				if req.Target.ShardId == 2 {
					return nil, conflictErr
				}
			}
			return prepared(req.Transaction.StartTs + 1), nil
		}
		router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
			if req.GetRollback() != nil {
				return rolledBack(), nil
			}
			return committed(req.GetCommit().GetCommitTs()), nil
		}
		h := transactionHandler(router)
		h.SetParallelSecondaryPrewriteLimit(8)
		h.SetCachedPrimaryFinishRoute(true)
		hotReq := &pb.ApplyRequest{
			Keyspace: keyspace,
			Mutations: []*pb.Mutation{
				{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("va")}},
				{Key: []byte("b-hot"), Operation: &pb.Mutation_PutValue{PutValue: []byte("vh")}},
				{Key: []byte("z"), Operation: &pb.Mutation_PutValue{PutValue: []byte("vz")}},
			},
		}
		// First Apply: StartTs=10 runs concurrent wave (1 secondary prewrite), conflicts on primary,
		// marks "b-hot" hot, then StartTs=20 succeeds (2nd secondary prewrite, CommitTs=30).
		if reply, err := h.Apply(t.Context(), hotReq); err != nil || reply.GetApplied() == nil {
			t.Fatalf("first hot Apply = %v, %v", reply, err)
		}
		beforeSecond := secondaryPrewrites.Load()
		// Second Apply sharing "b-hot": StartTs=40 runs primary-first because "b-hot" is hot,
		// so primary conflict at StartTs=40 dispatches ZERO secondary prewrites before retrying at StartTs=50.
		secondReq := &pb.ApplyRequest{
			Keyspace: keyspace,
			Mutations: []*pb.Mutation{
				{Key: []byte("a-other"), Operation: &pb.Mutation_PutValue{PutValue: []byte("va2")}},
				{Key: []byte("b-hot"), Operation: &pb.Mutation_PutValue{PutValue: []byte("vh2")}},
				{Key: []byte("z-other"), Operation: &pb.Mutation_PutValue{PutValue: []byte("vz2")}},
			},
		}
		if reply, err := h.Apply(t.Context(), secondReq); err != nil || reply.GetApplied() == nil {
			t.Fatalf("second hot Apply = %v, %v", reply, err)
		}
		if gotDelta := secondaryPrewrites.Load() - beforeSecond; gotDelta != 1 {
			t.Fatalf("expected 1 secondary prewrite on hot second Apply (none on failed primary attempt), got %d", gotDelta)
		}
	})

	t.Run("pre_commit_failover_rollback_retries_cleanly", func(t *testing.T) {
		router := &transactionRouter{testRouter: testRouter{shardRoutes: routes}}
		var ts, rollbacks atomic.Uint64
		router.allocate = func() uint64 { return ts.Add(10) }
		router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
			if req.Transaction.StartTs == 10 && req.Target.ShardId == 3 {
				return nil, status(CodeUnavailable, "store shutting down")
			}
			return prepared(req.Transaction.StartTs + 1), nil
		}
		router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
			if req.GetRollback() != nil {
				rollbacks.Add(1)
				return rolledBack(), nil
			}
			return committed(req.GetCommit().GetCommitTs()), nil
		}
		h := transactionHandler(router)
		checkRetries(t, h, "2pc/failover_rollback")
		h.SetParallelSecondaryPrewriteLimit(8)
		h.SetCachedPrimaryFinishRoute(true)
		req := &pb.ApplyRequest{
			Keyspace: keyspace,
			Mutations: []*pb.Mutation{
				{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("va")}},
				{Key: []byte("z"), Operation: &pb.Mutation_PutValue{PutValue: []byte("vz")}},
			},
		}
		reply, err := h.Apply(t.Context(), req)
		if err != nil || reply.GetApplied() == nil {
			t.Fatalf("Apply after pre-commit failover rollback = %v, %v", reply, err)
		}
		if rollbacks.Load() != 1 {
			t.Fatalf("expected 1 pre-commit rollback before retry succeeded, got %d", rollbacks.Load())
		}
	})

	t.Run("expiry_rollback_at_commit_retries_cleanly", func(t *testing.T) {
		router := &transactionRouter{testRouter: testRouter{shardRoutes: routes}}
		var ts, finishCalls atomic.Uint64
		router.allocate = func() uint64 { return ts.Add(10) }
		router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
			return prepared(req.Transaction.StartTs + 1), nil
		}
		router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
			call := finishCalls.Add(1)
			if call == 1 && req.GetCommit() != nil {
				return rolledBack(), nil
			}
			if req.GetCommit() != nil {
				return committed(req.GetCommit().GetCommitTs()), nil
			}
			return rolledBack(), nil
		}
		h := transactionHandler(router)
		h.SetParallelSecondaryPrewriteLimit(8)
		h.SetCachedPrimaryFinishRoute(true)
		req := &pb.ApplyRequest{
			Keyspace: keyspace,
			Mutations: []*pb.Mutation{
				{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("va")}},
				{Key: []byte("z"), Operation: &pb.Mutation_PutValue{PutValue: []byte("vz")}},
			},
		}
		reply, err := h.Apply(t.Context(), req)
		if err != nil || reply.GetApplied() == nil || finishCalls.Load() != 2 {
			t.Fatalf("Apply after lease-expiry rollback at commit = %v, %v (finishCalls=%d)", reply, err, finishCalls.Load())
		}
	})
}

func TestTwoPhaseCheckFailureRequiresDefiniteRollback(t *testing.T) {
	for _, settle := range []bool{true, false} {
		t.Run(map[bool]string{true: "durable rollback", false: "unknown rollback"}[settle], func(t *testing.T) {
			midpoint := physicalPosition("default", []byte("m"))
			router := &transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{
				makeRoute(2, nil, midpoint), makeRoute(3, midpoint, nil),
			}}}
			allocations := 0
			router.allocate = func() uint64 {
				allocations++
				return uint64(allocations)
			}
			router.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				if req.Primary != nil {
					return prepared(2), nil
				}
				return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_ConditionFailed{
					ConditionFailed: &pb.ConditionFailed{CheckIndex: 0},
				}}, nil
			}
			rollbacks := 0
			router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				rollbacks++
				if string(req.Transaction.PrimaryKey) != "a" || req.GetRollback().GetMode() != cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR {
					t.Fatalf("failed condition did not fence the primary: %v", req)
				}
				if settle {
					return rolledBack(), nil
				}
				return nil, io.ErrUnexpectedEOF
			}
			router.transactions.status = func(_ *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
				return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Unknown{Unknown: new(cluster.Unknown)}}, nil
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			response, err := transactionHandler(router).Apply(ctx, &pb.ApplyRequest{
				Keyspace: "default", Checks: []*pb.Check{absent("z"), absent("a")},
			})
			if rollbacks == 0 || allocations != 1 {
				t.Fatalf("condition failure ran the wrong phases: allocations %d, rollbacks %d", allocations, rollbacks)
			}
			if settle {
				if err != nil || response.GetConditionFailed() == nil || response.GetConditionFailed().CheckIndex != 0 {
					t.Fatalf("durable rollback lost original condition result: %v, %v", response, err)
				}
			} else if failure := failureOf(err); failure == nil || failure.Reason != pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
				t.Fatalf("unknown primary incorrectly reported definitive condition failure: %v, %v", response, err)
			}
		})
	}
}

func TestTwoPhaseRecoveryReturnsCommitThatWonRollbackRace(t *testing.T) {
	midpoint := physicalPosition("default", []byte("m"))
	router := &transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{
		makeRoute(2, nil, midpoint), makeRoute(3, midpoint, nil),
	}}}
	next := uint64(1)
	router.allocate = func() uint64 {
		number := next
		next++
		return number
	}
	router.transactions.prewrite = func(_ *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
		return prepared(2), nil
	}
	lookedUp := false
	router.transactions.status = func(_ *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
		lookedUp = true
		return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Pending{Pending: new(cluster.Pending)}}, nil
	}
	router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
		if req.GetCommit() != nil {
			return nil, io.ErrUnexpectedEOF
		}
		if !lookedUp || req.GetRollback().GetMode() != cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR {
			t.Fatalf("uncertain commit did not perform authoritative recovery: %v", req)
		}
		// A delayed commit won before the rollback was ordered.
		return committed(2), nil
	}
	result, err := transactionHandler(router).Apply(t.Context(), &pb.ApplyRequest{
		Keyspace: "default", Checks: []*pb.Check{absent("z"), absent("a")},
	})
	if err != nil || result.GetApplied() == nil || len(result.GetApplied().Revision) != 0 {
		t.Fatalf("committed check-only transaction lost its terminal outcome: %v, %v", result, err)
	}
}

type electionContinuityRouter struct {
	routes
	shardRoutes []*cluster.ShardRoute
	refresh     func(context.Context, []byte) (*cluster.ShardRoute, error)
	allocate    func(context.Context, []byte) (uint64, error)
	replica     func(*cluster.ShardReplica) (Replica, error)
}

func (r *electionContinuityRouter) Lookup(_ context.Context, key []byte) (*cluster.ShardRoute, error) {
	for _, route := range r.shardRoutes {
		if contains(route.Range, key) {
			return route, nil
		}
	}
	return nil, status(CodeUnavailable, "no fixture shard")
}

func (r *electionContinuityRouter) Refresh(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
	return r.refresh(ctx, key)
}

func (r *electionContinuityRouter) AllocateTimestamp(ctx context.Context, inc []byte) (uint64, error) {
	return r.allocate(ctx, inc)
}

func (r *electionContinuityRouter) Replica(rep *cluster.ShardReplica) (Replica, error) {
	return r.replica(rep)
}

func (*electionContinuityRouter) ObserveLeaderHint(*cluster.ShardRoute, uint64) {}
func (*electionContinuityRouter) ObserveRouteHint(*cluster.ShardRoute)          {}

func TestTwoPhaseApplyRidesAcrossCatalogAndShardElection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		midpoint := physicalPosition("default", []byte("m"))
		multiReplicaRoute := func(id uint64, lo, hi []byte) *cluster.ShardRoute {
			return &cluster.ShardRoute{
				Target:          &cluster.ShardTarget{ShardId: id, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("incarnation")},
				Range:           &cluster.PhysicalKeyRange{Start: lo, End: hi},
				Replicas:        []*cluster.ShardReplica{{ReplicaId: 1}, {ReplicaId: 2}},
				LeaderReplicaId: 1,
			}
		}
		shard2 := multiReplicaRoute(2, nil, midpoint)
		shard3 := multiReplicaRoute(3, midpoint, nil)

		var nextTS atomic.Uint64
		var rollbacks atomic.Int32
		notLeaderErr := &Failure{
			Code: CodeUnavailable, StoreReplied: true,
			Routing: &cluster.RoutingFailure{Reason: cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER},
		}

		router := &electionContinuityRouter{
			shardRoutes: []*cluster.ShardRoute{shard2, shard3},
			refresh: func(_ context.Context, key []byte) (*cluster.ShardRoute, error) {
				if time.Since(start) < 450*time.Millisecond {
					return nil, status(CodeUnavailable, "catalog electing")
				}
				if contains(shard2.Range, key) {
					return shard2, nil
				}
				return shard3, nil
			},
			allocate: func(context.Context, []byte) (uint64, error) {
				if n := nextTS.Load(); n >= 1 && time.Since(start) < 450*time.Millisecond {
					return 0, status(CodeUnavailable, "catalog electing")
				}
				return nextTS.Add(1) * 10, nil
			},
			replica: func(rep *cluster.ShardReplica) (Replica, error) {
				return transactionStore{
					prewrite: func(*cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
						if rep.ReplicaId == 1 || time.Since(start) < 200*time.Millisecond {
							return nil, notLeaderErr
						}
						return prepared(15), nil
					},
					finish: func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
						if req.GetRollback() != nil {
							rollbacks.Add(1)
							return rolledBack(), nil
						}
						if rep.ReplicaId == 1 {
							return nil, notLeaderErr
						}
						return committed(req.GetCommit().GetCommitTs()), nil
					},
					status: func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
						return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Pending{Pending: new(cluster.Pending)}}, nil
					},
				}, nil
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		coord := New(router, "direct")
		coord.SetCachedPrimaryFinishRoute(true)
		resp, err := coord.Apply(ctx, &pb.ApplyRequest{
			Keyspace: "default",
			Mutations: []*pb.Mutation{
				{Key: []byte("a"), Operation: &pb.Mutation_PutValue{PutValue: []byte("v1")}},
				{Key: []byte("z"), Operation: &pb.Mutation_PutValue{PutValue: []byte("v2")}},
			},
		})
		if err != nil || resp.GetApplied() == nil {
			t.Fatalf("Apply across simultaneous Catalog + Shard election = %v, %v", resp, err)
		}
		if got := rollbacks.Load(); got != 0 {
			t.Fatalf("prepared 2PC transaction unnecessarily rolled back %d times during Catalog election", got)
		}
	})
}
