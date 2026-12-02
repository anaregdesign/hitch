package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/metrics"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

type transactionStore struct {
	clusterv1connect.TransactionServiceClient
	prewrite func(*cluster.PrewriteRequest) (*cluster.PrewriteResponse, error)
	finish   func(*cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error)
	status   func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error)
}

func (s transactionStore) Prewrite(_ context.Context, request *connect.Request[cluster.PrewriteRequest]) (*connect.Response[cluster.PrewriteResponse], error) {
	response, err := s.prewrite(request.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(response), nil
}

func (s transactionStore) FinishPrimary(_ context.Context, request *connect.Request[cluster.FinishPrimaryRequest]) (*connect.Response[cluster.FinishPrimaryResponse], error) {
	result, err := s.finish(request.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.FinishPrimaryResponse{Status: result}), nil
}

func (s transactionStore) GetPrimaryStatus(_ context.Context, request *connect.Request[cluster.GetPrimaryStatusRequest]) (*connect.Response[cluster.GetPrimaryStatusResponse], error) {
	result, err := s.status(request.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.GetPrimaryStatusResponse{Status: result}), nil
}

type transactionRouter struct {
	testRouter
	transactions transactionStore
	allocate     func() uint64
}

func (r *transactionRouter) AllocateTimestamp(_ context.Context, _ []byte) (uint64, error) {
	return r.allocate(), nil
}

func (r *transactionRouter) TransactionClient(*cluster.ShardReplica) (clusterv1connect.TransactionServiceClient, error) {
	return r.transactions, nil
}

func (*transactionRouter) ObserveRouteHint(*cluster.ShardRoute) {}

func transactionHandler(r *transactionRouter) *Handler {
	h := &Handler{routes: r, coordinatorID: "gateway-a"}
	h.applyTwoPhase = h.coordinateTwoPhaseApply
	return h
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

func TestTwoPhaseApplyGroupsPrimaryShard(t *testing.T) {
	const keyspace = 22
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
			input := &pb.ApplyRequest{KeyspaceId: keyspace}
			for _, key := range []string{"z", "g", "a", "d"} {
				input.Mutations = append(input.Mutations, &pb.Mutation{Key: []byte(key), Operation: &pb.Mutation_PutValue{}})
			}
			reply, err := transactionHandler(router).Apply(t.Context(), connect.NewRequest(input))
			if err != nil || reply.Msg.GetApplied() == nil || calls != len(tc.steps) || allocations != 3 {
				t.Fatalf("Apply = %v, %v after %d prewrites and %d allocations", reply, err, calls, allocations)
			}
		})
	}
}

func TestTwoPhaseApplyRejectsConditionInPrimaryShard(t *testing.T) {
	const keyspace = 22
	boundary := physicalPosition(keyspace, []byte("m"))
	left, right := makeRoute(2, nil, boundary), makeRoute(3, boundary, nil)
	router := &transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{left, right}}}
	allocations, prewrites, rollbacks := 0, 0, 0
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
	reply, err := transactionHandler(router).Apply(t.Context(), connect.NewRequest(&pb.ApplyRequest{
		KeyspaceId: keyspace, Checks: []*pb.Check{absent("z"), absent("d"), absent("a")},
	}))
	if err != nil || reply.Msg.GetConditionFailed().GetCheckIndex() != 1 || allocations != 1 || prewrites != 1 || rollbacks != 1 {
		t.Fatalf("Apply = %v, %v after %d allocations, %d prewrites and %d rollbacks", reply, err, allocations, prewrites, rollbacks)
	}
}

func TestTwoPhaseApplyRegroupsAmbiguousPrewritesAndFindsMovedPrimary(t *testing.T) {
	const keyspace = 22
	midpoint := physicalPosition(keyspace, []byte("m"))
	route2 := makeRoute(2, nil, midpoint)
	route3 := makeRoute(3, midpoint, nil)
	router := &transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{route2, route3}}}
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
			if req.Target.ShardId != 2 || string(ref.PrimaryKey) != "a" || ref.KeyspaceId != keyspace ||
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
	router.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
		commits++
		if req.Target.ShardId != 4 || !proto.Equal(req.Transaction, ref) || req.GetCommit().GetCommitTs() != 41 {
			t.Fatalf("commit did not follow the moved primary or honor participant fence: %v", req)
		}
		return nil, io.ErrUnexpectedEOF
	}
	router.transactions.status = func(req *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
		reads++
		if req.Target.ShardId != 4 || !proto.Equal(req.Transaction, ref) {
			t.Fatalf("terminal lookup lost the primary identity: %v", req)
		}
		return committed(41), nil
	}
	handler := transactionHandler(router)
	observability := metrics.New(func() uint64 { return 0 }, func() (uint64, uint64) { return 0, 0 })
	handler.SetPhaseObserver(observability.ObservePhase)
	reply, err := handler.Apply(t.Context(), connect.NewRequest(&pb.ApplyRequest{
		KeyspaceId: keyspace, Checks: []*pb.Check{absent("z"), absent("a")},
		Mutations: []*pb.Mutation{
			{Key: []byte("z"), Operation: &pb.Mutation_PutValue{}},
			{Key: []byte("p"), Operation: &pb.Mutation_PutValue{PutValue: []byte("value")}},
		},
	}))
	want := binary.BigEndian.AppendUint64(bytes.Clone(route2.Target.ClusterIncarnation), 41)
	if err != nil || !bytes.Equal(reply.Msg.GetApplied().GetRevision(), want) || commits == 0 || reads != 1 ||
		!slices.Equal(phases, []uint64{2, 3, 3, 5}) {
		t.Fatalf("2PC Apply result = %v, %v (phases %v, commits %d, reads %d)", reply, err, phases, commits, reads)
	}
	recorder := httptest.NewRecorder()
	observability.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, sample := range []string{
		`hitch_gateway_2pc_phase_duration_seconds_count{phase="begin",outcome="ok"} 1`,
		`hitch_gateway_2pc_phase_duration_seconds_count{phase="prewrite_primary",outcome="ok"} 1`,
		`hitch_gateway_2pc_phase_duration_seconds_count{phase="prewrite_secondary",outcome="ok"} 2`,
		`hitch_gateway_2pc_phase_duration_seconds_count{phase="allocate_commit_ts",outcome="ok"} 1`,
		`hitch_gateway_2pc_phase_duration_seconds_count{phase="commit_primary",outcome="unknown"} 1`,
		`hitch_gateway_2pc_phase_duration_seconds_count{phase="primary_status",outcome="committed"} 1`,
	} {
		if !strings.Contains(recorder.Body.String(), sample+"\n") {
			t.Errorf("missing metrics sample %s", sample)
		}
	}
	if strings.Contains(recorder.Body.String(), `phase="rollback_primary"`) {
		t.Fatal("rollback phase was recorded despite prior reconciliation of the primary")
	}
}

func TestTwoPhaseCheckFailureRequiresDefiniteRollback(t *testing.T) {
	for _, settle := range []bool{true, false} {
		t.Run(map[bool]string{true: "durable rollback", false: "unknown rollback"}[settle], func(t *testing.T) {
			midpoint := physicalPosition(1, []byte("m"))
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
			response, err := transactionHandler(router).Apply(ctx, connect.NewRequest(&pb.ApplyRequest{
				KeyspaceId: 1, Checks: []*pb.Check{absent("z"), absent("a")},
			}))
			if rollbacks == 0 || allocations != 1 {
				t.Fatalf("condition failure ran the wrong phases: allocations %d, rollbacks %d", allocations, rollbacks)
			}
			if settle {
				if err != nil || response.Msg.GetConditionFailed() == nil || response.Msg.GetConditionFailed().CheckIndex != 0 {
					t.Fatalf("durable rollback lost original condition result: %v, %v", response, err)
				}
			} else if publicReason(err) != pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
				t.Fatalf("unknown primary incorrectly reported definitive condition failure: %v, %v", response, err)
			}
		})
	}
}

func TestTwoPhaseRecoveryReturnsCommitThatWonRollbackRace(t *testing.T) {
	midpoint := physicalPosition(1, []byte("m"))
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
	result, err := transactionHandler(router).Apply(t.Context(), connect.NewRequest(&pb.ApplyRequest{
		KeyspaceId: 1, Checks: []*pb.Check{absent("z"), absent("a")},
	}))
	if err != nil || result.Msg.GetApplied() == nil || len(result.Msg.GetApplied().Revision) != 0 {
		t.Fatalf("committed check-only transaction lost its terminal outcome: %v, %v", result, err)
	}
}
