package kv

import (
	"bytes"
	"context"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

type scanStore struct {
	clusterv1connect.UnimplementedStoreKVServiceHandler
	scan func(*cluster.ScanRequest) *cluster.ScanResponse
}

func (s scanStore) Scan(_ context.Context, request *connect.Request[cluster.ScanRequest]) (*connect.Response[cluster.ScanResponse], error) {
	return connect.NewResponse(s.scan(request.Msg)), nil
}

type testRouter struct {
	routes
	shardRoutes []*cluster.ShardRoute
	store       clusterv1connect.StoreKVServiceClient
}

func (r testRouter) Lookup(_ context.Context, key []byte) (*cluster.ShardRoute, error) {
	for _, route := range r.shardRoutes {
		if contains(route.Range, key) {
			return route, nil
		}
	}
	return nil, status(connect.CodeUnavailable, "no fixture shard")
}

func (r testRouter) Refresh(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
	return r.Lookup(ctx, key)
}

func (r testRouter) StoreKVClient(*cluster.ShardReplica) (clusterv1connect.StoreKVServiceClient, error) {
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
	initial := &Handler{routes: testRouter{shardRoutes: []*cluster.ShardRoute{before}, store: scanStore{scan: func(_ *cluster.ScanRequest) *cluster.ScanResponse {
		return &cluster.ScanResponse{Records: []*pb.Record{{Key: []byte("a")}}, HasMore: true}
	}}}}
	first, err := initial.Scan(t.Context(), connect.NewRequest(&pb.ScanRequest{KeyspaceId: 1, Limit: 1}))
	if err != nil || len(first.Msg.NextPageToken) == 0 {
		t.Fatalf("first page = %v, %v", first, err)
	}
	boundary := physicalPosition(1, []byte("m"))
	left, right := makeRoute(2, nil, boundary), makeRoute(3, boundary, nil)
	left.Target.RangeEpoch++
	fresh := &Handler{routes: testRouter{shardRoutes: []*cluster.ShardRoute{left, right}, store: scanStore{scan: func(req *cluster.ScanRequest) *cluster.ScanResponse {
		if req.Target.ShardId == 2 {
			if !bytes.Equal(req.PhysicalAfterKey, physicalPosition(1, []byte("a"))) {
				t.Errorf("exclusive resume was %x", req.PhysicalAfterKey)
			}
			return new(cluster.ScanResponse)
		}
		if req.PhysicalAfterKey != nil || !bytes.Equal(req.PhysicalRange.Start, boundary) {
			t.Errorf("boundary resume was not inclusive: %v", req)
		}
		return &cluster.ScanResponse{Records: []*pb.Record{{Key: []byte("m")}}}
	}}}}
	empty, err := fresh.Scan(t.Context(), connect.NewRequest(&pb.ScanRequest{KeyspaceId: 1, PageToken: first.Msg.NextPageToken}))
	if err != nil || len(empty.Msg.Records) != 0 || len(empty.Msg.NextPageToken) == 0 {
		t.Fatalf("empty left page = %v, %v", empty, err)
	}
	last, err := fresh.Scan(t.Context(), connect.NewRequest(&pb.ScanRequest{KeyspaceId: 1, PageToken: empty.Msg.NextPageToken}))
	if err != nil || len(last.Msg.Records) != 1 || string(last.Msg.Records[0].Key) != "m" || len(last.Msg.NextPageToken) != 0 {
		t.Fatalf("last page = %v, %v", last, err)
	}
	for _, wrong := range []*pb.ScanRequest{
		{KeyspaceId: 2, PageToken: empty.Msg.NextPageToken},
		{KeyspaceId: 1, Range: &pb.KeyRange{Start: []byte("b")}, PageToken: empty.Msg.NextPageToken},
	} {
		if _, err := fresh.Scan(t.Context(), connect.NewRequest(wrong)); publicReason(err) != pb.ErrorReason_ERROR_REASON_INVALID_CURSOR {
			t.Fatalf("bad cursor returned %v", err)
		}
	}
	right.Target.ClusterIncarnation = []byte("restored")
	if _, err := fresh.Scan(t.Context(), connect.NewRequest(&pb.ScanRequest{KeyspaceId: 1, PageToken: empty.Msg.NextPageToken})); publicReason(err) != pb.ErrorReason_ERROR_REASON_INVALID_CURSOR {
		t.Fatalf("pre-restore cursor returned %v", err)
	}
}

func TestScanBudgetsCompleteResponse(t *testing.T) {
	route := makeRoute(2, nil, nil)
	start, end := physicalPosition(1, nil), physicalPosition(2, nil)
	rangeWithin := &cluster.PhysicalKeyRange{Start: start, End: end}
	data := &cluster.ScanResponse{}
	for i := range 8 {
		data.Records = append(data.Records, &pb.Record{Key: []byte{byte(i)}, Value: make([]byte, maxValueBytes)})
	}
	page, err := scanPage(1, start, end, scanCursor{position: start}, route, rangeWithin, data)
	if err != nil || len(page.Records) != 7 || proto.Size(page) > MaxMessageBytes {
		t.Fatalf("oversized supplied page was not truncated safely: %v", err)
	}
	next, err := parseScanCursor(page.NextPageToken, 1, start, end)
	if err != nil || !next.exclusive || !bytes.Equal(next.position, physicalPosition(1, page.Records[len(page.Records)-1].Key)) {
		t.Fatalf("cursor did not preserve the last delivered position: %+v, %v", next, err)
	}
}

func TestMultiShardApplyPreservesOriginalCheckIndexes(t *testing.T) {
	route := makeRoute(2, nil, physicalPosition(1, []byte("m")))
	input := &pb.ApplyRequest{
		KeyspaceId: 1,
		Checks: []*pb.Check{
			{Key: []byte("p"), Condition: &pb.Check_Existence{Existence: pb.Existence_EXISTENCE_ABSENT}},
			{Key: []byte("a"), Condition: &pb.Check_Existence{Existence: pb.Existence_EXISTENCE_PRESENT}},
		},
		Mutations: []*pb.Mutation{{Key: []byte("b"), Operation: &pb.Mutation_PutValue{}}},
	}
	h := &Handler{routes: testRouter{shardRoutes: []*cluster.ShardRoute{route}}, applyTwoPhase: func(_ context.Context, received *pb.ApplyRequest) (*pb.ApplyResponse, error) {
		if !proto.Equal(received, input) {
			t.Fatalf("request changed during routing: %v", received)
		}
		return &pb.ApplyResponse{Result: &pb.ApplyResponse_ConditionFailed{ConditionFailed: &pb.ConditionFailed{CheckIndex: 0}}}, nil
	}}
	result, err := h.Apply(t.Context(), connect.NewRequest(input))
	if err != nil || result.Msg.GetConditionFailed() == nil {
		t.Fatalf("coordinator result = %v, %v", result, err)
	}
}

type restoredRouter struct {
	testRouter
	restored *cluster.ShardRoute
	clock    uint64
}

func (r restoredRouter) Refresh(context.Context, []byte) (*cluster.ShardRoute, error) {
	return r.restored, nil
}

func (r *restoredRouter) AllocateOnePhaseTimestamps(_ context.Context, expected []byte) (uint64, uint64, error) {
	if !bytes.Equal(expected, r.restored.Target.ClusterIncarnation) {
		return 0, 0, status(connect.CodeFailedPrecondition, "old incarnation")
	}
	r.clock += 2
	return r.clock - 1, r.clock, nil
}

type applyStore struct {
	clusterv1connect.UnimplementedStoreKVServiceHandler
	apply func(*cluster.ApplyRequest) error
}

func (s applyStore) Apply(_ context.Context, request *connect.Request[cluster.ApplyRequest]) (*connect.Response[cluster.ApplyResponse], error) {
	if err := s.apply(request.Msg); err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.ApplyResponse{
		Result: &cluster.ApplyResponse_Response{Response: &pb.ApplyResponse{
			Result: &pb.ApplyResponse_Applied{Applied: &pb.Applied{}},
		}},
	}), nil
}

func TestApplyRefreshesBeforeDispatchWhenTimestampIncarnationChanges(t *testing.T) {
	old := makeRoute(2, nil, nil)
	fresh := makeRoute(2, nil, nil)
	fresh.Target.ClusterIncarnation = []byte("restored")
	dispatches := 0
	h := &Handler{routes: &restoredRouter{
		restored: fresh, testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{old}, store: applyStore{apply: func(req *cluster.ApplyRequest) error {
			dispatches++
			if !bytes.Equal(req.Transaction.ClusterIncarnation, fresh.Target.ClusterIncarnation) {
				t.Fatal("Apply dispatched with a stale transaction incarnation")
			}
			return nil
		}}},
	}}
	reply, err := h.Apply(t.Context(), connect.NewRequest(&pb.ApplyRequest{
		KeyspaceId: 1, Mutations: []*pb.Mutation{{Key: []byte("x"), Operation: &pb.Mutation_PutValue{}}},
	}))
	if err != nil || reply.Msg.GetApplied() == nil || dispatches != 1 {
		t.Fatalf("first Apply after restore = %v, %v, dispatches %d", reply, err, dispatches)
	}
}

type onePhaseFixtureRouter struct {
	testRouter
	reserve func() (uint64, uint64, error)
	status  func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error)
}

func (r onePhaseFixtureRouter) AllocateOnePhaseTimestamps(context.Context, []byte) (uint64, uint64, error) {
	return r.reserve()
}

func (r onePhaseFixtureRouter) TransactionClient(*cluster.ShardReplica) (clusterv1connect.TransactionServiceClient, error) {
	return transactionStore{status: r.status}, nil
}

func TestOnePhasePairTimeoutPreservesApplyDispatchBoundary(t *testing.T) {
	for _, afterDispatch := range []bool{false, true} {
		name := "lost allocation response"
		if afterDispatch {
			name = "lost mutation response"
		}
		t.Run(name, func(t *testing.T) {
			var reservations, dispatches, lookups int
			var dispatched *cluster.TxnRef
			r := onePhaseFixtureRouter{
				testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{makeRoute(2, nil, nil)}, store: applyStore{apply: func(req *cluster.ApplyRequest) error {
					dispatches++
					dispatched = proto.CloneOf(req.Transaction)
					if req.ProposedCommitTs != req.Transaction.StartTs+1 {
						t.Fatalf("dispatch did not preserve the adjacent allocation: %v", req)
					}
					if afterDispatch {
						return context.DeadlineExceeded
					}
					return nil
				}}},
				reserve: func() (uint64, uint64, error) {
					reservations++
					if reservations == 1 && !afterDispatch {
						return 0, 0, context.DeadlineExceeded
					}
					start := 2*uint64(reservations) - 1
					return start, start + 1, nil
				},
				status: func(req *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
					lookups++
					if !proto.Equal(req.Transaction, dispatched) {
						t.Fatalf("reconciliation used a different transaction: %v, want %v", req.Transaction, dispatched)
					}
					decision := committed(dispatched.StartTs + 1)
					decision.OnePhaseResult = &pb.ApplyResponse{Result: &pb.ApplyResponse_Applied{Applied: new(pb.Applied)}}
					return decision, nil
				},
			}
			h := &Handler{routes: r, coordinatorID: "gateway"}
			response, err := h.Apply(t.Context(), connect.NewRequest(&pb.ApplyRequest{
				KeyspaceId: 1, Mutations: []*pb.Mutation{{Key: []byte("x"), Operation: &pb.Mutation_PutValue{}}},
			}))
			if err != nil || response.Msg.GetApplied() == nil || dispatches != 1 {
				t.Fatalf("Apply returned %v, %v after %d dispatches", response, err, dispatches)
			}
			if afterDispatch && (reservations != 1 || lookups != 1 || dispatched.StartTs != 1) {
				t.Fatalf("lost mutation response changed the dispatched identity: reservations=%d lookups=%d start=%d", reservations, lookups, dispatched.StartTs)
			}
			if !afterDispatch && (reservations != 2 || lookups != 0 || dispatched.StartTs != 3) {
				t.Fatalf("lost allocation response crossed the mutation boundary: reservations=%d lookups=%d start=%d", reservations, lookups, dispatched.StartTs)
			}
		})
	}
}
