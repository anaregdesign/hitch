package routing

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
)

type catalogFixture struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	lookup      func(context.Context, []byte) (*cluster.ShardRoute, error)
	allocate    func() *cluster.AllocateTimestampResponse
	allocateErr func(context.Context) (*cluster.AllocateTimestampResponse, error)
}

func (f *catalogFixture) LookupShard(ctx context.Context, req *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
	route, err := f.lookup(ctx, req.Msg.GetPhysicalKey())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.LookupShardResponse{Route: route}), nil
}

func (f *catalogFixture) AllocateTimestamp(ctx context.Context, _ *connect.Request[cluster.AllocateTimestampRequest]) (*connect.Response[cluster.AllocateTimestampResponse], error) {
	if f.allocateErr != nil {
		value, err := f.allocateErr(ctx)
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(value), nil
	}
	return connect.NewResponse(f.allocate()), nil
}

func serveCatalog(t *testing.T, fixture *catalogFixture) *httptest.Server {
	t.Helper()
	_, handler := clusterv1connect.NewPlacementServiceHandler(fixture)
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	return server
}

func position(suffix byte) []byte { return []byte{'d', 'e', 'f', 'a', 'u', 'l', 't', 0, suffix} }

func testRoute(id, epoch uint64, incarnation string, start, end []byte) *cluster.ShardRoute {
	return &cluster.ShardRoute{
		Target: &cluster.ShardTarget{
			ShardId: id, RangeEpoch: epoch, MembershipVersion: 1, ClusterIncarnation: []byte(incarnation),
		},
		Range: &cluster.PhysicalKeyRange{Start: start, End: end},
		Replicas: []*cluster.ShardReplica{
			{ReplicaId: 2, Store: &cluster.StoreEndpoint{StoreId: 2, Origin: "https://store-two:8443"}},
			{ReplicaId: 1, Store: &cluster.StoreEndpoint{StoreId: 1, Origin: "https://store-one:8443"}},
			{ReplicaId: 3, Store: &cluster.StoreEndpoint{StoreId: 3, Origin: "https://store-three:8443"}, Learner: true},
		},
		LeaderReplicaId: 3, // A learner is not valid even as a hint.
	}
}

func newFixtureRouter(t *testing.T, servers ...*httptest.Server) *Router {
	t.Helper()
	var endpoints []*cluster.StoreEndpoint
	for i, server := range servers {
		endpoints = append(endpoints, &cluster.StoreEndpoint{StoreId: uint64(i + 1), Origin: server.URL})
	}
	router, err := New(endpoints, func(id uint64, origin string) (*http.Client, error) {
		if servers[id-1].URL != origin {
			t.Error("transport factory was called with the wrong Store origin")
		}
		return servers[id-1].Client(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	return router
}

type workloadReadFixture struct {
	clusterv1connect.UnimplementedStoreKVServiceHandler
	get func(*connect.Request[cluster.GetRequest]) (*connect.Response[cluster.GetResponse], error)
}

func (s workloadReadFixture) Get(_ context.Context, req *connect.Request[cluster.GetRequest]) (*connect.Response[cluster.GetResponse], error) {
	return s.get(req)
}

func TestReplicaWorkloadAttemptSeparatesRoutingFromAmbiguousReadRetry(t *testing.T) {
	redirect := connect.NewError(connect.CodeFailedPrecondition, errors.New("not leader"))
	detail, err := connect.NewErrorDetail(&cluster.RoutingFailure{Reason: cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER})
	if err != nil {
		t.Fatal(err)
	}
	redirect.AddDetail(detail)
	route := testRoute(2, 1, "workload-test", nil, nil)
	route.Replicas = route.Replicas[1:2]
	route.LeaderReplicaId = 1
	attempts := make(chan string, 4)
	var calls atomic.Int32
	store := workloadReadFixture{get: func(req *connect.Request[cluster.GetRequest]) (*connect.Response[cluster.GetResponse], error) {
		attempts <- req.Header().Get("Hitch-Workload-Attempt")
		switch calls.Add(1) {
		case 1:
			return nil, redirect
		case 2:
			return nil, connect.NewError(connect.CodeDeadlineExceeded, errors.New("ambiguous read"))
		default:
			return connect.NewResponse(&cluster.GetResponse{Response: &pb.GetResponse{}}), nil
		}
	}}
	mux := http.NewServeMux()
	mux.Handle(clusterv1connect.NewPlacementServiceHandler(&catalogFixture{lookup: func(context.Context, []byte) (*cluster.ShardRoute, error) {
		return route, nil
	}}))
	mux.Handle(clusterv1connect.NewStoreKVServiceHandler(store))
	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)
	route.Replicas[0].Store.Origin = server.URL
	h := kv.New(newFixtureRouter(t, server), "workload-test")
	if _, err := h.Get(t.Context(), &pb.GetRequest{Keyspace: "default", Key: []byte("work")}); err != nil {
		t.Fatal(err)
	}
	got := make([]string, len(attempts))
	for i := range got {
		got[i] = <-attempts
	}
	if !slices.Equal(got, []string{"first", "first", "retry"}) {
		t.Fatalf("read workload attribution = %v", got)
	}
}

func TestRefreshReplacesOverlappingRouteAndInvalidatesOldIncarnation(t *testing.T) {
	var state atomic.Int32
	var lookups atomic.Int32
	f := &catalogFixture{lookup: func(_ context.Context, key []byte) (*cluster.ShardRoute, error) {
		lookups.Add(1)
		switch state.Load() {
		case 0:
			return testRoute(2, 1, "old", nil, nil), nil
		case 1:
			if bytes.Compare(key, position('m')) < 0 {
				return testRoute(2, 2, "old", nil, position('m')), nil
			}
			return testRoute(9, 1, "old", position('m'), nil), nil
		default:
			if bytes.Compare(key, position('m')) < 0 {
				return testRoute(2, 2, "new", nil, position('m')), nil
			}
			return testRoute(9, 1, "new", position('m'), nil), nil
		}
	}, allocate: func() *cluster.AllocateTimestampResponse {
		return &cluster.AllocateTimestampResponse{FirstTimestamp: 17, LastTimestamp: 17, ClusterIncarnation: []byte("new")}
	}}
	router := newFixtureRouter(t, serveCatalog(t, f))
	assertRoute(t, router.Lookup, position('z'), 2, "old")
	assertRoute(t, router.Lookup, position('a'), 2, "old")
	if lookups.Load() != 1 {
		t.Fatal("covered range missed the cache")
	}
	state.Store(1)
	assertRoute(t, router.Refresh, position('z'), 9, "old")
	assertRoute(t, router.Lookup, position('a'), 2, "old")
	if lookups.Load() != 3 {
		t.Fatal("child refresh left a stale, overlapping parent cached")
	}
	state.Store(2)
	assertRoute(t, router.Refresh, position('a'), 2, "new")
	assertRoute(t, router.Lookup, position('z'), 9, "new")
	if _, err := router.AllocateTimestamp(t.Context(), []byte("old")); !errors.Is(err, ErrClusterIncarnationChanged) {
		t.Fatalf("old allocation result: %v", err)
	}
	if value, err := router.AllocateTimestamp(t.Context(), []byte("new")); err != nil || value != 17 {
		t.Fatalf("new allocation = %d, %v", value, err)
	}
}

func TestCatalogDeadlinePreservesOpportunityToTryAlternateSeed(t *testing.T) {
	first := serveCatalog(t, &catalogFixture{lookup: func(ctx context.Context, _ []byte) (*cluster.ShardRoute, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	second := serveCatalog(t, &catalogFixture{lookup: func(context.Context, []byte) (*cluster.ShardRoute, error) {
		return testRoute(2, 1, "test", nil, nil), nil
	}})
	router := newFixtureRouter(t, first, second)
	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()
	route, err := router.Lookup(ctx, position('m'))
	if err != nil {
		t.Fatal(err)
	}
	if route.Target.GetShardId() != 2 || router.preferredSeedStore.Load() != 1 {
		t.Fatalf("alternate seed was not selected: %v", route)
	}
	closed, cancelClosed := context.WithCancel(t.Context())
	cancelClosed()
	if _, err := router.Lookup(closed, position('m')); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request read cached route: %v", err)
	}
}

func TestAllocateTimestampSkipsTimedOutAndInvalidSeedReplies(t *testing.T) {
	incarnation := []byte("current")
	first := serveCatalog(t, &catalogFixture{allocateErr: func(ctx context.Context) (*cluster.AllocateTimestampResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	second := serveCatalog(t, &catalogFixture{allocateErr: func(context.Context) (*cluster.AllocateTimestampResponse, error) {
		return &cluster.AllocateTimestampResponse{
			FirstTimestamp: math.MaxUint64, LastTimestamp: math.MaxUint64, ClusterIncarnation: incarnation,
		}, nil
	}})
	third := serveCatalog(t, &catalogFixture{allocateErr: func(context.Context) (*cluster.AllocateTimestampResponse, error) {
		return &cluster.AllocateTimestampResponse{FirstTimestamp: 27, LastTimestamp: 27, ClusterIncarnation: incarnation}, nil
	}})
	router := newFixtureRouter(t, first, second, third)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ts, err := router.AllocateTimestamp(ctx, incarnation)
	if err != nil || ts != 27 || router.preferredSeedStore.Load() != 2 {
		t.Fatalf("allocation did not wait for the first valid timestamp: %d, %v", ts, err)
	}
	ts, err = router.AllocateTimestamp(ctx, []byte("old"))
	if !errors.Is(err, ErrClusterIncarnationChanged) || ts != 0 {
		t.Fatalf("allocation accepted a different incarnation: %d, %v", ts, err)
	}
}

func TestCatalogResourceExhaustedReturnsEffectFreeBusyWithoutPollingFollowers(t *testing.T) {
	incarnation := []byte("current")
	var followerCalls int
	leader := serveCatalog(t, &catalogFixture{allocateErr: func(context.Context) (*cluster.AllocateTimestampResponse, error) {
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("catalog proposal queue full"))
	}})
	follower := serveCatalog(t, &catalogFixture{allocateErr: func(context.Context) (*cluster.AllocateTimestampResponse, error) {
		followerCalls++
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("not catalog leader"))
	}})
	router := newFixtureRouter(t, leader, follower)
	_, err := router.AllocateTimestamp(t.Context(), incarnation)
	var failure *kv.Failure
	if !errors.As(err, &failure) || failure.Code != kv.CodeResourceExhausted || !failure.StoreReplied {
		t.Fatalf("AllocateTimestamp error = %v, want effect-free CodeResourceExhausted", err)
	}
	if followerCalls != 0 {
		t.Fatalf("resource_exhausted on leader polled %d follower seeds", followerCalls)
	}
}

func TestMetricsDistinguishLogicalCatalogCallsFromSeedAttemptsAndCacheHits(t *testing.T) {
	first := serveCatalog(t, &catalogFixture{lookup: func(context.Context, []byte) (*cluster.ShardRoute, error) {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("seed offline"))
	}})
	second := serveCatalog(t, &catalogFixture{
		lookup: func(context.Context, []byte) (*cluster.ShardRoute, error) {
			return testRoute(2, 1, "test", nil, nil), nil
		},
		allocate: func() *cluster.AllocateTimestampResponse {
			return &cluster.AllocateTimestampResponse{FirstTimestamp: 8, LastTimestamp: 8, ClusterIncarnation: []byte("test")}
		},
	})
	router := newFixtureRouter(t, first, second)
	samples := make(map[string]int)
	router.SetObservers(Observers{
		InterceptStore: connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
			return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
				reply, err := next(ctx, request)
				result := "ok"
				if err != nil {
					result = connect.CodeOf(err).String()
				}
				samples["rpc "+request.Spec().Procedure+" "+result]++
				return reply, err
			}
		}),
		Catalog: func(operation string, _ time.Duration, result string) {
			samples["catalog "+operation+" "+result]++
		},
		RouteCache:   func(result string) { samples["cache "+result]++ },
		RouteRefresh: func() { samples["refresh"]++ },
	})
	assertRoute(t, router.Lookup, position('a'), 2, "test")
	assertRoute(t, router.Lookup, position('b'), 2, "test")
	assertRoute(t, router.Refresh, position('c'), 2, "test")
	if _, err := router.AllocateTimestamp(t.Context(), []byte("test")); err != nil {
		t.Fatal(err)
	}
	if _, err := router.AllocateTimestamp(t.Context(), []byte("old")); !errors.Is(err, ErrClusterIncarnationChanged) {
		t.Fatalf("unexpected allocation result: %v", err)
	}
	for sample, want := range map[string]int{
		"cache hit":                     1,
		"cache miss":                    1,
		"refresh":                       2,
		"catalog lookup_shard ok":       2,
		"catalog allocate_timestamp ok": 1,
		"catalog allocate_timestamp incarnation_changed":                                1,
		"rpc " + clusterv1connect.PlacementServiceLookupShardProcedure + " ok":          2,
		"rpc " + clusterv1connect.PlacementServiceLookupShardProcedure + " unavailable": 1,
		"rpc " + clusterv1connect.PlacementServiceAllocateTimestampProcedure + " ok":    2,
	} {
		if samples[sample] != want {
			t.Errorf("metric %s = %d, want %d", sample, samples[sample], want)
		}
	}

}

func TestLeaderHintsCannotReplaceRoutingAuthority(t *testing.T) {
	server := serveCatalog(t, &catalogFixture{lookup: func(context.Context, []byte) (*cluster.ShardRoute, error) {
		return testRoute(2, 1, "test", nil, nil), nil
	}})
	router := newFixtureRouter(t, server)
	route := assertRoute(t, router.Lookup, position('q'), 2, "test")
	if route.LeaderReplicaId != 0 {
		t.Fatal("returned learner as leader")
	}
	hint := testRoute(2, 2, "test", nil, nil)
	hint.LeaderReplicaId = 2
	router.ObserveRouteHint(hint)
	still := assertRoute(t, router.Lookup, position('q'), 2, "test")
	if still.LeaderReplicaId != 0 || still.Target.RangeEpoch != 1 {
		t.Fatal("hint changed newer route authority")
	}
	router.ObserveLeaderHint(route, 2)
	known := assertRoute(t, router.Lookup, position('q'), 2, "test")
	if known.LeaderReplicaId != 2 {
		t.Fatalf("cached leader = %d, want the voter hint 2", known.LeaderReplicaId)
	}
}

func assertRoute(t *testing.T, lookup func(context.Context, []byte) (*cluster.ShardRoute, error), key []byte, shard uint64, incarnation string) *cluster.ShardRoute {
	t.Helper()
	route, err := lookup(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if route.Target.GetShardId() != shard || !bytes.Equal(route.Target.GetClusterIncarnation(), []byte(incarnation)) {
		t.Fatalf("route = %v, want shard %d in %q", route, shard, incarnation)
	}
	return route
}

func TestValidPhysicalPositionEnforcesStringKeyspaceGrammar(t *testing.T) {
	for _, valid := range [][]byte{
		[]byte("0\x00"),
		[]byte("a\x00x"),
		[]byte("app-2/v1.0_beta\x00\x00\xff"),
	} {
		if !validPhysicalPosition(valid) {
			t.Fatalf("validPhysicalPosition(%x) = false, want true", valid)
		}
	}
	for _, invalid := range [][]byte{
		nil,
		{},
		[]byte("default"),
		[]byte("default\x01"),
		[]byte("-bad\x00x"),
		append(bytes.Repeat([]byte{'a'}, 65), 0),
		append([]byte("default\x00"), make([]byte, 16*1024+1)...),
	} {
		if validPhysicalPosition(invalid) {
			t.Fatalf("validPhysicalPosition(%x) = true, want false", invalid)
		}
	}
}
