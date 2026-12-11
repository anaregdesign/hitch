package kv

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

type mergeTransitionRouter struct {
	routes
	cachedRight *cluster.ShardRoute
	mergedLeft  *cluster.ShardRoute
	store       Replica
	refreshes   atomic.Int32
}

func (r *mergeTransitionRouter) Lookup(_ context.Context, _ []byte) (*cluster.ShardRoute, error) {
	return r.cachedRight, nil
}

func (r *mergeTransitionRouter) Refresh(_ context.Context, _ []byte) (*cluster.ShardRoute, error) {
	// First Refresh arrives while FENCE_MERGE_SOURCE is committed on Shard 3
	// but before Catalog publishes ABSORB_MERGE_SOURCE on Shard 2; second
	// Refresh sees merged Shard 2.
	if r.refreshes.Add(1) < 2 {
		return r.cachedRight, nil
	}
	return r.mergedLeft, nil
}

func (r *mergeTransitionRouter) Replica(*cluster.ShardReplica) (Replica, error) {
	return r.store, nil
}

func (*mergeTransitionRouter) ObserveRouteHint(*cluster.ShardRoute)     {}
func (*mergeTransitionRouter) ObserveLeaderHint(*cluster.ShardRoute, uint64) {}

type mergeTransitionStore struct {
	Replica
	get   func(*cluster.GetRequest) (*cluster.GetResponse, error)
	apply func(*cluster.ApplyRequest) (*cluster.ApplyResponse, error)
}

func (s mergeTransitionStore) Get(_ context.Context, req *cluster.GetRequest) (*cluster.GetResponse, error) {
	return s.get(req)
}

func (s mergeTransitionStore) Apply(_ context.Context, req *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
	return s.apply(req)
}

func TestMergeTransitionRetriesUntilCatalogPublishesAbsorbedRoute(t *testing.T) {
	boundary := physicalPosition("default", []byte("m"))
	fencedRight := makeRoute(3, boundary, nil)
	mergedLeft := makeRoute(2, nil, nil)
	mergedLeft.Target.RangeEpoch = 2

	fencedErr := &Failure{
		Code:         CodeFailedPrecondition,
		StoreReplied: true,
		Routing: &cluster.RoutingFailure{
			Reason: cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET,
			// Merge-fenced shards intentionally omit RouteHint so clients re-query Catalog.
		},
		Cause: errors.New("merge source fenced"),
	}

	t.Run("Get", func(t *testing.T) {
		router := &mergeTransitionRouter{
			cachedRight: fencedRight,
			mergedLeft:  mergedLeft,
			store: mergeTransitionStore{
				get: func(req *cluster.GetRequest) (*cluster.GetResponse, error) {
					if req.Target.ShardId == 3 {
						return nil, fencedErr
					}
					return &cluster.GetResponse{
						Response: &pb.GetResponse{Record: &pb.Record{
							Key: req.Request.Key, Value: []byte("merged-val"), Revision: []byte{1},
						}},
					}, nil
				},
			},
		}
		coord := New(router, "test-coord")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()

		got, err := coord.Get(ctx, &pb.GetRequest{Keyspace: "default", Key: []byte("z-key")})
		if err != nil {
			t.Fatalf("Get across merge publication window failed: %v", err)
		}
		if string(got.GetRecord().GetValue()) != "merged-val" || router.refreshes.Load() < 2 {
			t.Fatalf("Get = %v, refreshes = %d", got, router.refreshes.Load())
		}
	})

	t.Run("ApplyOnePhase", func(t *testing.T) {
		router := &mergeTransitionRouter{
			cachedRight: fencedRight,
			mergedLeft:  mergedLeft,
			store: mergeTransitionStore{
				apply: func(req *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
					if req.Target.ShardId == 3 {
						return nil, fencedErr
					}
					return &cluster.ApplyResponse{
						Result: &cluster.ApplyResponse_Response{Response: &pb.ApplyResponse{
							Result: &pb.ApplyResponse_Applied{Applied: &pb.Applied{}},
						}},
					}, nil
				},
			},
		}
		coord := New(router, "test-coord")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()

		applied, err := coord.Apply(ctx, &pb.ApplyRequest{
			Keyspace:  "default",
			Mutations: []*pb.Mutation{{Key: []byte("z-key"), Operation: &pb.Mutation_PutValue{PutValue: []byte("v2")}}},
		})
		if err != nil || applied.GetApplied() == nil {
			t.Fatalf("Apply across merge publication window = %v, %v", applied, err)
		}
		if router.refreshes.Load() < 2 {
			t.Fatalf("expected >= 2 Catalog refreshes across merge window, got %d", router.refreshes.Load())
		}
	})
}
