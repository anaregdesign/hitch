package kv

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestPrimaryBatchSecondaryResolution(t *testing.T) {
	for _, mode := range []struct {
		name         string
		limit        int
		primaryFirst bool
	}{
		{"serial", 1, false},
		{"primary_first", 8, true},
		{"concurrent", 8, false},
	} {
		for _, scenario := range []string{"guards", "mutations", "rollback", "condition", "unknown", "single_batch"} {
			t.Run(mode.name+"/"+scenario, func(t *testing.T) {
				r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("c")}}
				var ts atomic.Uint64
				r.allocate = func() uint64 { return ts.Add(10) }
				req := secondaryApply("d", "a", "c", "b")
				if scenario == "guards" {
					req.Mutations = nil
				}
				if scenario == "single_batch" {
					req = secondaryApply("b", "a")
				}
				primaryPrepared := make(chan struct{})
				rollback := scenario == "rollback" || scenario == "condition"
				var mu sync.Mutex
				var resolved []string
				store := resolvingSecondaryTestStore{
					secondaryTestStore: secondaryTestStore{
						transactionStore: transactionStore{
							finish: func(f *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
								switch scenario {
								case "unknown":
									return &cluster.PrimaryStatus{}, nil
								case "rollback", "condition":
									return rolledBack(), nil
								}
								return committed(f.GetCommit().GetCommitTs()), nil
							},
							status: func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
								return &cluster.PrimaryStatus{}, nil
							},
						},
						send: func(_ context.Context, p *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
							if p.Primary != nil {
								if string(p.Transaction.PrimaryKey) != "a" || len(p.WriteSet.Checks) != 2 {
									t.Errorf("primary group = %v", p)
								}
								close(primaryPrepared)
							} else if scenario == "condition" {
								<-primaryPrepared
								return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_ConditionFailed{
									ConditionFailed: &pb.ConditionFailed{CheckIndex: 2}}}, nil
							}
							return prepared(11), nil
						},
					},
					resolve: func(_ context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
						mu.Lock()
						defer mu.Unlock()
						for _, entry := range req.Entries {
							status := entry.PushedPrimaryStatus
							if rollback && status.GetRolledBack() == nil || !rollback && status.GetCommitted().GetCommitTs() != 20 {
								t.Errorf("wrong terminal status: %v", entry)
							}
							for _, key := range entry.Keys {
								if (string(key) == "b") != (req.Target.ShardId == 2) {
									t.Errorf("wrong resolution shard: %v", req)
								}
								resolved = append(resolved, string(key))
							}
						}
						return &cluster.ResolveLocksResponse{}, nil
					},
				}
				h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
				t.Cleanup(h.Close)
				h.SetParallelSecondaryPrewriteLimit(mode.limit)
				resp, err := h.coordinateTwoPhaseApplyMode(t.Context(), req, false, mode.primaryFirst)
				mu.Lock()
				defer mu.Unlock()
				slices.Sort(resolved)
				want := []string{"b", "c", "d"}
				switch scenario {
				case "unknown":
					if f := failureOf(err); f == nil || f.Reason != pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
						t.Fatalf("lost uncertain outcome: %v, %v", resp, err)
					}
					want = nil
				case "rollback":
					if f := failureOf(err); f == nil || f.Code != CodeAborted {
						t.Fatalf("missing rollback: %v, %v", resp, err)
					}
				case "condition":
					if err != nil || resp.GetConditionFailed().GetCheckIndex() != 2 {
						t.Fatalf("lost condition: %v, %v", resp, err)
					}
				default:
					if err != nil || resp.GetApplied() == nil {
						t.Fatalf("missing commit: %v, %v", resp, err)
					}
					if scenario == "single_batch" {
						want = []string{"b"}
					}
				}
				if !slices.Equal(resolved, want) {
					t.Fatalf("resolved before return = %q, want %q", resolved, want)
				}
			})
		}
	}
}

// A slow push must neither race a healthy caller's next write nor convert
// a durable decision into an uncertain outcome when the cleanup budget ends.
func TestSecondaryResolutionBudget(t *testing.T) {
	for _, delay := range []time.Duration{5 * time.Millisecond, time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("c")}}
				var ts atomic.Uint64
				r.allocate = func() uint64 { return ts.Add(10) }
				store := resolvingSecondaryTestStore{
					secondaryTestStore: secondaryTestStore{
						transactionStore: transactionStore{finish: func(*cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
							return committed(20), nil
						}},
						send: func(context.Context, *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
							return prepared(11), nil
						},
					},
					resolve: func(ctx context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
						select {
						case <-time.After(delay):
							return &cluster.ResolveLocksResponse{}, nil
						case <-ctx.Done():
							entry := req.Entries[0]
							if string(entry.Transaction.PrimaryKey) != "a" || string(entry.Keys[0]) == "!" {
								t.Errorf("queued cleanup used recycled request bytes: %v", entry)
							}
							return nil, ctx.Err()
						}
					},
				}
				h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
				defer h.Close()
				h.SetParallelSecondaryPrewriteLimit(8)
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				start := time.Now()
				req := secondaryApply("a", "b", "c")
				reply, err := h.coordinateTwoPhaseApply(ctx, req, false)
				for _, check := range req.Checks {
					check.Key[0] = '!'
				}
				if elapsed := time.Since(start); err != nil || reply.GetApplied() == nil || elapsed != min(delay, 50*time.Millisecond) {
					t.Fatalf("commit = %v, %v after %v", reply, err, elapsed)
				}
			})
		})
	}
}

func TestSavedApplyResumesSecondaryResolution(t *testing.T) {
	for _, mode := range []string{"commit", "rollback", "commit_wins_rollback"} {
		t.Run(mode, func(t *testing.T) {
			r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("c")}, allocate: func() uint64 { return 10 }}
			terminal := committed(20)
			if mode == "rollback" {
				terminal = rolledBack()
			}
			status := terminal
			var resolved []string
			var mu sync.Mutex
			store := resolvingSecondaryTestStore{
				secondaryTestStore: secondaryTestStore{
					transactionStore: transactionStore{
						status: func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) { return status, nil },
						finish: func(f *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
							if mode != "commit_wins_rollback" || f.GetRollback() == nil {
								t.Errorf("unexpected finish: %v", f)
							}
							return terminal, nil
						},
					},
					send: func(context.Context, *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
						if mode != "commit_wins_rollback" {
							t.Error("re-prepared a terminal operation")
						}
						return nil, &Failure{Code: CodeAborted, Reason: pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT, StoreReplied: true, Cause: context.Canceled}
					},
				},
				resolve: func(_ context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
					mu.Lock()
					defer mu.Unlock()
					for _, entry := range req.Entries {
						if !bytes.Equal(entry.Transaction.PrimaryKey, []byte("a")) || entry.PushedPrimaryStatus != terminal {
							t.Errorf("did not push winning status: %v", entry)
						}
						for _, k := range entry.Keys {
							resolved = append(resolved, string(k))
						}
					}
					return &cluster.ResolveLocksResponse{}, nil
				},
			}
			h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
			t.Cleanup(h.Close)
			saved, err := h.PrepareApply(t.Context(), secondaryApply("c", "b", "a"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.LookupApply(t.Context(), saved); (err != nil) != (mode == "rollback") {
				t.Fatalf("LookupApply returned %v", err)
			}
			if mode == "commit_wins_rollback" {
				status = &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Pending{Pending: &cluster.Pending{}}}
			}
			resp, err := h.Apply(t.Context(), saved)
			if (err != nil) != (mode == "rollback") || (resp.GetApplied() != nil) != (mode != "rollback") {
				t.Fatalf("saved result: %v, %v", resp, err)
			}
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(resolved)
			if !slices.Equal(resolved, []string{"b", "c"}) {
				t.Fatalf("LookupApply and Apply resolved %q, want one push per secondary", resolved)
			}
		})
	}
}

func TestRollbackCleanupBudgetWhileWorkerBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("c")}}
		var calls atomic.Int32
		store := resolvingSecondaryTestStore{resolve: func(ctx context.Context, _ *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
			calls.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
		defer h.Close()
		ref := &cluster.TxnRef{Keyspace: "default", PrimaryKey: []byte("a"), ClusterIncarnation: r.shardRoutes[0].Target.ClusterIncarnation, StartTs: 10}
		batches := []prewriteBatch{{keys: []transactionKey{{logical: []byte("b")}}}, {keys: []transactionKey{{logical: []byte("c")}}}}
		start := time.Now()
		h.resolveSecondaries(t.Context(), ref, rolledBack(), batches)
		if elapsed := time.Since(start); elapsed != 200*time.Millisecond || calls.Load() != 1 {
			t.Fatalf("rollback tried %d pushes in %v", calls.Load(), elapsed)
		}
	})
}

func TestSecondaryResolutionRetriesUnavailableLeader(t *testing.T) {
	for _, status := range []*cluster.PrimaryStatus{committed(20), rolledBack()} {
		r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes()}}
		route := r.shardRoutes[0]
		route.Replicas = append(route.Replicas, &cluster.ShardReplica{ReplicaId: 2})
		var calls []uint64
		probe := &finishRouteProbe{routes: r, replica: func(replica *cluster.ShardReplica) (Replica, error) {
			return resolvingSecondaryTestStore{resolve: func(_ context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
				calls = append(calls, replica.ReplicaId)
				if req.Entries[0].PushedPrimaryStatus != status || string(req.Entries[0].Keys[0]) != "b" {
					t.Errorf("retry changed resolution: %v", req)
				}
				if replica.ReplicaId == 1 {
					return nil, unavailable(t.Context())
				}
				return &cluster.ResolveLocksResponse{}, nil
			}}, nil
		}}
		h := New(probe, "coordinator")
		ref := &cluster.TxnRef{Keyspace: "default", PrimaryKey: []byte("a"), ClusterIncarnation: route.Target.ClusterIncarnation, StartTs: 10}
		h.resolveSecondaries(t.Context(), ref, status, []prewriteBatch{{keys: []transactionKey{{logical: []byte("b")}}, route: route}})
		h.Close()
		if !slices.Equal(calls, []uint64{1, 2}) || probe.leader != 2 {
			t.Fatalf("resolution attempts %v, leader %d", calls, probe.leader)
		}
	}
}

func TestSecondaryResolutionRegroupsPrimaryBatchAfterSplit(t *testing.T) {
	for _, status := range []*cluster.PrimaryStatus{committed(20), rolledBack()} {
		old := secondaryTestRoutes()[0]
		r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("c")}}
		r.shardRoutes[0].Target.RangeEpoch++
		var resolved []string
		store := resolvingSecondaryTestStore{resolve: func(_ context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
			if req.Target == old.Target {
				return nil, finishRoutingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, r.shardRoutes[0])
			}
			entry := req.Entries[0]
			if len(entry.Keys) != 1 || string(entry.Keys[0]) != map[uint64]string{2: "b", 3: "c"}[req.Target.ShardId] || entry.PushedPrimaryStatus != status {
				t.Errorf("wrong split resolution: %v", req)
			}
			resolved = append(resolved, string(entry.Keys[0]))
			return &cluster.ResolveLocksResponse{}, nil
		}}
		h := New(secondaryTestRouter{transactionRouter: r, store: store}, "coordinator")
		ref := &cluster.TxnRef{Keyspace: "default", PrimaryKey: []byte("a"), ClusterIncarnation: old.Target.ClusterIncarnation, StartTs: 10}
		batch := prewriteBatch{keys: []transactionKey{{logical: []byte("b")}, {logical: []byte("c")}}, route: old}
		h.resolveSecondaries(t.Context(), ref, status, []prewriteBatch{batch})
		h.Close()
		if !slices.Equal(resolved, []string{"b", "c"}) {
			t.Fatalf("resolved after split = %v", resolved)
		}
	}
}

func TestAmbiguousPrimaryPrewriteRequiresRollbackAfterLookupRejection(t *testing.T) {
	r := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("c")}, allocate: func() uint64 { return 10 }}
	var rejectRefresh, rollback, resolved bool
	store := resolvingSecondaryTestStore{
		secondaryTestStore: secondaryTestStore{
			transactionStore: transactionStore{finish: func(f *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
				rollback = f.GetRollback() != nil
				return rolledBack(), nil
			}},
			send: func(context.Context, *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				rejectRefresh = true
				return nil, context.DeadlineExceeded
			},
		},
		resolve: func(_ context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
			entry := req.Entries[0]
			resolved = rollback && entry.PushedPrimaryStatus.GetRolledBack() != nil && len(entry.Keys) == 1 && string(entry.Keys[0]) == "b"
			return &cluster.ResolveLocksResponse{}, nil
		},
	}
	rejection := &Failure{Code: CodePermissionDenied, StoreReplied: true, Cause: context.Canceled}
	h := New(secondaryTestRouter{transactionRouter: r, store: store, lookup: func(ctx context.Context, key []byte) (*cluster.ShardRoute, error) {
		if rejectRefresh {
			rejectRefresh = false
			return nil, rejection
		}
		return r.Lookup(ctx, key)
	}}, "coordinator")
	defer h.Close()
	_, err := h.coordinateTwoPhaseApplyMode(t.Context(), secondaryApply("b", "a", "c"), false, true)
	if err != rejection || !resolved {
		t.Fatalf("ambiguous prewrite dropped: %v, rollback=%t resolved=%t", err, rollback, resolved)
	}
}
