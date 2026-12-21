package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

// Topology balancing can transfer leadership between Apply and Get. Refresh
// the client on each read and retry only an explicit NOT_LEADER response.
func (f *qualificationCluster) checkCachePoolValue(group uint64, keyspace string, key, want []byte) {
	f.t.Helper()
	f.wait(fmt.Sprintf("read %s/%s from the current leader", keyspace, key), func() bool {
		leader := f.leader(group)
		client := clusterv1connect.NewStoreKVServiceClient(f.client(leader, f.writer), leader.origin)
		resp, err := client.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
			Target:  leader.node.localReplica(group).shardState.Target(),
			Request: &kv.GetRequest{Keyspace: keyspace, Key: key},
		}))
		if err != nil {
			var rpc *connect.Error
			if errors.As(err, &rpc) && rpc.Code() == connect.CodeFailedPrecondition {
				for _, detail := range rpc.Details() {
					value, _ := detail.Value()
					if failure, ok := value.(*cluster.RoutingFailure); ok && failure.GetReason() == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
						return false
					}
				}
			}
			f.t.Fatalf("Get(%s/%q): %v", keyspace, key, err)
		}
		if got := resp.Msg.GetResponse().GetRecord().GetValue(); !bytes.Equal(got, want) {
			f.t.Fatalf("Get(%s/%q): value mismatch, got %d bytes, want %d", keyspace, key, len(got), len(want))
		}
		return true
	})
}

func TestPillar4CachePoolDecouplesMaxRecordBytesAndExportsMetrics(t *testing.T) {
	ensureTestPKI(t)
	// Set HITCH_STORE_TARP_MEMORY_BUDGET_BYTES = 512 KiB per Store:
	// - 16x smaller than MVCC MaxRecordBytes (8 MiB)
	// - clean value sub-budget (384 KiB) is smaller than a single MaxValueBytes (512 KiB) value!
	const tinyBudget = 512 << 10
	f := newQualificationCluster(t, "off", false, "secondary:")
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].cfg.TarpMemoryBudgetBytes = tinyBudget
		f.start(id)
	}
	f.balanceLeaders()

	const group = 2
	leader := f.leader(group)
	target := leader.node.localReplica(group).shardState.Target()

	// Single-key MaxValueBytes (512 KiB > ValueBudgetBytes = 384 KiB) + multi-key 3 MiB 1PC Apply (> 6x TotalBudgetBytes).
	mutations := make([]*kv.Mutation, 0, 6)
	for i := range 6 {
		mutations = append(mutations, &kv.Mutation{
			Key:       []byte(fmt.Sprintf("large-record-%02d", i)),
			Operation: &kv.Mutation_PutValue{PutValue: bytes.Repeat([]byte{byte(0x30 + i)}, mvcc.MaxValueBytes)},
		})
	}
	req := &cluster.ApplyRequest{
		Target: target,
		Request: &kv.ApplyRequest{
			Keyspace:  "default",
			Mutations: mutations,
		},
		Transaction: &cluster.TxnRef{
			ClusterIncarnation: target.ClusterIncarnation,
			Keyspace:           "default",
			PrimaryKey:         mutations[0].Key,
			AttemptId:          bytes.Repeat([]byte{0x91}, 16),
			CoordinatorId:      "test-coordinator",
		},
	}
	f.apply(group, req)

	// An acknowledged Apply can still be draining to Tarp. Separate the
	// cache samples from backlog admission on every voter, including after
	// small writes. A failed or stalled flush must still fail this test.
	for i := range 24 {
		applied := f.leader(group).node.localReplica(group).shardState.Applied()
		f.wait(fmt.Sprintf("cache test write before sample %d to persist", i), func() bool {
			for id := 1; id <= 3; id++ {
				m := f.stores[id].node.localReplica(group).shardState
				if m.Applied() < applied {
					return false
				}
				debt := m.PersistenceDebt()
				if debt.Failed {
					t.Fatalf("Store %d failed to persist a cache test write", id)
				}
				if debt.Frames != 0 {
					return false
				}
			}
			return true
		})

		smallKey := []byte(fmt.Sprintf("small-record-%02d", i))
		f.apply(group, f.onePhase(target, smallKey, bytes.Repeat([]byte{byte(i + 1)}, 8<<10)))
	}
	for _, mutation := range mutations {
		f.checkCachePoolValue(group, "default", mutation.Key, mutation.GetPutValue())
	}
	for range 2 {
		for i := range 8 {
			smallKey := []byte(fmt.Sprintf("small-record-%02d", i))
			f.checkCachePoolValue(group, "default", smallKey, bytes.Repeat([]byte{byte(i + 1)}, 8<<10))
		}
	}

	for id := uint64(1); id <= 3; id++ {
		st := f.stores[id]
		pm := st.node.CachePoolMetrics()
		if pm.TotalBudgetBytes != tinyBudget {
			t.Fatalf("Store %d TotalBudgetBytes = %d, want %d", id, pm.TotalBudgetBytes, tinyBudget)
		}
		if pm.ValueBytes+pm.PageBytes > pm.TotalBudgetBytes {
			t.Fatalf("Store %d cache usage %d + %d exceeded TotalBudgetBytes %d",
				id, pm.ValueBytes, pm.PageBytes, pm.TotalBudgetBytes)
		}
		if pm.ActiveDBs < 4 {
			t.Fatalf("Store %d ActiveDBs = %d, want >= 4", id, pm.ActiveDBs)
		}

		httpReq, err := http.NewRequestWithContext(f.ctx, http.MethodGet, st.origin+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		httpResp, err := f.client(st, f.operator).Do(httpReq)
		if err != nil {
			t.Fatalf("Store %d /metrics: %v", id, err)
		}
		rawMetrics, err := io.ReadAll(httpResp.Body)
		_ = httpResp.Body.Close()
		if err != nil || httpResp.StatusCode != http.StatusOK {
			t.Fatalf("Store %d /metrics status=%d err=%v", id, httpResp.StatusCode, err)
		}
		text := string(rawMetrics)
		for _, series := range []string{
			fmt.Sprintf("hitch_store_tarp_cache_pool_total_budget_bytes %d\n", tinyBudget),
			"hitch_store_tarp_cache_pool_value_budget_bytes ",
			"hitch_store_tarp_cache_pool_page_budget_bytes ",
			"hitch_store_tarp_cache_pool_value_bytes ",
			"hitch_store_tarp_cache_pool_page_bytes ",
			"hitch_store_tarp_cache_pool_value_entries ",
			"hitch_store_tarp_cache_pool_page_entries ",
			"hitch_store_tarp_cache_pool_value_hits_total ",
			"hitch_store_tarp_cache_pool_value_misses_total ",
			"hitch_store_tarp_cache_pool_value_evictions_total ",
			"hitch_store_tarp_cache_pool_page_hits_total ",
			"hitch_store_tarp_cache_pool_page_misses_total ",
			"hitch_store_tarp_cache_pool_page_evictions_total ",
			"hitch_store_tarp_cache_pool_active_dbs ",
		} {
			if !strings.Contains(text, series) {
				t.Fatalf("Store %d /metrics missing %q", id, series)
			}
		}
	}
}

func TestPillar4CachePoolBoundsMemoryAndReclaimsActiveDBsAcross32PlusShards(t *testing.T) {
	ensureTestPKI(t)
	const storeBudget = 8 << 20 // 8 MiB shared across all DB handles on each Store.
	f := newQualificationCluster(t, "off", false, "ks32:")
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].cfg.TarpMemoryBudgetBytes = storeBudget
		worker := identity.Identity{Role: identity.CoordinatorRole, ID: "test-coordinator"}
		for i := range 33 {
			f.stores[id].cfg.KeyspaceGrants[worker][fmt.Sprintf("ks%02d", i)] = true
		}
		f.start(id)
	}
	f.balanceLeaders()

	// Baseline: 2 infrastructure DBs (assignments and catalog) plus 2 data shards.
	const infraDBs = 2
	for id := uint64(1); id <= 3; id++ {
		if got := f.stores[id].node.CachePoolMetrics().ActiveDBs; got != infraDBs+2 {
			t.Fatalf("Store %d initial ActiveDBs = %d, want %d", id, got, infraDBs+2)
		}
	}

	incarnation := f.leader(catalogGroupID).node.catalog.Incarnation()
	var reqSeq uint64
	nextChangeID := func() *cluster.TopologyChangeId {
		reqSeq++
		id := make([]byte, 16)
		binary.BigEndian.PutUint64(id[:8], 0x50494c4c41523400)
		binary.BigEndian.PutUint64(id[8:], reqSeq)
		return &cluster.TopologyChangeId{
			RequestId:          id,
			ClusterIncarnation: bytes.Clone(incarnation),
		}
	}
	lookup := func(pos []byte) *cluster.ShardRoute {
		t.Helper()
		catLeader := f.leader(catalogGroupID)
		route := catLeader.node.catalog.Lookup(pos)
		if route == nil {
			t.Fatalf("catalog Lookup(%x) returned nil", pos)
		}
		return route
	}

	// Scale 2 -> 33 data shards on all 3 Stores via 31 SplitShard transitions at ks01: .. ks31:.
	for i := 1; i <= 31; i++ {
		boundary := mvcc.PhysicalPosition(fmt.Sprintf("ks%02d", i), nil)
		parent := lookup(boundary)
		f.topology(&cluster.SubmitTopologyChangeRequest{
			Id: nextChangeID(),
			Change: &cluster.SubmitTopologyChangeRequest_SplitShard{
				SplitShard: &cluster.SplitShard{
					Target:           parent.Target,
					PhysicalSplitKey: boundary,
				},
			},
		})
	}

	// Populate and read across all 33 shards so values and B+tree pages churn through the shared 8 MiB CachePool.
	for i := 0; i <= 32; i++ {
		ks := fmt.Sprintf("ks%02d", i)
		pos := mvcc.PhysicalPosition(ks, []byte("item-0"))
		route := lookup(pos)
		group := route.Target.ShardId
		leader := f.leader(group)
		target := leader.node.localReplica(group).shardState.Target()
		for j := range 3 {
			key := []byte(fmt.Sprintf("item-%d", j))
			attempt := make([]byte, 16)
			binary.BigEndian.PutUint64(attempt[:8], uint64(i+1))
			binary.BigEndian.PutUint64(attempt[8:], uint64(j+1))
			req := &cluster.ApplyRequest{
				Target: target,
				Request: &kv.ApplyRequest{
					Keyspace: ks,
					Mutations: []*kv.Mutation{{
						Key:       key,
						Operation: &kv.Mutation_PutValue{PutValue: bytes.Repeat([]byte{byte(i + j + 1)}, 32<<10)},
					}},
				},
				Transaction: &cluster.TxnRef{
					ClusterIncarnation: target.ClusterIncarnation,
					Keyspace:           ks,
					PrimaryKey:         key,
					AttemptId:          attempt,
					CoordinatorId:      "test-coordinator",
				},
			}
			f.apply(group, req)
		}
		f.checkCachePoolValue(group, ks, []byte("item-0"), bytes.Repeat([]byte{byte(i + 1)}, 32<<10))
	}

	const peakShards = 33
	for id := uint64(1); id <= 3; id++ {
		pm := f.stores[id].node.CachePoolMetrics()
		if pm.ActiveDBs != infraDBs+peakShards {
			t.Fatalf("Store %d peak ActiveDBs = %d, want %d (33 data shards + 3 infra DBs)", id, pm.ActiveDBs, infraDBs+peakShards)
		}
		if pm.ValueBytes+pm.PageBytes > pm.TotalBudgetBytes {
			t.Fatalf("Store %d cache usage %d + %d exceeded TotalBudgetBytes %d across %d shards",
				id, pm.ValueBytes, pm.PageBytes, pm.TotalBudgetBytes, peakShards)
		}
	}

	// Merge 5 adjacent shard pairs (33 -> 28 shards) and verify retired merge-source DBs close and reclaim ActiveDBs.
	for i := 1; i <= 9; i += 2 {
		leftRoute := lookup(mvcc.PhysicalPosition(fmt.Sprintf("ks%02d", i-1), []byte("item-0")))
		rightRoute := lookup(mvcc.PhysicalPosition(fmt.Sprintf("ks%02d", i), []byte("item-0")))
		f.topology(&cluster.SubmitTopologyChangeRequest{
			Id: nextChangeID(),
			Change: &cluster.SubmitTopologyChangeRequest_MergeShard{
				MergeShard: &cluster.MergeShard{
					LeftTarget:  leftRoute.Target,
					RightTarget: rightRoute.Target,
				},
			},
		})
	}

	const postMergeShards = peakShards - 5
	f.wait("all 3 Stores reclaim retired merge-source ActiveDBs", func() bool {
		for id := uint64(1); id <= 3; id++ {
			pm := f.stores[id].node.CachePoolMetrics()
			if pm.ActiveDBs != infraDBs+postMergeShards {
				return false
			}
			if pm.ValueBytes+pm.PageBytes > pm.TotalBudgetBytes {
				t.Fatalf("Store %d post-merge cache usage %d + %d exceeded TotalBudgetBytes %d",
					id, pm.ValueBytes, pm.PageBytes, pm.TotalBudgetBytes)
			}
		}
		return true
	})

	// Also verify Node.Close() closes all remaining DB handles before closing CachePool (ActiveDBs -> 0).
	targetStore := f.stores[3]
	stoppedNode := targetStore.node
	f.stop(targetStore)
	f.wait("stopped Store ActiveDBs drops to 0", func() bool {
		return stoppedNode.CachePoolMetrics().ActiveDBs == 0
	})
}
