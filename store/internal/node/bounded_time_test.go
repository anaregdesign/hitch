package node

import (
	"bytes"
	"context"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestBoundedClockBoundaries(t *testing.T) {
	for _, sample := range []struct {
		now                      int64
		d, floor, previous, want uint64
	}{
		{63, 1, 0, 0, 2}, {64, 1, bucketWidth*12 + 10, 0, 13}, {62, 1, 0, 99, 100},
		{0, 1, 0, 0, 0}, {1, 0, 0, 0, 0}, {1, 5001, 0, 0, 0}, {1, 1, math.MaxUint64, 0, 0},
		{1, 1, 0, maxLookahead + 1, 0}, {math.MaxInt64, 1, 0, 0, 0},
	} {
		b, err := timeBucket(sample.now, sample.d, sample.floor, sample.previous)
		if b != sample.want || (err == nil) != (sample.want != 0) {
			t.Fatalf("%+v: got %v, %v", sample, b, err)
		}
	}
	// With no Catalog or Raft objects available this exercises local issuance,
	// including concurrent leaders and a new process with empty RAM.
	node := func(id uint64) *Node {
		return &Node{ctx: t.Context(), cfg: config.Config{StoreID: id, ClockUncertaintyMicros: 10}}
	}
	n := node(2048)
	if n.peerPolicy("") == node(1).peerPolicy("x") || n.peerPolicy("") == (&Node{}).peerPolicy("") {
		t.Fatal("peer policy did not bind clock")
	}
	var wg sync.WaitGroup
	starts := make(chan uint64, 32)
	for range cap(starts) {
		wg.Go(func() {
			a, err := n.allocateOnePhaseRange(t.Context(), 64, 0)
			if err != nil || a%bucketWidth != bucketWidth-64 || uint64(time.Now().UnixMicro()) < a/bucketWidth*bucketMicros+10 {
				t.Errorf("early or invalid lane %d: %v", a, err)
			}
			starts <- a
		})
	}
	wg.Wait()
	close(starts)
	seen := map[uint64]bool{}
	var high uint64
	for a := range starts {
		if seen[a] {
			t.Fatal("reused bucket", a)
		}
		seen[a] = true
		high = max(high, a+63)
	}
	for _, id := range []uint64{2048, 1} {
		a, err := node(id).allocateOnePhaseRange(t.Context(), 1, 0)
		if err != nil || a <= high {
			t.Fatal("real-time reversal", a, high, err)
		}
		high = a
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ts, err := n.allocateOnePhaseRange(ctx, 1, 0); err == nil || ts != 0 {
		t.Fatal("issued on cancellation")
	}
	if _, err := n.allocateOnePhaseRange(t.Context(), 65, 0); err == nil {
		t.Fatal("crossed lane")
	}
}

func TestBoundedClockCutsAndElection(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", true, "default:80")
	var calls atomic.Int64
	for _, p := range f.stores[1:4] {
		p.cfg.ClockUncertaintyMicros = 10
		p.cfg.CatalogTimestampWindow = 128
		f.startWith(p.ID, nil, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == clusterv1connect.PlacementServiceAllocateTimestampProcedure {
					calls.Add(1)
				}
				next.ServeHTTP(w, r)
			})
		})
	}
	f.balanceLeaders()
	cat := f.leader(catalogGroupID)
	before := cat.node.catalog.TimestampHighWater()
	baseline := calls.Load()
	var high uint64
	for _, key := range [][]byte{{0x99}, {0x22}, {0x88}, {0x11}} {
		target := cat.node.catalog.Lookup(mvcc.PhysicalPosition("default", key)).Target
		rev := f.apply(target.ShardId, f.onePhase(target, key, []byte("data")))
		p := f.leader(target.ShardId)
		ts := p.node.localReplica(target.ShardId).shardState.FenceFloor()
		if !bytes.Equal(rev, mvcc.Revision(target.ClusterIncarnation, ts)) || ts <= high || ts%bucketWidth < storeOffset {
			t.Fatal("invalid revision or ordering", ts, high)
		}
		high = ts
	}
	if calls.Load() != baseline || cat.node.catalog.TimestampHighWater() != before {
		t.Fatal("1PC used Catalog")
	}
	first, err := cat.node.allocateTimestamps(f.ctx, catalog.MaxTimestampWindow, 0)
	if err != nil || first <= high || first%bucketWidth != 0 {
		t.Fatal("Catalog range", first, high, err)
	}
	reserved := cat.node.catalog.TimestampHighWater()
	if reserved < first+catalog.MaxTimestampWindow-1 {
		t.Fatal("uncovered grant")
	}
	api := clusterv1connect.NewSnapshotServiceClient(f.client(cat, f.writer), cat.origin)
	q := &cluster.OpenSnapshotRequest{ClusterIncarnation: cat.node.cfg.Incarnation, SnapshotId: bytes.Repeat([]byte{7}, 16), Keyspace: "default", TtlMs: 60000}
	var cut uint64
	for range 2 {
		op, err := api.OpenSnapshot(f.ctx, connect.NewRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		ts := op.Msg.Lease.ReadTs
		if ts <= reserved || ts%bucketWidth != 1 || cut != 0 && ts != cut {
			t.Fatal("pin changed or crossed grant", ts, cut, reserved)
		}
		cut = ts
	}
	next, err := cat.node.allocateTimestamps(f.ctx, 1, 0)
	if err != nil || next <= cut {
		t.Fatal("unburned tail", next, cut, err)
	}
	reserved = cat.node.catalog.TimestampHighWater()
	dest := cat.ID%3 + 1
	if err := cat.node.localReplica(catalogGroupID).raft.TransferLeader(f.ctx, dest); err != nil {
		t.Fatal(err)
	}
	f.wait("new Catalog leader", func() bool { return f.stores[dest].node.localReplica(catalogGroupID).raft.IsLeader() })
	next, err = f.stores[dest].node.allocateTimestamps(f.ctx, 1, 0)
	if err != nil || next <= reserved {
		t.Fatal("reused prior grant", next, reserved, err)
	}
}
