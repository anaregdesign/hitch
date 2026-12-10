package node

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestSplitDefersOnRemoteVoterLowSpaceUnderMatchedTraffic(t *testing.T) {
	tight := os.Getenv("HITCH_TEST_LOW_SPACE_DIR")
	if tight == "" {
		t.Skip("set HITCH_TEST_LOW_SPACE_DIR to an isolated filesystem smaller than the Store reserve")
	}
	dir, err := os.MkdirTemp(tight, "hitch-store-voter-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	f := newQualificationCluster(t, "off", false, "default:7a")
	f.stores[3].cfg.DataDir = dir
	for _, peer := range f.stores[1:4] {
		f.start(peer.ID)
	}
	catalogLeader := func() *qualificationStore { return f.leader(catalogGroupID) }
	parent, unaffected := catalogLeader().node.catalog.Route(2), catalogLeader().node.catalog.Route(3)
	if owner := f.leader(2); owner.ID == 3 {
		if err := owner.node.localReplica(2).raft.TransferLeader(f.ctx, 1); err != nil {
			t.Fatal(err)
		}
		f.wait("parent leader is distinct from the tight voter", func() bool {
			return f.stores[1].node.localReplica(2).raft.IsLeader()
		})
	}
	paths := []struct {
		name        string
		route       *cluster.ShardRoute
		first, last []byte
		bounds      *cluster.PhysicalKeyRange
		static      *kv.Record
	}{
		{name: "moving", route: parent, first: []byte("ma"), last: []byte("mb")},
		{name: "unaffected", route: unaffected, first: []byte("za"), last: []byte("zb")},
	}
	for i := range paths {
		path := &paths[i]
		static := f.onePhase(path.route.Target, path.last, []byte("stable"))
		path.static = &kv.Record{Key: path.last, Value: []byte("stable"), Revision: f.apply(path.route.Target.ShardId, static)}
		path.bounds = &cluster.PhysicalKeyRange{
			Start: mvcc.PhysicalPosition("default", path.first), End: mvcc.PhysicalPosition("default", append(bytes.Clone(path.last), 0)),
		}
	}
	const slots, period = 5, 2 * time.Second
	run := func(phase string, observe func()) {
		t.Helper()
		var latencies [2][]time.Duration
		start := time.Now()
		for slot := range slots {
			scheduled := start.Add(time.Duration(slot) * period)
			if wait := time.Until(scheduled); wait > 0 {
				time.Sleep(wait)
			}
			if late := time.Since(scheduled); late > period/4 {
				t.Fatalf("%s driver fell behind its paired schedule by %s", phase, late)
			}
			for j := range paths {
				i := (j + slot) % len(paths)
				p := &paths[i]
				started := time.Now()
				target := p.route.Target
				val := []byte(fmt.Sprintf("paired-slot-%02d", slot))
				request := f.onePhase(target, p.first, val)
				want := &kv.Record{Key: p.first, Value: val, Revision: f.apply(target.ShardId, request)}
				leader := f.leader(target.ShardId)
				client := clusterv1connect.NewStoreKVServiceClient(f.client(leader, f.writer), leader.origin)
				get, err := client.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{Target: target,
					Request: &kv.GetRequest{Keyspace: "default", Key: p.first}}))
				if err != nil || !proto.Equal(get.Msg.GetResponse().GetRecord(), want) {
					t.Fatalf("%s/%s slot %d lost an ACK or point value: %v, %v", phase, p.name, slot, get, err)
				}
				scan := &cluster.ScanRequest{Target: target, Keyspace: "default", Limit: 1, PhysicalRange: p.bounds}
				page := f.scan(scan)
				if !page.HasMore || len(page.Records) != 1 || !proto.Equal(page.Records[0], want) {
					t.Fatalf("%s/%s slot %d first page: %v", phase, p.name, slot, page)
				}
				scan.PhysicalAfterKey = mvcc.PhysicalPosition("default", p.first)
				page = f.scan(scan)
				if page.HasMore || len(page.Records) != 1 || !proto.Equal(page.Records[0], p.static) {
					t.Fatalf("%s/%s slot %d second page: %v", phase, p.name, slot, page)
				}
				latencies[i] = append(latencies[i], time.Since(started))
				if observe != nil {
					observe()
				}
			}
		}
		elapsed := time.Since(start)
		if elapsed > slots*period {
			t.Fatalf("%s missed the declared matched-traffic budget: %s", phase, elapsed)
		}
		for i, path := range paths {
			slices.Sort(latencies[i])
			t.Logf("%s/%s offered=%d completed=%d paired_slot_period=%s exact_write_get_paged_scan=true round_p50=%s round_max=%s",
				phase, path.name, slots, len(latencies[i]), period, latencies[i][slots/2], latencies[i][slots-1])
		}
	}
	run("before", nil)
	pos := mvcc.PhysicalPosition("default", paths[0].first)
	id := qualificationChangeID(parent.Target.ClusterIncarnation, 18)
	start := time.Now()
	leader := catalogLeader()
	if _, err := f.admin(leader, f.operator).SubmitTopologyChange(f.ctx, connect.NewRequest(&cluster.SubmitTopologyChangeRequest{
		Id: id, Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: parent.Target, PhysicalSplitKey: pos,
		}},
	})); err != nil {
		t.Fatal(err)
	}
	var deferredAfter time.Duration
	run("split_pending", func() {
		if deferredAfter != 0 {
			return
		}
		if op, err := catalogLeader().node.catalog.Operation(id); err == nil &&
			strings.Contains(op.Detail, "pre-fence capacity deferred") {
			deferredAfter = time.Since(start)
		}
	})
	check := catalogLeader().node.catalog
	op, err := check.Operation(id)
	owner := check.Lookup(pos)
	if err != nil || op.State != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS ||
		!strings.Contains(op.Detail, "pre-fence capacity deferred") ||
		!proto.Equal(owner.Target, parent.Target) || !proto.Equal(owner.Range, parent.Range) {
		t.Fatalf("low-space voter did not produce an actionable pre-fence deferral: operation=%v owner=%v err=%v", op, owner, err)
	}
	var refusals, proofRetries, admitted uint64
	for _, peer := range f.stores[1:4] {
		ops := peer.node.operations
		ops.mu.Lock()
		refusals += ops.splitPreflight["capacity"]
		proofRetries += ops.splitPreflight["retry"]
		admitted += ops.splitPreflight["admitted"]
		ops.mu.Unlock()
	}
	if refusals == 0 || admitted != 0 || deferredAfter == 0 || deferredAfter > 4*time.Second {
		t.Fatalf("expected prompt observable capacity refusal without a fence; refused=%d admitted=%d elapsed=%s",
			refusals, admitted, deferredAfter)
	}
	t.Logf("operation=%x observed_by=%s capacity_refusals=%d generic_proof_retries=%d durable_fences=%d detail=%q",
		id.RequestId, deferredAfter.Round(time.Millisecond), refusals, proofRetries, admitted, op.Detail)
}
