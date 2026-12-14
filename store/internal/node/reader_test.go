package node

import (
	"bytes"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestExplicitSnapshotAcrossShardLeaders(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", true, "default:80")
	f.balanceLeaders()
	cat := f.leader(catalogGroupID)
	api := clusterv1connect.NewSnapshotServiceClient(f.client(cat, f.writer), cat.origin)
	keys := [][]byte{{0x10}, {0xa0}}
	target := func(k []byte) *cluster.ShardTarget {
		return f.leader(catalogGroupID).node.catalog.Lookup(mvcc.PhysicalPosition("default", k)).Target
	}
	if target(keys[0]).ShardId == target(keys[1]).ShardId {
		t.Fatal("fixture needs split shards")
	}
	put := func(k, v []byte) {
		to := target(k)
		f.apply(to.ShardId, f.onePhase(to, k, v))
	}
	for _, k := range keys {
		put(k, []byte("before"))
	}
	q := &cluster.OpenSnapshotRequest{ClusterIncarnation: cat.node.cfg.Incarnation, SnapshotId: bytes.Repeat([]byte{4}, 16), Keyspace: "default", TtlMs: 60000}
	admin := clusterv1connect.NewSnapshotServiceClient(f.client(cat, f.operator), cat.origin)
	if _, err := admin.OpenSnapshot(f.ctx, connect.NewRequest(q)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("operator snapshot open: %v", err)
	}
	opened, err := api.OpenSnapshot(f.ctx, connect.NewRequest(q))
	if err != nil {
		t.Fatal(err)
	}
	lease := opened.Msg.Lease
	for _, k := range keys {
		put(k, []byte("after"))
	}
	put([]byte{0x12}, []byte("inserted later"))
	check := func(k []byte, active bool) {
		t.Helper()
		to := target(k)
		owner := f.leader(to.ShardId)
		reader := clusterv1connect.NewSnapshotServiceClient(f.client(owner, f.writer), owner.origin)
		req := &cluster.ReadSnapshotRequest{Lease: lease, Operation: &cluster.ReadSnapshotRequest_Get{Get: &cluster.GetRequest{Target: to, Request: &kv.GetRequest{Keyspace: "default", Key: k}}}}
		result, err := reader.ReadSnapshot(f.ctx, connect.NewRequest(req))
		if !active {
			if connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatalf("closed cut returned %v %v", result, err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if string(result.Msg.GetGet().GetResponse().GetRecord().GetValue()) != "before" || len(result.Msg.GetGet().GetResponse().GetReadView()) != 0 {
			t.Fatalf("different cut: %v", result.Msg)
		}
		forged := proto.CloneOf(req)
		forged.Lease.ReadTs++
		if _, err := reader.ReadSnapshot(f.ctx, connect.NewRequest(forged)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("forged cut: %v", err)
		}
		forged = proto.CloneOf(req)
		forged.GetGet().Request.Keyspace = "another"
		if _, err := reader.ReadSnapshot(f.ctx, connect.NewRequest(forged)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("foreign Keyspace: %v", err)
		}
	}
	for _, k := range keys {
		check(k, true)
	}
	first := target(keys[0])
	owner := f.leader(first.ShardId)
	reader := clusterv1connect.NewSnapshotServiceClient(f.client(owner, f.writer), owner.origin)
	scan := &cluster.ScanRequest{Target: first, Keyspace: "default", PhysicalRange: &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("default", nil), End: mvcc.PhysicalPosition("default", []byte{0x80})}}
	result, err := reader.ReadSnapshot(f.ctx, connect.NewRequest(&cluster.ReadSnapshotRequest{Lease: lease, Operation: &cluster.ReadSnapshotRequest_Scan{Scan: scan}}))
	if err != nil {
		t.Fatal(err)
	}
	if records := result.Msg.GetScan().GetRecords(); len(records) != 1 || string(records[0].Value) != "before" {
		t.Fatalf("historical scan = %v", records)
	}
	batch := &cluster.BatchGetRequest{Target: first, Request: &kv.BatchGetRequest{Keyspace: "default", Keys: [][]byte{keys[0], {0x12}, keys[0]}}}
	result, err = reader.ReadSnapshot(f.ctx, connect.NewRequest(&cluster.ReadSnapshotRequest{Lease: lease, Operation: &cluster.ReadSnapshotRequest_BatchGet{BatchGet: batch}}))
	if err != nil {
		t.Fatal(err)
	}
	if rows := result.Msg.GetBatchGet().GetResponse().GetResults(); len(rows) != 3 || rows[1].Record != nil || string(rows[0].Record.Value) != "before" || !proto.Equal(rows[0], rows[2]) {
		t.Fatalf("historical batch = %v", rows)
	}
	if _, err := api.CloseSnapshot(f.ctx, connect.NewRequest(&cluster.CloseSnapshotRequest{Lease: lease})); err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		check(k, false)
	}
}
