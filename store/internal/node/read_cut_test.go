package node

import (
	"bytes"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestExplicitSnapshotCutRouting(t *testing.T) {
	pin := snapshotCheck{Lease: &cluster.SnapshotLease{Keyspace: "default"}}
	bounds := [][]byte{nil, mvcc.PhysicalPosition("default", nil), mvcc.PhysicalPosition("default", []byte("m")), mvcc.KeyspaceEnd("default"), nil}
	routes := func() []*cluster.ShardRoute {
		var rs []*cluster.ShardRoute
		for i := range len(bounds) - 1 {
			rs = append(rs, &cluster.ShardRoute{Target: &cluster.ShardTarget{ShardId: uint64(i + 2)}, Range: &cluster.PhysicalKeyRange{Start: bounds[i], End: bounds[i+1]}})
		}
		return rs
	}
	got := cutOwners(routes(), pin)
	if len(got) != 2 || got[0].Target.ShardId != 3 || got[1].Target.ShardId != 4 || !sameCutOwners(got, cutOwners(routes(), pin)) {
		t.Fatal("incomplete keyspace cover")
	}
	if sameCutOwners(nil, nil) || sameCutOwners(got, cutOwners(routes(), snapshotCheck{Backup: &backupPinCheck{}})) {
		t.Fatal("missing owners accepted")
	}
	got[1].Target.MembershipVersion++
	if sameCutOwners(got, cutOwners(routes(), pin)) {
		t.Fatal("owner replacement accepted")
	}
}

func TestExplicitSnapshotAndBackupFenceBeforeReply(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", true, "default:80")
	var reject atomic.Bool
	for _, p := range f.stores[1:4] {
		p.cfg.ClockUncertaintyMicros = 10
		p.cfg.CatalogTimestampWindow = 128
		f.startWith(p.ID, nil, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == readCutPath && reject.Load() {
					http.Error(w, "owner unavailable", http.StatusServiceUnavailable)
					return
				}
				next.ServeHTTP(w, r)
			})
		})
	}
	f.balanceLeaders()
	cat := f.leader(catalogGroupID)
	inc := cat.node.cfg.Incarnation
	reader := clusterv1connect.NewSnapshotServiceClient(f.client(cat, f.writer), cat.origin)
	admin := clusterv1connect.NewBackupAdminServiceClient(f.client(cat, f.operator), cat.origin)
	if code, _, err := f.exchange(cat, f.writer, http.MethodPost, readCutPath, readCutRequest{}); err != nil || code != http.StatusForbidden {
		t.Fatalf("coordinator called owner control endpoint: %d %v", code, err)
	}
	alloc := func(minimum uint64) uint64 {
		ts, err := cat.node.allocateTimestamps(f.ctx, 1, minimum)
		if err != nil {
			t.Fatal(err)
		}
		return ts
	}
	for i, mode := range []string{"snapshot", "backup"} {
		a, z := []byte{0x11, byte(i)}, []byte{0xaa, byte(i)}
		id := bytes.Repeat([]byte{byte(i + 1)}, 16)
		open := func() (uint64, error) {
			if mode == "snapshot" {
				response, err := reader.OpenSnapshot(f.ctx, connect.NewRequest(&cluster.OpenSnapshotRequest{SnapshotId: id, Keyspace: "default", ClusterIncarnation: inc, TtlMs: 60000}))
				if err != nil {
					return 0, err
				}
				return response.Msg.Lease.ReadTs, nil
			}
			response, err := admin.BeginOnlineBackup(f.ctx, connect.NewRequest(&cluster.BeginOnlineBackupRequest{BackupId: id, ClusterIncarnation: inc, TtlMs: 60000}))
			if err != nil {
				return 0, err
			}
			return response.Msg.Pin.BackupTs, nil
		}
		// Prepare the secondary first. Delay the 1PC write and the 2PC
		// primary until after the cut is published, before the first page.
		p := cat.node.catalog.Lookup(mvcc.PhysicalPosition("default", a)).Target
		s := cat.node.catalog.Lookup(mvcc.PhysicalPosition("default", z)).Target
		primary, secondary := f.leader(p.ShardId), f.leader(s.ShardId)
		remote := secondary.node.localReplica(s.ShardId)
		early, err := secondary.node.allocateOnePhaseRange(f.ctx, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		one, err := mvcc.ApplyCommand(f.onePhase(s, []byte{0xb1, byte(i)}, []byte("late")), early)
		if err != nil {
			t.Fatal(err)
		}
		ref := &cluster.TxnRef{Keyspace: "default", ClusterIncarnation: inc, PrimaryKey: a, CoordinatorId: "test-coordinator", StartTs: alloc(early)}
		left, right := f.onePhase(p, a, nil).Request.Mutations[0], f.onePhase(s, z, nil).Request.Mutations[0]
		rpc := clusterv1connect.NewTransactionServiceClient(f.client(secondary, f.writer), secondary.origin)
		pw, err := rpc.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{Target: s, Transaction: ref,
			WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{right}}}))
		if err != nil || pw.Msg.GetPrepared().GetMinCommitTs() <= ref.StartTs {
			t.Fatalf("secondary prewrite: %v %v", pw, err)
		}
		commit := alloc(pw.Msg.GetPrepared().MinCommitTs)
		proposal, err := mvcc.PrewriteCommand(&cluster.PrewriteRequest{Target: p, Transaction: ref,
			Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{a, z}},
			WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{left}}})
		if err != nil {
			t.Fatal(err)
		}
		reject.Store(true)
		if _, err := open(); err == nil {
			t.Fatalf("%s published with an unreachable owner", mode)
		}
		reject.Store(false)
		cut, err := open()
		if err != nil || cut <= commit {
			t.Fatalf("%s opening: cut %d commit %d error %v", mode, cut, commit, err)
		}
		local := primary.node.localReplica(p.ShardId)
		if !local.shardState.SnapshotFenced(cut) || !remote.shardState.SnapshotFenced(cut) {
			t.Fatalf("%s returned before fences", mode)
		}
		out, err := remote.raft.Propose(f.ctx, one)
		if err != nil || !errors.Is(mvcc.CheckOutcome(out), mvcc.ErrStaleOnePhaseCommitTs) {
			t.Fatalf("late 1PC: %v %v", mvcc.CheckOutcome(out), err)
		}
		out, err = local.raft.Propose(f.ctx, proposal)
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := mvcc.DecodePrewrite(out)
		if err != nil || prepared.GetPrepared().GetMinCommitTs() <= cut {
			t.Fatalf("primary must advance beyond cut %d: %v %v", cut, prepared, err)
		}
		stale, err := mvcc.FinishPrimaryCommand(&cluster.FinishPrimaryRequest{Target: p, Transaction: ref,
			Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commit}}}, false)
		if err != nil {
			t.Fatal(err)
		}
		out, err = local.raft.Propose(f.ctx, stale)
		if err != nil || !errors.Is(mvcc.CheckOutcome(out), mvcc.ErrTxnConflict) {
			t.Fatalf("late 2PC decision: %v %v", mvcc.CheckOutcome(out), err)
		}
		txn := clusterv1connect.NewTransactionServiceClient(f.client(primary, f.writer), primary.origin)
		abort, err := txn.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{Target: p, Transaction: ref,
			Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}}}))
		if err != nil || abort.Msg.GetStatus().GetRolledBack() == nil {
			t.Fatalf("missing rollback: %v %v", abort, err)
		}
		_, err = rpc.ResolveLocks(f.ctx, connect.NewRequest(mvcc.SingleResolveRequest(s, proto.CloneOf(ref), [][]byte{z})))
		if err != nil {
			t.Fatal(err)
		}
	}
}
