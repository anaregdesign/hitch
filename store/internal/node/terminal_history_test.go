package node

import (
	"bytes"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestTerminalHistoryWorkerWaitsForCatalogCertification(t *testing.T) {
	f := openQualificationCluster(t, "off", true, "00000002")
	owner := f.leader(2)
	target := owner.node.localReplica(2).shardState.Target()
	request := f.onePhase(target, bytes.Repeat([]byte("receipt-"), 16), []byte("durable"))
	revision := f.apply(2, request)
	other := f.leader(3)
	if other == f.leader(catalogGroupID) {
		next := other.ID%3 + 1
		if err := other.node.localReplica(3).raft.TransferLeader(f.ctx, next); err != nil {
			t.Fatal(err)
		}
		f.wait("separate phase acknowledger and Catalog leader", func() bool {
			return f.stores[next].node.localReplica(3).raft.IsLeader()
		})
		other = f.stores[next]
	}
	sweeps := map[uint64]*terminalSweep{2: {}, 3: {}}
	step := func(peer *qualificationStore, group uint64) {
		t.Helper()
		r := peer.node.localReplica(group)
		if err := peer.node.operations.pruneTerminal(f.ctx, r, r.shardState.Target(), sweeps[group], func() string { return "" }); err != nil {
			t.Fatal(err)
		}
	}
	certification := func() catalog.PhaseFloor {
		return f.leader(catalogGroupID).node.catalog.PhaseFloor()
	}
	local := owner.node.localReplica(2).shardState
	step(owner, 2)
	through := request.ProposedCommitTs
	if got := certification(); got != (catalog.PhaseFloor{Through: through}) || local.PhaseFloor() != through {
		t.Fatalf("local apply did not leave the cut uncertified: %+v, local=%d", got, local.PhaseFloor())
	}
	plannable, err := local.PlanTerminalHistory(f.ctx, through, nil)
	if err != nil || len(plannable.Command) == 0 || sweeps[2].certified != 0 {
		t.Fatalf("uncertified sweep changed a reclaimable row or advanced its cursor: %+v, %v", sweeps[2], err)
	}
	step(other, 3) // Real Store-authenticated Catalog RPC from a non-Catalog leader.
	if got := certification(); got != (catalog.PhaseFloor{Through: through, Certified: through}) {
		t.Fatalf("current-shard acknowledgements did not certify the cut: %+v", got)
	}
	step(owner, 2)
	page, err := local.PlanTerminalHistory(f.ctx, through, nil)
	if err != nil || len(page.Command) != 0 || !sweeps[2].complete {
		t.Fatalf("certified worker did not retire the redundant representation: %+v, %v", sweeps[2], err)
	}
	f.stop(owner)
	owner.cfg.ReclaimTransactions = false
	f.start(owner.ID)
	f.wait("reopened shard keeps its durable phase floor while reclamation is off", func() bool {
		return owner.node.localReplica(2).shardState.PhaseFloor() == through
	})
	if got := f.apply(2, request); !bytes.Equal(got, revision) {
		t.Fatalf("exact 1PC replay after retirement and reopen changed revision: %x != %x", got, revision)
	}
}

func TestTerminalHistoryPreservesPinnedReadOverPeerRPC(t *testing.T) {
	f := openQualificationCluster(t, "off", true, "0000000173")
	primary, secondary := f.leader(2), f.leader(3)
	if primary == secondary {
		next := primary.ID%3 + 1
		if err := primary.node.localReplica(3).raft.TransferLeader(f.ctx, next); err != nil {
			t.Fatal(err)
		}
		secondary = f.stores[next]
		f.wait("secondary serving on a different Store", func() bool {
			return secondary.node.localReplica(3).raft.IsLeader()
		})
	}
	p, s := primary.node.localReplica(2), secondary.node.localReplica(3)
	leader := f.leader(catalogGroupID)
	allocator := clusterv1connect.NewPlacementServiceClient(f.client(leader, f.writer), leader.origin)
	allocate := func() uint64 {
		t.Helper()
		result, err := allocator.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
		if err != nil {
			t.Fatal(err)
		}
		return result.Msg.Timestamp
	}
	pk, sk, value := []byte("primary"), []byte("secondary"), []byte("committed on a different Store")
	txn := &cluster.TxnRef{KeyspaceId: 1, StartTs: allocate(), PrimaryKey: pk,
		ClusterIncarnation: p.shardState.Target().ClusterIncarnation, CoordinatorId: "test-coordinator"}
	txnClient := func(peer *qualificationStore) clusterv1connect.TransactionServiceClient {
		return clusterv1connect.NewTransactionServiceClient(f.client(peer, f.writer), peer.origin)
	}
	primaryRPC, secondaryRPC := txnClient(primary), txnClient(secondary)
	prepare := func(target *cluster.ShardTarget, key []byte) *cluster.PrewriteRequest {
		return &cluster.PrewriteRequest{Target: target, Transaction: txn,
			WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: key,
				Operation: &kv.Mutation_PutValue{PutValue: value}}}}}
	}
	pReq, sReq := prepare(p.shardState.Target(), pk), prepare(s.shardState.Target(), sk)
	pReq.Primary = &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pk, sk}}
	prewrite := func(client clusterv1connect.TransactionServiceClient, request *cluster.PrewriteRequest) *cluster.PrewriteResponse {
		t.Helper()
		result, err := client.Prewrite(f.ctx, connect.NewRequest(request))
		if err != nil || result.Msg.GetPrepared() == nil {
			t.Fatalf("prewrite: %v, %v", result, err)
		}
		return result.Msg
	}
	pPrepared, sPrepared := prewrite(primaryRPC, pReq), prewrite(secondaryRPC, sReq)
	commit := allocate()
	read := &cluster.GetRequest{Target: sReq.Target, Request: &kv.GetRequest{KeyspaceId: txn.KeyspaceId, Key: sk}}
	pin, err := secondary.node.readWithFence(f.ctx, s, read, "get")
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	finish := &cluster.FinishPrimaryRequest{Target: pReq.Target, Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commit}}}
	reply, err := primaryRPC.FinishPrimary(f.ctx, connect.NewRequest(finish))
	if err != nil || reply.Msg.GetStatus().GetCommitted().GetCommitTs() != commit {
		t.Fatalf("commit: %v, %v", reply, err)
	}
	f.wait("secondary lock and primary recovery work drain", func() bool {
		work, err := p.shardState.FindRecoveryWork(f.ctx, pReq.Target, txn)
		if err != nil {
			t.Fatal(err)
		}
		return s.shardState.AppliedIntents() == 0 && work == nil
	})
	for _, owner := range []*qualificationStore{primary, secondary, primary} {
		r := p
		if owner == secondary {
			r = s
		}
		if err := owner.node.operations.pruneTerminal(f.ctx, r, r.shardState.Target(),
			new(terminalSweep), func() string { return "" }); err != nil {
			t.Fatal(err)
		}
	}
	if floor := f.leader(catalogGroupID).node.catalog.PhaseFloor(); floor.Certified < commit {
		t.Fatalf("transaction never crossed the certified floor: %+v", floor)
	}
	if page, err := p.shardState.PlanTerminalHistory(f.ctx, commit, nil); err != nil || len(page.Command) != 0 {
		t.Fatalf("primary decision was not compacted: %v, %v", page, err)
	}
	before := primary.node.txnRecovery.statusTerminal.Load()
	got, err := pin.Get(mvcc.WithPrimaryResolver(f.ctx, secondary.node.lookupPrimary), read)
	if err != nil {
		t.Fatal(err)
	}
	record := got.GetResponse().GetRecord()
	if !bytes.Equal(record.GetKey(), sk) || !bytes.Equal(record.GetValue(), value) ||
		!bytes.Equal(record.GetRevision(), mvcc.Revision(txn.ClusterIncarnation, commit)) ||
		primary.node.txnRecovery.statusTerminal.Load() <= before {
		t.Fatalf("pinned read did not return the exact terminal result over the Store peer RPC: %v", got)
	}
	if !proto.Equal(prewrite(primaryRPC, pReq), pPrepared) || !proto.Equal(prewrite(secondaryRPC, sReq), sPrepared) {
		t.Fatal("terminal compaction changed a prepared response")
	}
	replayed, err := primaryRPC.FinishPrimary(f.ctx, connect.NewRequest(finish))
	if err != nil || !proto.Equal(replayed.Msg, reply.Msg) {
		t.Fatalf("terminal compaction changed the primary decision: %v, %v", replayed, err)
	}
}
