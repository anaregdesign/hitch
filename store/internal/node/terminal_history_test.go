package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestTerminalHistoryWorkerWaitsForCatalogCertification(t *testing.T) {
	f := openQualificationCluster(t, "off", true, "secondary:")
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
	through := binary.BigEndian.Uint64(revision[16:])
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
	// No mutation or new timestamp follows the terminal observation. A
	// completed sweep must still revisit receipts with the same certificate.
	sweeps[2].reviewAt = time.Now().Add(-time.Second)
	step(owner, 2)
	if !sweeps[2].complete || sweeps[2].certified != through || !sweeps[2].reviewAt.After(time.Now()) {
		t.Fatalf("time alone did not trigger a terminal review: %+v", sweeps[2])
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
	f := openQualificationCluster(t, "off", true, "default:73")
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
		return result.Msg.FirstTimestamp
	}
	pk, sk, value := []byte("primary"), []byte("secondary"), []byte("committed on a different Store")
	txn := &cluster.TxnRef{Keyspace: "default", StartTs: allocate(), PrimaryKey: pk,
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
	oldStartTs := allocate()
	late := f.onePhase(pReq.Target, []byte("qq-late"), []byte("ordered after floor"))
	delayedRead := allocate()
	commit := allocate()
	read := &cluster.GetRequest{Target: sReq.Target, Request: &kv.GetRequest{Keyspace: txn.Keyspace, Key: sk}}
	pin, err := secondary.node.readWithFence(f.ctx, s, read, "get")
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	sweep := func(owner *qualificationStore, r *raftReplica) {
		t.Helper()
		if err := owner.node.operations.pruneTerminal(f.ctx, r, r.shardState.Target(),
			new(terminalSweep), func() string { return "" }); err != nil {
			t.Fatal(err)
		}
	}
	sweep(primary, p)
	sweep(secondary, s)
	if floor := f.leader(catalogGroupID).node.catalog.PhaseFloor(); floor.Through < commit ||
		floor.Certified != 0 || p.shardState.PhaseFloor() != 0 || s.shardState.PhaseFloor() != 0 {
		t.Fatalf("unfinished 2PC work did not block shard sealing and certification: %+v", floor)
	}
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
	sweep(primary, p)
	sweep(secondary, s)
	sweep(primary, p)
	floor := f.leader(catalogGroupID).node.catalog.PhaseFloor()
	if floor.Certified < commit {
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

	localRead := &cluster.GetRequest{Target: pReq.Target, Request: &kv.GetRequest{Keyspace: "default", Key: pk}}
	localPin, err := primary.node.pinCurrentRead(f.ctx, p, pReq.Target, localRead)
	if err != nil || localPin == nil {
		t.Fatalf("primary value could not be pinned: %v", err)
	}
	defer localPin.Close()
	readFloor, err := mvcc.ReadFloorCommand(sReq.Target, delayedRead+1)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := s.raft.Propose(f.ctx, readFloor); err != nil || mvcc.CheckOutcome(out) != nil {
		t.Fatalf("replicate read floor: %x, %v", out, err)
	}
	oldFence, err := mvcc.ReadFenceCommand(delayedRead, read)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := s.raft.Propose(f.ctx, oldFence); err != nil || !errors.Is(mvcc.CheckOutcome(out), mvcc.ErrReadTooOld) {
		t.Fatalf("delayed timestamped fence survived the newer floor: %x, %v", out, err)
	}

	f.start(4)
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(txn.ClusterIncarnation, 11),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	})
	boundary := mvcc.PhysicalPosition("default", pk)
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(txn.ClusterIncarnation, 12),
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: pReq.Target, PhysicalSplitKey: boundary,
		}},
	})
	child := f.leader(catalogGroupID).node.catalog.Lookup(boundary)
	if child.Target.ShardId == pReq.Target.ShardId || !bytes.Equal(child.Range.Start, boundary) {
		t.Fatalf("primary did not move to the split child: %v", child)
	}
	var retired *cluster.ShardReplica
	for _, voter := range child.Replicas {
		if id := voter.Store.StoreId; id != primary.ID && id != secondary.ID {
			retired = voter
			break
		}
	}
	if retired == nil {
		t.Fatal("no replica can be moved without destroying the pinned readers")
	}
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(txn.ClusterIncarnation, 13),
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target: child.Target, SourceReplicaId: retired.ReplicaId, DestinationStoreId: 4,
		}},
	})
	child = f.leader(catalogGroupID).node.catalog.Lookup(boundary)
	childID := child.Target.ShardId
	destination := findReplicaAssignment(child, 4)
	if destination == nil || destination.Learner || findReplicaAssignment(child, retired.Store.StoreId) != nil {
		t.Fatalf("primary placement did not replace the intended voter: %v", child)
	}
	former := f.stores[retired.Store.StoreId]
	f.stop(former)
	f.start(former.ID)
	childPeer := f.stores[4]
	f.wait("new voter retains the inherited phase floor", func() bool {
		r := childPeer.node.localReplica(childID)
		return r != nil && proto.Equal(r.shardState.Target(), child.Target) && r.shardState.PhaseFloor() >= floor.Certified
	})
	owner := f.leader(childID)
	if owner != childPeer {
		if err := owner.node.localReplica(childID).raft.TransferLeader(f.ctx, destination.ReplicaId); err != nil {
			t.Fatal(err)
		}
		f.wait("moved voter serves the compacted primary", func() bool {
			return childPeer.node.localReplica(childID).raft.IsLeader()
		})
	}
	checkPinned := func(active *mvcc.ReadPin, query *cluster.GetRequest, resolverCtx context.Context, key []byte) {
		t.Helper()
		result, err := active.Get(resolverCtx, query)
		want := &kv.Record{Key: key, Value: value, Revision: mvcc.Revision(txn.ClusterIncarnation, commit)}
		if err != nil || !proto.Equal(result.GetResponse().GetRecord(), want) {
			t.Fatalf("pin changed across split, voter move and peer restart: %v, %v", result, err)
		}
	}
	newPrimary := txnClient(childPeer)
	before = childPeer.node.txnRecovery.statusTerminal.Load()
	checkPinned(localPin, localRead, f.ctx, pk)
	checkPinned(pin, read, mvcc.WithPrimaryResolver(f.ctx, secondary.node.lookupPrimary), sk)
	if childPeer.node.txnRecovery.statusTerminal.Load() <= before {
		t.Fatal("the remote pin did not consult the newly serving voter for the primary decision")
	}
	pReq.Target, finish.Target, late.Target = child.Target, child.Target, child.Target
	if !proto.Equal(prewrite(newPrimary, pReq), pPrepared) ||
		!proto.Equal(prewrite(txnClient(f.leader(3)), sReq), sPrepared) {
		t.Fatal("replay changed an exact prepared response after relocation")
	}
	if result, err := newPrimary.FinishPrimary(f.ctx, connect.NewRequest(finish)); err != nil || !proto.Equal(result.Msg, reply.Msg) {
		t.Fatalf("moved primary changed the exact terminal decision: %v, %v", result, err)
	}
	below := prepare(child.Target, late.Transaction.PrimaryKey)
	below.Transaction = &cluster.TxnRef{
		Keyspace: "default", StartTs: oldStartTs, PrimaryKey: late.Transaction.PrimaryKey,
		ClusterIncarnation: child.Target.ClusterIncarnation, CoordinatorId: "test-coordinator",
	}
	below.Primary = &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{late.Transaction.PrimaryKey}}
	if result, err := newPrimary.Prewrite(f.ctx, connect.NewRequest(below)); connect.CodeOf(err) != connect.CodeAborted || result != nil {
		t.Fatalf("inherited phase floor admitted a previously unsubmitted old prewrite: %v, %v", result, err)
	}
	primaryKV := clusterv1connect.NewStoreKVServiceClient(f.client(childPeer, f.writer), childPeer.origin)
	appliedLate, err := primaryKV.Apply(f.ctx, connect.NewRequest(late))
	if err != nil || len(appliedLate.Msg.GetResponse().GetApplied().GetRevision()) != 24 ||
		binary.BigEndian.Uint64(appliedLate.Msg.GetResponse().GetApplied().GetRevision()[16:]) <= floor.Certified {
		t.Fatalf("relocated non-seed shard leader did not order 1PC strictly above inherited phase floor: %v, %v", appliedLate, err)
	}
	t.Logf("certified=%d delayed_read=%d primary_shard=%d moved_primary_store=4 restarted_store=%d exact_pins=2",
		floor.Certified, delayedRead, childID, former.ID)
}

func TestTerminalReviewPreservesCursorAcrossRisingCertificates(t *testing.T) {
	now := time.Now()
	s := terminalSweep{certified: 20, complete: true, reviewAt: now.Add(terminalReviewInterval)}
	s.begin(20, now)
	if !s.complete {
		t.Fatal("immediate rescan without new eligibility")
	}
	s.begin(20, s.reviewAt)
	if s.complete || s.certified != 20 {
		t.Fatal("did not revisit a fixed certificate after the review period")
	}
	s.after = []byte("cursor")
	s.begin(40, now)
	if !s.newer || s.certified != 20 || string(s.after) != "cursor" {
		t.Fatalf("new cut restarted an unfinished sweep: %+v", s)
	}
	h := historySweep{terminal: s}
	if h.delay(defaultMaintenanceInterval, mvcc.MaintenanceStats{}, nil) != maintenanceBacklogInterval {
		t.Fatal("pending terminal cursor did not shorten the next tick")
	}
	s.complete = true
	s.begin(40, now)
	if s.newer || s.complete || s.certified != 40 || s.after != nil {
		t.Fatalf("new certificate did not start a fresh pass: %+v", s)
	}
}
