package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type snapshotProgressProbe struct {
	clusterv1connect.RaftTransportServiceClient
	manifest, root int
}

func (p *snapshotProgressProbe) QuerySnapshotProgress(ctx context.Context, req *connect.Request[cluster.QuerySnapshotProgressRequest]) (*connect.Response[cluster.QuerySnapshotProgressResponse], error) {
	resp, err := p.RaftTransportServiceClient.QuerySnapshotProgress(ctx, req)
	if err == nil {
		p.manifest, p.root = len(resp.Msg.BaseChunkSha256), len(resp.Msg.BaseSha256)
	}
	return resp, err
}

func TestPillar3ChunkedSnapshotResumeSkipsVerifiedChunks(t *testing.T) {
	testChunkedSnapshot(t, false, false, nil)
}

// The optional observer times only the second, independent checkpoint transfer.
func testChunkedSnapshot(t *testing.T, forgetBase, changeTail bool, start func() func()) {
	t.Helper()
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", false, "secondary:")
	f.balanceLeaders()

	const group = 2
	source := f.leader(group)
	recipient := f.stores[source.ID%3+1]
	s, r := source.node.localReplica(group), recipient.node.localReplica(group)
	target := s.shardState.Target()

	receiptKey := []byte("resume-1pc-receipt")
	receiptReq := f.onePhase(target, receiptKey, []byte("before-multi-chunk"))
	wantReceiptRev := f.apply(group, receiptReq)

	// Write > 1.5 MiB so the snapshot spans at least 2 chunks (snapshotChunk == 1 MiB).
	for i := range 12 {
		f.apply(group, f.onePhase(target, []byte(fmt.Sprintf("blob-%02d", i)), bytes.Repeat([]byte{byte(i + 1)}, 140<<10)))
		// Finish persisting each seed blob before admitting the next one.
		// This keeps a slow setup disk from saturating the write queue.
		// The interrupted transfer and its post-pause tail remain unfenced.
		if err := s.shardState.FlushApplied(s.shardState.Applied()); err != nil {
			t.Fatalf("persist snapshot seed blob %d: %v", i, err)
		}
	}
	f.wait("all voters caught up before pausing recipient", func() bool {
		for _, peer := range f.stores[1:4] {
			rep := peer.node.localReplica(group)
			if rep == nil || rep.raft.Leader() != s.replicaID || rep.raft.Applied() != s.raft.Applied() {
				return false
			}
		}
		return true
	})

	recipient.pauseRaftMessages.Store(true)
	defer recipient.pauseRaftMessages.Store(false)

	tailKey := []byte("resume-tail-key")
	wantTailRev := f.apply(group, f.onePhase(target, tailKey, []byte("after-pause")))

	// Keep the encoded result length stable across the two different cuts.
	if _, err := s.raft.Propose(f.ctx, nil); err != nil {
		t.Fatal(err)
	}
	index := s.raft.Applied()
	state, err := s.raft.Status(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := s.shardState.Snapshot(index)
	if err != nil {
		t.Fatal(err)
	}
	totalChunks := (uint64(len(image)) + snapshotChunk - 1) / snapshotChunk
	if totalChunks < 2 {
		t.Fatalf("expected >= 2 snapshot chunks, got %d (len=%d)", totalChunks, len(image))
	}
	sum := sha256.Sum256(image)
	voters := sortedIDs(state.Progress)
	raftSnapMsg := raftpb.Message{
		From: proto.Uint64(s.replicaID),
		To:   proto.Uint64(r.replicaID),
		Term: proto.Uint64(state.GetTerm()),
		Type: raftpb.MsgSnap.Enum(),
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(index),
			Term:      proto.Uint64(state.GetTerm()),
			ConfState: &raftpb.ConfState{Voters: voters},
		}},
	}
	wireMsg, err := marshalPeerMessage(&raftSnapMsg)
	if err != nil {
		t.Fatal(err)
	}
	baseHeader := &cluster.SnapshotHeader{
		Source:            &cluster.RaftPeer{StoreId: source.ID, ReplicaId: s.replicaID},
		Target:            &cluster.RaftPeer{StoreId: recipient.ID, ReplicaId: r.replicaID},
		Shard:             target,
		LastIncludedIndex: index,
		LastIncludedTerm:  state.GetTerm(),
		RaftMessage:       wireMsg,
		SizeBytes:         uint64(len(image)),
		PayloadSha256:     sum[:],
		FormatVersion:     snapshotFormat,
		TotalChunks:       totalChunks,
	}

	peerTransport := source.credentials.ClientTransport(identity.Store(recipient.ID))
	defer peerTransport.CloseIdleConnections()
	peerClient := clusterv1connect.NewRaftTransportServiceClient(&http.Client{Transport: peerTransport}, recipient.origin)

	// Step 1: Send header + chunk 0 only, then close prematurely to simulate an interrupted multi-GiB transfer.
	{
		stream := peerClient.InstallSnapshot(f.ctx)
		if err := stream.Send(&cluster.InstallSnapshotRequest{
			Frame: &cluster.InstallSnapshotRequest_Header{Header: proto.CloneOf(baseHeader)},
		}); err != nil {
			t.Fatal(err)
		}
		firstChunk := image[:snapshotChunk]
		chunkSum := sha256.Sum256(firstChunk)
		if err := stream.Send(&cluster.InstallSnapshotRequest{
			Frame: &cluster.InstallSnapshotRequest_Chunk{Chunk: &cluster.SnapshotChunk{
				ChunkIndex:  0,
				OffsetBytes: 0,
				Kind:        cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_SORTED_ENTRIES,
				ChunkSha256: chunkSum[:],
				Data:        firstChunk,
			}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.CloseAndReceive(); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatalf("incomplete stream returned %v, want CodeDataLoss", err)
		}
	}

	// Step 2: QuerySnapshotProgress must report 1 verified chunk (snapshotChunk bytes) durable for resume.
	progress, err := peerClient.QuerySnapshotProgress(f.ctx, connect.NewRequest(&cluster.QuerySnapshotProgressRequest{
		Shard:             target,
		Target:            &cluster.RaftPeer{StoreId: recipient.ID, ReplicaId: r.replicaID},
		LastIncludedIndex: index,
		LastIncludedTerm:  state.GetTerm(),
		PayloadSha256:     sum[:],
		FormatVersion:     snapshotFormat,
	}))
	if err != nil {
		t.Fatalf("QuerySnapshotProgress: %v", err)
	}
	if progress.Msg.GetVerifiedChunks() != 1 || progress.Msg.GetVerifiedBytes() != snapshotChunk {
		t.Fatalf("QuerySnapshotProgress = (%d chunks, %d bytes), want (1, %d)",
			progress.Msg.GetVerifiedChunks(), progress.Msg.GetVerifiedBytes(), snapshotChunk)
	}

	// Step 3: Resume via InstallSnapshot starting at StartChunkIndex = 1 WITHOUT resending chunk 0!
	{
		resumedHeader := proto.CloneOf(baseHeader)
		resumedHeader.StartChunkIndex = 1
		resumedHeader.StartOffsetBytes = snapshotChunk
		stream := peerClient.InstallSnapshot(f.ctx)
		if err := stream.Send(&cluster.InstallSnapshotRequest{
			Frame: &cluster.InstallSnapshotRequest_Header{Header: resumedHeader},
		}); err != nil {
			t.Fatal(err)
		}
		offset := uint64(snapshotChunk)
		rest := image[snapshotChunk:]
		for chunkIdx := uint64(1); len(rest) > 0; chunkIdx++ {
			frame := rest[:min(len(rest), snapshotChunk)]
			chunkSum := sha256.Sum256(frame)
			if err := stream.Send(&cluster.InstallSnapshotRequest{
				Frame: &cluster.InstallSnapshotRequest_Chunk{Chunk: &cluster.SnapshotChunk{
					ChunkIndex:  chunkIdx,
					OffsetBytes: offset,
					Kind:        cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_SORTED_ENTRIES,
					ChunkSha256: chunkSum[:],
					Data:        frame,
				}},
			}); err != nil {
				t.Fatal(err)
			}
			offset += uint64(len(frame))
			rest = rest[len(frame):]
		}
		reply, err := stream.CloseAndReceive()
		if err != nil {
			t.Fatalf("resumed InstallSnapshot failed: %v", err)
		}
		if reply.Msg.GetLastIncludedIndex() != index || reply.Msg.GetVerifiedChunks() != totalChunks {
			t.Fatalf("resumed InstallSnapshot reply = %+v, want index=%d verified=%d", reply.Msg, index, totalChunks)
		}
	}

	if r.raft.Applied() != index {
		t.Fatalf("recipient applied=%d after resumed install, want %d", r.raft.Applied(), index)
	}

	// A new index invalidates same-image resume. Exercise the production
	// sender and receiver with and without reusable data.
	if forgetBase {
		base, ok := r.raft.SelectedCheckpoint()
		if !ok || base.Sum != sum {
			t.Fatal("missing resumed base")
		}
		recipient.node.snapshotResume.ForgetBase(base)
	}
	if changeTail {
		f.apply(group, f.onePhase(target, []byte("zz-control"), bytes.Repeat([]byte{1}, 1024)))
	}
	if _, err := s.raft.Propose(f.ctx, nil); err != nil {
		t.Fatal(err)
	}
	newIndex := s.raft.Applied()
	f.wait("transferable checkpoint at the newer index", func() bool {
		err := s.raft.EnsureCheckpoint(f.ctx, newIndex)
		if err != nil && !errors.Is(err, consensus.ErrCheckpointBusy) {
			t.Fatal(err)
		}
		return err == nil
	})
	d, ok := s.raft.SelectedCheckpoint()
	if !ok || d.Sum == sum || newIndex <= index {
		t.Fatalf("expected an independent newer shard image at %d", newIndex)
	}
	raftSnapMsg.Snapshot.Metadata.Index = proto.Uint64(newIndex)
	raftSnapMsg.Snapshot.Data = d.Encode()
	probe := &snapshotProgressProbe{RaftTransportServiceClient: peerClient}
	peer := &storePeer{storeID: recipient.ID, raft: probe}
	var finish func()
	if start != nil {
		finish = start()
	}
	err = source.node.sendSnapshot(peer, delivery{group: group, local: s, msg: &raftSnapMsg})
	if finish != nil {
		finish()
	}
	if err != nil {
		t.Fatal(err)
	}
	metric := &source.node.raftCheckpoint
	metric.mu.Lock()
	sent := metric.sizes[raftRole(group)][consensus.CheckpointSend]
	metric.mu.Unlock()
	installed, ok := r.raft.SelectedCheckpoint()
	wantLiteral, manifestBytes, rootBytes := uint64(snapshotChunk), int(totalChunks)*sha256.Size, sha256.Size
	if changeTail || forgetBase {
		wantLiteral = d.Size
	}
	if forgetBase {
		manifestBytes, rootBytes = 0, 0
	}
	if probe.manifest != manifestBytes || probe.root != rootBytes {
		t.Fatalf("manifest=%d root=%d want %d and %d bytes", probe.manifest, probe.root, manifestBytes, rootBytes)
	}
	if !ok || installed != d || sent != wantLiteral || r.raft.Applied() != newIndex {
		t.Fatalf("incremental install at %d, selected=%+v want=%+v sent=%d", r.raft.Applied(), installed, d, sent)
	}
	t.Logf("new index %d after resumed index %d, image=%d literal=%d reused=%d manifest=%d root=%d",
		newIndex, index, d.Size, sent, d.Size-sent, probe.manifest, probe.root)

	// Resume staging directory must be cleaned up after final verification and atomic commit.
	resumeDir := filepath.Join(recipient.cfg.DataDir, "checkpoint-resume")
	entries, err := os.ReadDir(resumeDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".resume-") || strings.HasPrefix(entry.Name(), ".staging-") {
			t.Fatalf("leftover snapshot resume artifact after resumed install: %s", entry.Name())
		}
	}

	// Verify tail record and 1PC receipt survived on recipient.
	pin, err := r.shardState.PinCurrentRead(f.ctx, &cluster.GetRequest{
		Target:  target,
		Request: &kv.GetRequest{Keyspace: "default", Key: tailKey},
	})
	if err != nil {
		t.Fatal(err)
	}
	gotTail, err := pin.Get(f.ctx, &cluster.GetRequest{
		Target:  target,
		Request: &kv.GetRequest{Keyspace: "default", Key: tailKey},
	})
	_ = pin.Close()
	if err != nil || !bytes.Equal(gotTail.GetResponse().GetRecord().GetRevision(), wantTailRev) {
		t.Fatalf("recipient tail record mismatch: got=%v err=%v", gotTail, err)
	}
	if replay := f.apply(group, receiptReq); !bytes.Equal(replay, wantReceiptRev) {
		t.Fatalf("1PC receipt mismatch after resumed snapshot: %x != %x", replay, wantReceiptRev)
	}
}

func TestPillar3CoLocatedSplitSeekAndBidirectionalMergeShard(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", false, "default:6d")
	f.balanceLeaders()

	catLeader := func() *qualificationStore { return f.leader(catalogGroupID) }
	incarnation := catLeader().node.cfg.Incarnation

	allocTS := func(minAfter uint64) uint64 {
		ldr := catLeader()
		c := clusterv1connect.NewPlacementServiceClient(f.client(ldr, f.writer), ldr.origin)
		res, err := c.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{
			Count: 1, MinAfterTs: minAfter,
		}))
		if err != nil {
			t.Fatalf("AllocateTimestamp: %v", err)
		}
		return res.Msg.FirstTimestamp
	}

	submitTopology := func(req *cluster.SubmitTopologyChangeRequest) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		var lastErr error
		for f.ctx.Err() == nil && time.Now().Before(deadline) {
			ldr := catLeader()
			_, lastErr = f.admin(ldr, f.operator).SubmitTopologyChange(f.ctx, connect.NewRequest(req))
			if lastErr == nil {
				return
			}
			if connect.CodeOf(lastErr) != connect.CodeUnavailable {
				t.Fatalf("SubmitTopologyChange: %v", lastErr)
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("SubmitTopologyChange: %v", lastErr)
	}

	submitAndWait := func(req *cluster.SubmitTopologyChangeRequest, wantState cluster.TopologyChangeState) *cluster.TopologyChange {
		t.Helper()
		submitTopology(req)
		var final *cluster.TopologyChange
		f.wait(fmt.Sprintf("topology change %x -> %s", req.Id.RequestId, wantState), func() bool {
			cur := catLeader()
			res, err := f.admin(cur, f.operator).GetTopologyChange(f.ctx, connect.NewRequest(&cluster.GetTopologyChangeRequest{
				Id: req.Id,
			}))
			if err != nil {
				return false
			}
			op := res.Msg.GetOperation()
			if op.GetState() == wantState {
				if wantState == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED &&
					len(cur.node.catalog.ActiveTransitionShards()) != 0 {
					return false
				}
				final = op
				return true
			}
			if op.GetState() == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED && wantState != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED {
				t.Fatalf("topology change %x unexpectedly FAILED: %+v", req.Id.RequestId, op)
			}
			return false
		})
		return final
	}

	// Shard 3 initially owns ["default\x00m", +inf). Write left-half ("n-key") and right-half ("v-key") records.
	shard3Initial := catLeader().node.catalog.Route(3)
	leftKey := []byte("n-left")
	rightKey := []byte("v-right")
	leftRev := f.apply(3, f.onePhase(shard3Initial.Target, leftKey, []byte("left-v1")))
	rightOnePhaseReq := f.onePhase(shard3Initial.Target, rightKey, []byte("right-v1"))
	rightRev := f.apply(3, rightOnePhaseReq)

	// Step 1: Split Shard 3 at "default\x00t" -> Shard 3 ["default\x00m", "default\x00t") + Shard 4 ["default\x00t", +inf).
	splitID := &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{0x31}, 16)}
	submitAndWait(&cluster.SubmitTopologyChangeRequest{
		Id: splitID,
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target:           shard3Initial.Target,
			PhysicalSplitKey: mvcc.PhysicalPosition("default", []byte("t")),
		}},
	}, cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED)

	// Verify Layer 3B: all 3 co-located Stores seeded Shard 4 in-place via local Tarp seek (SeededInPlace == true, zero seed files).
	for id := uint64(1); id <= 3; id++ {
		st := f.stores[id].node
		rec, err := st.loadAssignment(4)
		if err != nil || rec == nil || !rec.SeededInPlace {
			t.Fatalf("Store %d Shard 4 assignment = %+v (err=%v), want SeededInPlace=true", id, rec, err)
		}
		if _, statErr := os.Stat(st.seedPath(rec)); !os.IsNotExist(statErr) {
			t.Fatalf("Store %d created flat seed file %s despite co-located local Tarp seek (err=%v)", id, st.seedPath(rec), statErr)
		}
	}

	// Commit a 2PC transaction (primary + secondary key on Shard 4) so Shard 4 holds both primaryFamily and resolvedFamily receipts.
	f.balanceLeaders()
	shard4Route := catLeader().node.catalog.Route(4)
	shard4Leader := f.leader(4)
	shard4TxnClient := clusterv1connect.NewTransactionServiceClient(f.client(shard4Leader, f.writer), shard4Leader.origin)
	committedTxnKey := []byte("w-2pc-primary")
	committedSecKey := []byte("x-2pc-secondary")
	startCommitted := allocTS(0)
	committedRef := &cluster.TxnRef{
		ClusterIncarnation: incarnation,
		Keyspace:           "default",
		PrimaryKey:         committedTxnKey,
		StartTs:            startCommitted,
		CoordinatorId:      "test-coordinator",
	}
	if pw, err := shard4TxnClient.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
		Target:      shard4Route.Target,
		Transaction: committedRef,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{committedTxnKey, committedSecKey}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{
				{Key: committedTxnKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("2pc-val")}},
				{Key: committedSecKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("2pc-sec-val")}},
			},
		},
	})); err != nil || pw.Msg.GetPrepared() == nil {
		t.Fatalf("Shard 4 Prewrite: %v, %v", pw, err)
	}
	commitTS := allocTS(startCommitted)
	fp, err := shard4TxnClient.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target:      shard4Route.Target,
		Transaction: committedRef,
		Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commitTS}},
	}))
	if err != nil || fp.Msg.GetStatus().GetCommitted().GetCommitTs() != commitTS {
		t.Fatalf("Shard 4 FinishPrimary: %v, %v", fp, err)
	}
	if _, err := shard4TxnClient.ResolveLocks(f.ctx, connect.NewRequest(&cluster.ResolveLocksRequest{
		Target: shard4Route.Target,
		Entries: []*cluster.ResolveLocksEntry{{
			Transaction:         committedRef,
			Keys:                [][]byte{committedSecKey},
			PushedPrimaryStatus: fp.Msg.GetStatus(),
		}},
	})); err != nil {
		t.Fatalf("Shard 4 ResolveLocks: %v", err)
	}

	// Step 2: Open an unresolved 2PC intent on Shard 4 and submit MergeShard(3, 4).
	// It MUST defer with DEFER_MERGE_QUIESCE (staying RUNNING without fencing Shard 4) until the intent resolves!
	openKey := []byte("y-open-intent")
	openStart := allocTS(commitTS)
	openRef := &cluster.TxnRef{
		ClusterIncarnation: incarnation,
		Keyspace:           "default",
		PrimaryKey:         openKey,
		StartTs:            openStart,
		CoordinatorId:      "test-coordinator",
	}
	if pw, err := shard4TxnClient.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
		Target:      shard4Route.Target,
		Transaction: openRef,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{openKey}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: openKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("in-flight")}}},
		},
	})); err != nil || pw.Msg.GetPrepared() == nil {
		t.Fatalf("open intent Prewrite: %v, %v", pw, err)
	}

	shard3Split := catLeader().node.catalog.Route(3)
	mergeID := &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{0x32}, 16)}
	submitTopology(&cluster.SubmitTopologyChangeRequest{
		Id: mergeID,
		Change: &cluster.SubmitTopologyChangeRequest_MergeShard{MergeShard: &cluster.MergeShard{
			LeftTarget:  shard3Split.Target,
			RightTarget: shard4Route.Target,
		}},
	})

	// Wait until Shard 4 stays IN_PROGRESS (un-fenced!) and verify live reads/writes on Shard 4 still succeed while deferring.
	time.Sleep(250 * time.Millisecond)
	{
		res, err := f.admin(catLeader(), f.operator).GetTopologyChange(f.ctx, connect.NewRequest(&cluster.GetTopologyChangeRequest{Id: mergeID}))
		if err != nil || res.Msg.GetOperation().GetState() != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS {
			t.Fatalf("expected MergeShard to remain IN_PROGRESS while open intent is active, got %v (err=%v)", res, err)
		}
		liveKey := []byte("z-live-during-defer")
		f.apply(4, f.onePhase(shard4Route.Target, liveKey, []byte("unblocked")))
	}

	// Now roll back the open primary intent on Shard 4 -> FinishPrimary atomically clears the primary lock, so MergeShard(3, 4) completes automatically!
	shard4Leader = f.leader(4)
	shard4TxnClient = clusterv1connect.NewTransactionServiceClient(f.client(shard4Leader, f.writer), shard4Leader.origin)
	if _, err := shard4TxnClient.FinishPrimary(f.ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target:      shard4Route.Target,
		Transaction: openRef,
		Decision:    &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}},
	})); err != nil {
		t.Fatalf("rollback open intent: %v", err)
	}

	f.wait("MergeShard(3, 4) SUCCEEDED after open intent resolved", func() bool {
		cur := catLeader()
		res, err := f.admin(cur, f.operator).GetTopologyChange(f.ctx, connect.NewRequest(&cluster.GetTopologyChangeRequest{Id: mergeID}))
		return err == nil && res.Msg.GetOperation().GetState() == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED
	})

	// Verify merged Shard 3 owns ["default\x00m", +inf) and Shard 4 is retired on all 3 Stores!
	mergedShard3 := catLeader().node.catalog.Route(3)
	if !bytes.Equal(mergedShard3.Range.Start, shard3Initial.Range.Start) || len(mergedShard3.Range.End) != 0 {
		t.Fatalf("merged Shard 3 range = [%x, %x), want [%x, +inf)", mergedShard3.Range.Start, mergedShard3.Range.End, shard3Initial.Range.Start)
	}
	f.wait("Shard 4 retired on all 3 Stores", func() bool {
		for id := uint64(1); id <= 3; id++ {
			st := f.stores[id].node
			rec, err := st.loadAssignment(4)
			if err != nil || rec == nil || !rec.Retired || st.localReplica(4) != nil {
				return false
			}
		}
		return true
	})

	// Verify KV records from both halves, 1PC receipt from Shard 4, and 2PC terminal primary receipt from Shard 4 all live on Shard 3!
	f.balanceLeaders()
	shard3Leader := f.leader(3)
	kvClient := clusterv1connect.NewStoreKVServiceClient(f.client(shard3Leader, f.writer), shard3Leader.origin)
	for _, tc := range []struct {
		key  []byte
		want []byte
		rev  []byte
	}{
		{leftKey, []byte("left-v1"), leftRev},
		{rightKey, []byte("right-v1"), rightRev},
		{committedTxnKey, []byte("2pc-val"), nil},
		{[]byte("z-live-during-defer"), []byte("unblocked"), nil},
	} {
		got, err := kvClient.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
			Target:  mergedShard3.Target,
			Request: &kv.GetRequest{Keyspace: "default", Key: tc.key},
		}))
		if err != nil || !bytes.Equal(got.Msg.GetResponse().GetRecord().GetValue(), tc.want) {
			t.Fatalf("merged Get(%q) = %v (err=%v), want %q", tc.key, got, err, tc.want)
		}
		if tc.rev != nil && !bytes.Equal(got.Msg.GetResponse().GetRecord().GetRevision(), tc.rev) {
			t.Fatalf("merged Get(%q) revision changed across split+merge", tc.key)
		}
	}

	// Replaying the 1PC request that originally executed prior to split/merge must return the exact original revision!
	rightOnePhaseReq.Target = mergedShard3.Target
	if replayRev := f.apply(3, rightOnePhaseReq); !bytes.Equal(replayRev, rightRev) {
		t.Fatalf("1PC receipt lost across MergeShard: got %x, want %x", replayRev, rightRev)
	}

	// Querying GetTerminalPrimaryStatus on Shard 3 (as Store peer) for the 2PC primary committed on Shard 4 must return COMMITTED @ commitTS!
	shard3PeerTxnClient := clusterv1connect.NewTransactionServiceClient(f.client(shard3Leader, f.stores[1].credentials), shard3Leader.origin)
	termRes, err := shard3PeerTxnClient.GetTerminalPrimaryStatus(f.ctx, connect.NewRequest(&cluster.GetTerminalPrimaryStatusRequest{
		Target:       mergedShard3.Target,
		Transactions: []*cluster.TxnRef{committedRef},
	}))
	if err != nil || len(termRes.Msg.GetResults()) != 1 ||
		termRes.Msg.GetResults()[0].GetStatus().GetCommitted().GetCommitTs() != commitTS {
		t.Fatalf("2PC terminal primary receipt lost across MergeShard: %v, %v", termRes, err)
	}

	// Step 3: Exercise remote mTLS StoreMergeService.ExportMergeSource (forceRemoteMergeExport=true) + empty right shard (0 entries)!
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].node.forceRemoteMergeExport.Store(true)
	}
	splitEmptyID := &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{0x33}, 16)}
	submitAndWait(&cluster.SubmitTopologyChangeRequest{
		Id: splitEmptyID,
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target:           mergedShard3.Target,
			PhysicalSplitKey: mvcc.PhysicalPosition("zz-empty", []byte("a")),
		}},
	}, cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED)

	leftAfterEmptySplit := catLeader().node.catalog.Route(3)
	rightEmptyShard := catLeader().node.catalog.Route(5)
	mergeRemoteEmptyID := &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{0x34}, 16)}
	submitAndWait(&cluster.SubmitTopologyChangeRequest{
		Id: mergeRemoteEmptyID,
		Change: &cluster.SubmitTopologyChangeRequest_MergeShard{MergeShard: &cluster.MergeShard{
			LeftTarget:  leftAfterEmptySplit.Target,
			RightTarget: rightEmptyShard.Target,
		}},
	}, cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED)

	// Step 4: Bounded quiesce expiry (EXPIRE_MERGE_QUIESCE -> TOPOLOGY_CHANGE_STATE_FAILED) when open intent exceeds budget!
	for id := uint64(1); id <= 3; id++ {
		st := f.stores[id].node
		st.mergeQuiesceMu.Lock()
		st.mergeQuiesceBudgetOverride = 80 * time.Millisecond
		st.mergeQuiesceMu.Unlock()
	}
	shard2Route := catLeader().node.catalog.Route(2)
	shard3AfterSecondMerge := catLeader().node.catalog.Route(3)
	f.balanceLeaders()
	shard3Leader = f.leader(3)
	shard3WriterTxnClient := clusterv1connect.NewTransactionServiceClient(f.client(shard3Leader, f.writer), shard3Leader.origin)
	stuckKey := []byte("n-stuck-intent")
	stuckStart := allocTS(openStart)
	stuckRef := &cluster.TxnRef{
		ClusterIncarnation: incarnation,
		Keyspace:           "default",
		PrimaryKey:         stuckKey,
		StartTs:            stuckStart,
		CoordinatorId:      "test-coordinator",
	}
	if pw, err := shard3WriterTxnClient.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
		Target:      shard3AfterSecondMerge.Target,
		Transaction: stuckRef,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{stuckKey}},
		WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: stuckKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("stuck")}}},
		},
	})); err != nil || pw.Msg.GetPrepared() == nil {
		t.Fatalf("stuck Prewrite: %v, %v", pw, err)
	}

	expireMergeID := &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{0x35}, 16)}
	expiredOp := submitAndWait(&cluster.SubmitTopologyChangeRequest{
		Id: expireMergeID,
		Change: &cluster.SubmitTopologyChangeRequest_MergeShard{MergeShard: &cluster.MergeShard{
			LeftTarget:  shard2Route.Target,
			RightTarget: shard3AfterSecondMerge.Target,
		}},
	}, cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED)
	if expiredOp.GetDetail() == "" {
		t.Fatalf("expected failure detail on expired MergeShard, got %+v", expiredOp)
	}
	// Both Shard 2 and Shard 3 must remain online and unfenced!
	f.apply(2, f.onePhase(catLeader().node.catalog.Route(2).Target, []byte("a-after-expire"), []byte("still-live")))
	f.apply(3, f.onePhase(catLeader().node.catalog.Route(3).Target, []byte("p-after-expire"), []byte("still-live")))
}

func TestPillar3HysteresisAndAutomaticMergeController(t *testing.T) {
	// 1. Default shipping mode must remain "off".
	baseEnv := map[string]string{
		"HITCH_STORE_SEEDS":           "1=https://127.0.0.1:9001,2=https://127.0.0.1:9002,3=https://127.0.0.1:9003",
		"HITCH_STORE_KEYSPACE_GRANTS": "coordinator/test-coordinator=default,operator/test-operator=default",
		"HITCH_STORE_DATA_DIR":        t.TempDir(),
		"HITCH_TLS_CA_FILE":           "/tmp/ca.pem",
		"HITCH_TLS_CERT_FILE":         "/tmp/cert.pem",
		"HITCH_TLS_KEY_FILE":          "/tmp/key.pem",
		"HITCH_STORE_ID":              "4",
		"HITCH_STORE_BOOTSTRAP":       "false",
	}
	cfg, err := config.Parse(nil, func(k string) (string, bool) {
		v, ok := baseEnv[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("config.Parse default: %v", err)
	}
	if cfg.TrafficSplitMode != "off" || cfg.ExecuteSplits || cfg.RecommendSplits {
		t.Fatalf("default auto-topology mode must be off: mode=%q execute=%v recommend=%v",
			cfg.TrafficSplitMode, cfg.ExecuteSplits, cfg.RecommendSplits)
	}

	// 2. Unit-verify 4x hysteresis, rising-traffic suppression, and split->merge oscillation prevention.
	pol := &SizeHysteresisPolicy{
		Mode:                     "size-and-traffic",
		SplitBytesThreshold:      64 << 20, // 64 MiB
		MergeBytesThreshold:      16 << 20, // 16 MiB (4x ratio)
		MinTransitionCooldownAge: 4,
	}
	if !pol.Valid() {
		t.Fatal("expected 4x SizeHysteresisPolicy to be valid")
	}
	if (&SizeHysteresisPolicy{Mode: "size", SplitBytesThreshold: 48 << 20, MergeBytesThreshold: 16 << 20, MinTransitionCooldownAge: 1}).Valid() {
		t.Fatal("expected < 4x hysteresis ratio (3x) to be rejected")
	}
	// Back-to-back split of a 64 MiB shard into two 32 MiB halves cannot immediately merge.
	if pol.MayAutoMergePair(
		ShardAutoTelemetry{EstimatedBytes: 32 << 20, AgeSinceLastTransition: 10},
		ShardAutoTelemetry{EstimatedBytes: 32 << 20, AgeSinceLastTransition: 10},
	) {
		t.Fatal("32 MiB + 32 MiB halves must not auto-merge when MergeBytesThreshold = 16 MiB")
	}
	// Young shards (< MinTransitionCooldownAge) cannot auto-merge even when tiny.
	if pol.MayAutoMergePair(
		ShardAutoTelemetry{EstimatedBytes: 1 << 20, AgeSinceLastTransition: 3},
		ShardAutoTelemetry{EstimatedBytes: 1 << 20, AgeSinceLastTransition: 10},
	) {
		t.Fatal("young shard below MinTransitionCooldownAge must not auto-merge")
	}
	// Rising traffic suppresses automatic merge even when tiny and mature.
	risingWindows := []splitWorkWindow{
		{work: [splitAttemptCount]splitWork{splitFirst: {Writes: 10, Bytes: 1000}}},
		{work: [splitAttemptCount]splitWork{splitFirst: {Writes: 50, Bytes: 5000}}},
	}
	if !TrafficRisingFromWindows(risingWindows) {
		t.Fatal("expected rising windows to report TrafficRising=true")
	}
	if pol.MayAutoMergePair(
		ShardAutoTelemetry{EstimatedBytes: 1 << 20, AgeSinceLastTransition: 10, TrafficRising: true},
		ShardAutoTelemetry{EstimatedBytes: 1 << 20, AgeSinceLastTransition: 10},
	) {
		t.Fatal("rising traffic must suppress auto-merge")
	}
	// Steady/cooling tiny mature pair is eligible!
	steadyWindows := []splitWorkWindow{
		{work: [splitAttemptCount]splitWork{splitFirst: {Writes: 50, Bytes: 5000}}},
		{work: [splitAttemptCount]splitWork{splitFirst: {Writes: 20, Bytes: 2000}}},
	}
	if TrafficRisingFromWindows(steadyWindows) {
		t.Fatal("expected cooling windows to report TrafficRising=false")
	}
	if !pol.MayAutoMergePair(
		ShardAutoTelemetry{EstimatedBytes: 4 << 20, AgeSinceLastTransition: 4, TrafficRising: false},
		ShardAutoTelemetry{EstimatedBytes: 4 << 20, AgeSinceLastTransition: 4, TrafficRising: false},
	) {
		t.Fatal("expected mature 4 MiB + 4 MiB <= 16 MiB pair with non-rising traffic to allow auto-merge")
	}

	// 3. Live 3-Store cluster automatic merge controller under mode="size-and-traffic".
	ensureTestPKI(t)
	f := openQualificationCluster(t, "size-and-traffic", false, "default:6d")
	f.balanceLeaders()
	catLeader := func() *qualificationStore { return f.leader(catalogGroupID) }
	incarnation := catLeader().node.cfg.Incarnation

	// Write one small record to Shard 2 and one small record to Shard 3.
	r2 := catLeader().node.catalog.Route(2)
	r3 := catLeader().node.catalog.Route(3)
	f.apply(2, f.onePhase(r2.Target, []byte("b-auto"), []byte("left")))
	f.apply(3, f.onePhase(r3.Target, []byte("p-auto"), []byte("right")))

	splitPol := testSplitPolicy()
	splitPol.Hysteresis = &SizeHysteresisPolicy{
		Mode:                     "size-and-traffic",
		SplitBytesThreshold:      8 << 20,
		MergeBytesThreshold:      2 << 20,
		MinTransitionCooldownAge: 2,
	}
	enabled := true
	var configured catalog.AutomaticCommandResult
	f.call(catLeader(), f.operator, http.MethodPost, automaticPolicyPath, automaticPolicyUpdate{
		Enabled: &enabled,
		Policy:  &splitPol,
		Limits: &catalog.AutomaticLimits{
			Operations: 8, OperationBytes: 4 << 20, Shards: 8, Active: 1, PerStore: 1, CooldownSecs: 60, FenceSecs: 30,
		},
	}, &configured, http.StatusOK)

	tickOnce := func() string {
		t.Helper()
		var out automaticTickResult
		f.wait("unthrottled automatic merge tick", func() bool {
			ldr := catLeader()
			if !ldr.node.automaticBusy.CompareAndSwap(false, true) {
				return false
			}
			ldr.node.automaticNext = time.Time{}
			ldr.node.automaticBusy.Store(false)
			code, raw, err := f.exchange(ldr, f.controller, http.MethodPost, automaticTickPath, automaticTickRequest{Incarnation: incarnation})
			if err != nil {
				t.Fatal(err)
			}
			if code == http.StatusConflict || code == http.StatusServiceUnavailable {
				return false
			}
			if code != http.StatusOK {
				t.Fatalf("automatic tick HTTP %d: %s", code, raw)
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatal(err)
			}
			return true
		})
		return out.Reason
	}

	// Tick 1: age is 0 (< MinAgeTicks=2), so merge must NOT fire yet (falls through to missing_evidence).
	if got := tickOnce(); got == "merge_admitted" {
		t.Fatalf("tick 1 admitted merge before MinAgeTicks=2")
	}
	// Tick 2: age is 1 (< MinAgeTicks=2).
	if got := tickOnce(); got == "merge_admitted" {
		t.Fatalf("tick 2 admitted merge before MinAgeTicks=2")
	}
	// Tick 3: age reaches 2 (== MinAgeTicks=2), combined size << 2 MiB, non-rising traffic -> merge_admitted!
	if got := tickOnce(); got != "merge_admitted" {
		t.Fatalf("tick 3 reason = %q, want \"merge_admitted\"", got)
	}

	// Wait for Shard 2 and Shard 3 to finish merging into full-domain Shard 2 [-inf, +inf)!
	f.wait("automatic MergeShard(2, 3) SUCCEEDED", func() bool {
		merged := catLeader().node.catalog.Route(2)
		return merged != nil && len(merged.Range.Start) == 0 && len(merged.Range.End) == 0 &&
			catLeader().node.catalog.Route(3) == nil
	})

	// Verify both records read back from merged Shard 2!
	merged2 := catLeader().node.catalog.Route(2)
	ldr2 := f.leader(2)
	kvClient := clusterv1connect.NewStoreKVServiceClient(f.client(ldr2, f.writer), ldr2.origin)
	for _, want := range []struct {
		k, v string
	}{{"b-auto", "left"}, {"p-auto", "right"}} {
		got, err := kvClient.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
			Target:  merged2.Target,
			Request: &kv.GetRequest{Keyspace: "default", Key: []byte(want.k)},
		}))
		if err != nil || string(got.Msg.GetResponse().GetRecord().GetValue()) != want.v {
			t.Fatalf("post-auto-merge Get(%q) = %v (err=%v), want %q", want.k, got, err, want.v)
		}
	}
}
