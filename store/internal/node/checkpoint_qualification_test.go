package node

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestCheckpointWireRejectionAndLostAcknowledgement(t *testing.T) {
	f := openQualificationCluster(t, "off", false, "secondary:")
	f.balanceLeaders()
	const group = 2
	source := f.leader(group)
	recipient := f.stores[source.ID%3+1]
	s, r := source.node.localReplica(group), recipient.node.localReplica(group)
	target := s.shardState.Target()
	key := []byte("checkpoint-receipt")
	first := f.onePhase(target, key, []byte("prior generation"))
	before := f.apply(group, first)
	// Force multiple frames without requiring a large-shard workload.
	for i := range 12 {
		f.apply(group, f.onePhase(target, []byte(fmt.Sprintf("frame-%02d", i)), bytes.Repeat([]byte{byte(i)}, 128<<10)))
	}
	last := f.onePhase(target, key, []byte("complete snapshot"))
	nextRequest := f.onePhase(target, []byte("after checkpoint"), []byte("newer acknowledgement"))
	f.wait("all voters following the serving replica with the complete baseline", func() bool {
		for _, peer := range f.stores[1:4] {
			other := peer.node.localReplica(group)
			if other == nil || other.raft.Leader() != s.replicaID || other.raft.Applied() != s.raft.Applied() {
				return false
			}
		}
		return true
	})
	recipient.pauseRaftMessages.Store(true)
	defer recipient.pauseRaftMessages.Store(false)
	revision := f.apply(group, last)
	makeSnapshot := func() (*cluster.SnapshotHeader, []byte) {
		t.Helper()
		index := s.raft.Applied()
		state, err := s.raft.Status(f.ctx)
		if err != nil || state.Lead != s.replicaID || state.GetCommit() < index {
			t.Fatalf("snapshot source is not the committed leader: %v, %v", state, err)
		}
		image, err := s.shardState.Snapshot(index)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(image)
		voters := sortedIDs(state.Progress)
		if len(voters) != 3 {
			t.Fatalf("snapshot source lost voters: %v", voters)
		}
		wire, err := marshalPeerMessage(&raftpb.Message{
			From: proto.Uint64(s.replicaID), To: proto.Uint64(r.replicaID), Term: proto.Uint64(state.GetTerm()),
			Type: raftpb.MsgSnap.Enum(), Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(index), Term: proto.Uint64(state.GetTerm()), ConfState: &raftpb.ConfState{Voters: voters},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return &cluster.SnapshotHeader{
			Source: &cluster.RaftPeer{StoreId: source.ID, ReplicaId: s.replicaID},
			Target: &cluster.RaftPeer{StoreId: recipient.ID, ReplicaId: r.replicaID}, Shard: target,
			LastIncludedIndex: index, LastIncludedTerm: state.GetTerm(), RaftMessage: wire,
			SizeBytes: uint64(len(image)), PayloadSha256: sum[:], FormatVersion: snapshotFormat,
			TotalChunks: (uint64(len(image)) + snapshotChunk - 1) / snapshotChunk,
		}, image
	}
	header, image := makeSnapshot()
	if len(image) <= snapshotChunk || header.LastIncludedIndex <= r.raft.Applied() {
		t.Fatal("snapshot must require multiple frames and be ahead of the recipient")
	}
	storage := s.shardState.MaintenanceStats().Storage
	t.Logf("format=%d image_bytes=%d max_data_frame_bytes=%d receiver_slots=%d sender_slots=%d capture_slots=%d source_index_keys=%d source_value_cache_bytes=%d",
		snapshotFormat, len(image), snapshotChunk, cap(recipient.node.snapSlots), cap(source.node.snapSendSlots),
		cap(source.node.captureSlots), storage.LiveKeys, storage.ValueCache.UsedBytes)

	checkpointPointer := filepath.Join(recipient.cfg.DataDir, "state-2", "CURRENT")
	pointer := func() []byte {
		t.Helper()
		return mustReadBootstrapFile(t, checkpointPointer)
	}
	stageClean := func() {
		t.Helper()
		entries, err := os.ReadDir(recipient.node.snapshotStaging)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".staging-") {
				t.Fatalf("snapshot RPC left a partial stage: %s", entry.Name())
			}
		}
	}
	send := func(head *cluster.SnapshotHeader, payload []byte, drop bool) (*cluster.InstallSnapshotResponse, error) {
		t.Helper()
		transport := source.credentials.ClientTransport(identity.Store(recipient.ID))
		defer transport.CloseIdleConnections()
		client := &http.Client{Transport: transport}
		if drop {
			client.Transport = lostCheckpointReply{transport}
		}
		head = proto.CloneOf(head)
		if len(payload) == 0 {
			head.TotalChunks = 0
		} else {
			head.TotalChunks = (uint64(len(payload)) + snapshotChunk - 1) / snapshotChunk
		}
		wire := clusterv1connect.NewRaftTransportServiceClient(client, recipient.origin)
		stream := wire.InstallSnapshot(f.ctx)
		err := stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Header{Header: head}})
		var chunkIndex, offset uint64
		for len(payload) != 0 && err == nil {
			frame := payload[:min(len(payload), snapshotChunk)]
			chunkSum := sha256.Sum256(frame)
			err = stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Chunk{
				Chunk: &cluster.SnapshotChunk{
					ChunkIndex:  chunkIndex,
					OffsetBytes: offset,
					Kind:        cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_METADATA,
					ChunkSha256: chunkSum[:],
					Data:        frame,
				},
			}})
			chunkIndex++
			offset += uint64(len(frame))
			payload = payload[len(frame):]
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		reply, err := stream.CloseAndReceive()
		if err != nil {
			return nil, err
		}
		return reply.Msg, nil
	}
	prior, applied := pointer(), r.raft.Applied()
	expectRejection := func(name string, head *cluster.SnapshotHeader, data []byte, want connect.Code) {
		t.Helper()
		reply, err := send(head, data, false)
		if connect.CodeOf(err) != want || reply != nil || r.raft.Applied() != applied || !bytes.Equal(pointer(), prior) {
			t.Fatalf("%s changed durable state or returned unexpected outcome: %v, %v", name, reply, err)
		}
		stageClean()
		t.Logf("%s: %v, CURRENT unchanged", name, err)
	}
	corrupt := bytes.Clone(image)
	corrupt[len(corrupt)-1] ^= 1
	expectRejection("corrupt payload", header, corrupt, connect.CodeDataLoss)
	expectRejection("short payload", header, image[:len(image)-1], connect.CodeDataLoss)
	mismatch := proto.CloneOf(header)
	mismatch.Shard.MembershipVersion++
	expectRejection("header/image target mismatch", mismatch, image, connect.CodeInvalidArgument)
	if reply, err := send(header, image, true); reply != nil || !errors.Is(err, errCheckpointReplyLost) {
		t.Fatalf("did not lose the completed snapshot response: %v, %v", reply, err)
	}
	prior, applied = pointer(), r.raft.Applied()
	if applied != header.LastIncludedIndex {
		t.Fatalf("the lost response did not follow durable installation: applied=%d header=%d", applied, header.LastIncludedIndex)
	}
	if reply, err := send(header, image, false); err != nil || reply.GetLastIncludedIndex() != applied || !bytes.Equal(pointer(), prior) {
		t.Fatalf("retry changed the already durable generation: %v, %v", reply, err)
	}
	stageClean()
	t.Logf("lost final reply at index %d; retry acknowledged exactly the same durable generation", applied)
	next := f.apply(group, nextRequest)
	nextHeader, nextImage := makeSnapshot()
	if reply, err := send(nextHeader, nextImage, false); err != nil || reply.GetLastIncludedIndex() <= applied {
		t.Fatalf("newer checkpoint could not install: %v, %v", reply, err)
	}
	prior, applied = pointer(), r.raft.Applied()
	expectRejection("superseded checkpoint", header, image, connect.CodeFailedPrecondition)
	f.stop(recipient)
	recipient.pauseRaftMessages.Store(false)
	f.start(recipient.ID)
	m := recipient.node.localReplica(group).shardState
	if !bytes.Equal(pointer(), prior) || m.Applied() < applied {
		t.Fatal("restart did not retain the last complete generation")
	}
	for _, record := range []*kv.Record{
		{Key: key, Value: []byte("complete snapshot"), Revision: revision},
		{Key: []byte("after checkpoint"), Value: []byte("newer acknowledgement"), Revision: next},
	} {
		query := &cluster.GetRequest{Target: target, Request: &kv.GetRequest{Keyspace: "default", Key: record.Key}}
		pin, err := m.PinCurrentRead(f.ctx, query)
		if err != nil {
			t.Fatal(err)
		}
		result, err := pin.Get(f.ctx, query)
		if err = errors.Join(err, pin.Close()); err != nil || !proto.Equal(result.GetResponse().GetRecord(), record) {
			t.Fatalf("reopened generation lost a record or acknowledgement: %v, %v", result, err)
		}
	}
	if replay := f.apply(group, first); !bytes.Equal(replay, before) {
		t.Fatalf("superseding a checkpoint changed an earlier 1PC receipt: %x != %x", replay, before)
	}
	stageClean()
}

var errCheckpointReplyLost = errors.New("qualification: snapshot response lost after server completion")

type lostCheckpointReply struct{ http.RoundTripper }

func (t lostCheckpointReply) RoundTrip(request *http.Request) (*http.Response, error) {
	reply, err := t.RoundTripper.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	_, discard := io.Copy(io.Discard, reply.Body)
	return nil, errors.Join(errCheckpointReplyLost, discard, reply.Body.Close())
}
