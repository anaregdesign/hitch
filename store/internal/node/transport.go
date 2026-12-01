package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	snapshotFormat = 1
	snapshotChunk  = 1024 * 1024
	maxSnapshot    = 1024 * 1024 * 1024
	peerQueueBytes = 32 * 1024 * 1024
	maxRaftBatch   = 128
)

type delivery struct {
	group uint64
	msg   *raftpb.Message
	size  int
}

type peer struct {
	id        uint64
	transport *http.Transport
	raft      clusterv1connect.RaftTransportServiceClient
	catalog   clusterv1connect.PlacementServiceClient
	outbound  chan delivery
	snapshots chan delivery
	mu        sync.Mutex
	queued    int
}

func newPeer(credentials *identity.Credentials, id uint64, origin string) *peer {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = credentials.ClientTLS(identity.Store(id))
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	opts := []connect.ClientOption{connect.WithReadMaxBytes(maxInternal), connect.WithSendMaxBytes(maxInternal)}
	return &peer{
		id: id, transport: transport,
		raft:     clusterv1connect.NewRaftTransportServiceClient(client, origin, opts...),
		catalog:  clusterv1connect.NewPlacementServiceClient(client, origin, opts...),
		outbound: make(chan delivery, 256), snapshots: make(chan delivery, 4),
	}
}

func (n *Node) enqueue(group uint64, messages []*raftpb.Message) {
	for _, msg := range messages {
		peer := n.peers[msg.GetTo()]
		if peer == nil {
			continue
		}
		if msg.GetType() == raftpb.MessageType_MsgSnap {
			select {
			case peer.snapshots <- delivery{group: group, msg: msg}:
			case <-n.ctx.Done():
			default:
				if n.ready.Load() {
					n.groups[group].group.ReportSnapshot(peer.id, false)
				}
			}
			continue
		}
		peer.offer(delivery{group: group, msg: msg, size: proto.Size(msg)})
	}
}

func (p *peer) offer(item delivery) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if item.size > peerQueueBytes-p.queued {
		return
	}
	select {
	case p.outbound <- item:
		p.queued += item.size
	default:
	}
}

func (p *peer) dequeue(item delivery) {
	p.mu.Lock()
	p.queued -= item.size
	p.mu.Unlock()
}

func (n *Node) startPeer(p *peer) {
	n.worker.Go(func() {
		defer p.transport.CloseIdleConnections()
		for {
			select {
			case <-n.ctx.Done():
				return
			case entry := <-p.outbound:
				p.dequeue(entry)
				n.sendBatch(p, entry)
			}
		}
	})
	n.worker.Go(func() {
		for {
			select {
			case <-n.ctx.Done():
				return
			case entry := <-p.snapshots:
				err := n.sendSnapshot(p, entry)
				n.groups[entry.group].group.ReportSnapshot(p.id, err == nil)
			}
		}
	})
}

func (n *Node) sendBatch(p *peer, first delivery) {
	batch := &cluster.SendMessagesRequest{
		SourceStoreId: n.cfg.StoreID, TargetStoreId: p.id, ClusterIncarnation: n.cfg.Incarnation,
	}
	item := first
	for {
		wire, err := proto.Marshal(item.msg)
		if err == nil {
			message := &cluster.RaftMessage{
				ShardId: item.group, SourceReplicaId: item.msg.GetFrom(), TargetReplicaId: item.msg.GetTo(), Payload: wire,
			}
			batch.Messages = append(batch.Messages, message)
			if proto.Size(batch) > maxInternal {
				batch.Messages = batch.Messages[:len(batch.Messages)-1]
				n.deliverBatch(p, batch)
				batch.Messages = []*cluster.RaftMessage{message}
				if proto.Size(batch) > maxInternal {
					n.groups[item.group].group.ReportUnreachable(p.id)
					batch.Messages = nil
				}
			}
		}
		if len(batch.Messages) == maxRaftBatch {
			break
		}
		select {
		case item = <-p.outbound:
			p.dequeue(item)
			continue
		default:
		}
		break
	}
	n.deliverBatch(p, batch)
}

func (n *Node) deliverBatch(p *peer, batch *cluster.SendMessagesRequest) {
	if len(batch.Messages) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, 2*time.Second)
	defer cancel()
	if _, err := p.raft.SendMessages(ctx, connect.NewRequest(batch)); err != nil {
		for _, entry := range batch.Messages {
			n.groups[entry.ShardId].group.ReportUnreachable(p.id)
		}
	}
}

func (n *Node) SendMessages(ctx context.Context, req *connect.Request[cluster.SendMessagesRequest]) (*connect.Response[cluster.SendMessagesResponse], error) {
	if err := n.authorizeRaft(ctx, req.Msg.SourceStoreId, req.Msg.TargetStoreId, req.Msg.ClusterIncarnation); err != nil {
		return nil, err
	}
	if count := len(req.Msg.Messages); count == 0 || count > maxRaftBatch {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid Raft batch size")
	}
	messages := make([]*raftpb.Message, len(req.Msg.Messages))
	for i, entry := range req.Msg.Messages {
		if entry == nil || n.groups[entry.ShardId] == nil ||
			entry.SourceReplicaId != req.Msg.SourceStoreId || entry.TargetReplicaId != req.Msg.TargetStoreId {
			return nil, rpcError(connect.CodePermissionDenied, "Raft peer is not assigned to the shard")
		}
		message := new(raftpb.Message)
		if err := proto.Unmarshal(entry.Payload, message); err != nil || message.GetFrom() != entry.SourceReplicaId ||
			message.GetTo() != entry.TargetReplicaId || message.GetType() == raftpb.MessageType_MsgSnap ||
			raft.IsLocalMsg(message.GetType()) {
			return nil, rpcError(connect.CodeInvalidArgument, "invalid Raft message envelope")
		}
		messages[i] = message
	}
	for i, message := range messages {
		if err := n.groups[req.Msg.Messages[i].ShardId].group.Step(ctx, message); err != nil {
			return nil, proposalError(err)
		}
	}
	return connect.NewResponse(new(cluster.SendMessagesResponse)), nil
}

func (n *Node) authorizeRaft(ctx context.Context, source, target uint64, incarnation []byte) error {
	peer, err := permit(ctx, "store")
	if err != nil {
		return err
	}
	if !bytes.Equal(incarnation, n.cfg.Incarnation) {
		return rpcError(connect.CodeFailedPrecondition, "different cluster incarnation")
	}
	if peer != identity.Store(source) || n.peers[source] == nil || target != n.cfg.StoreID {
		return rpcError(connect.CodePermissionDenied, "Raft transport identity does not match the envelope")
	}
	return nil
}

func (n *Node) sendSnapshot(p *peer, entry delivery) error {
	message := proto.CloneOf(entry.msg)
	snapshot := message.GetSnapshot()
	payload := snapshot.GetData()
	if len(payload) == 0 || len(payload) > maxSnapshot {
		return errors.New("snapshot payload is outside the supported bounds")
	}
	snapshot.Data = nil
	raftWire, err := proto.Marshal(message)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(payload)
	metadata := snapshot.GetMetadata()
	ctx, cancel := context.WithTimeout(n.ctx, 2*time.Minute)
	defer cancel()
	stream := p.raft.InstallSnapshot(ctx)
	header := &cluster.SnapshotHeader{
		Shard:             n.groups[entry.group].route.Target,
		Source:            &cluster.RaftPeer{StoreId: n.cfg.StoreID, ReplicaId: n.cfg.StoreID},
		Target:            &cluster.RaftPeer{StoreId: p.id, ReplicaId: p.id},
		LastIncludedIndex: metadata.GetIndex(), LastIncludedTerm: metadata.GetTerm(),
		RaftMessage: raftWire, SizeBytes: uint64(len(payload)), PayloadSha256: digest[:], FormatVersion: snapshotFormat,
	}
	if err := stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Header{Header: header}}); err != nil {
		return err
	}
	for chunk := range slices.Chunk(payload, snapshotChunk) {
		if err := stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Data{Data: chunk}}); err != nil {
			return err
		}
	}
	resp, err := stream.CloseAndReceive()
	if err != nil {
		return err
	}
	if resp.Msg.LastIncludedIndex != header.LastIncludedIndex {
		return fmt.Errorf("snapshot receiver returned index %d, want %d", resp.Msg.LastIncludedIndex, header.LastIncludedIndex)
	}
	return nil
}

func (n *Node) InstallSnapshot(ctx context.Context, stream *connect.ClientStream[cluster.InstallSnapshotRequest]) (*connect.Response[cluster.InstallSnapshotResponse], error) {
	if !stream.Receive() {
		return nil, rpcError(connect.CodeInvalidArgument, "snapshot header required")
	}
	header := stream.Msg().GetHeader()
	if header == nil || header.Shard == nil || header.Source == nil || header.Target == nil {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot header")
	}
	if err := n.authorizeRaft(ctx, header.Source.StoreId, header.Target.StoreId, header.Shard.ClusterIncarnation); err != nil {
		return nil, err
	}
	current := n.groups[header.Shard.ShardId]
	if current == nil || header.Source.StoreId != header.Source.ReplicaId || header.Target.StoreId != header.Target.ReplicaId ||
		!proto.Equal(current.route.Target, header.Shard) {
		return nil, rpcError(connect.CodePermissionDenied, "snapshot peers are not assigned to the shard")
	}
	if header.FormatVersion != snapshotFormat || header.SizeBytes == 0 || header.SizeBytes > maxSnapshot ||
		len(header.PayloadSha256) != sha256.Size || header.LastIncludedIndex == 0 || header.LastIncludedTerm == 0 {
		return nil, rpcError(connect.CodeInvalidArgument, "unsupported snapshot format or size")
	}
	message := new(raftpb.Message)
	if err := proto.Unmarshal(header.RaftMessage, message); err != nil || message.GetType() != raftpb.MessageType_MsgSnap ||
		message.GetFrom() != header.Source.ReplicaId || message.GetTo() != header.Target.ReplicaId || message.GetTerm() == 0 ||
		len(message.GetSnapshot().GetData()) != 0 ||
		message.GetSnapshot().GetMetadata().GetIndex() != header.LastIncludedIndex ||
		message.GetSnapshot().GetMetadata().GetTerm() != header.LastIncludedTerm {
		return nil, rpcError(connect.CodeInvalidArgument, "Raft snapshot envelope does not match the header")
	}
	select {
	case n.snapSlots <- struct{}{}:
		defer func() { <-n.snapSlots }()
	default:
		return nil, rpcError(connect.CodeResourceExhausted, "all snapshot staging slots are in use")
	}
	file, err := os.CreateTemp(n.cfg.DataDir, "snapshot-stage-*")
	if err != nil {
		return nil, proposalError(err)
	}
	defer os.Remove(file.Name())
	defer file.Close()
	digest := sha256.New()
	writer := io.MultiWriter(file, digest)
	var size uint64
	for stream.Receive() {
		chunk := stream.Msg().GetData()
		if len(chunk) == 0 || len(chunk) > snapshotChunk || uint64(len(chunk)) > header.SizeBytes-size {
			return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot data frame")
		}
		if _, err := writer.Write(chunk); err != nil {
			return nil, proposalError(err)
		}
		size += uint64(len(chunk))
	}
	if err := stream.Err(); err != nil {
		return nil, proposalError(err)
	}
	if size != header.SizeBytes || !bytes.Equal(digest.Sum(nil), header.PayloadSha256) {
		return nil, rpcError(connect.CodeDataLoss, "snapshot length or digest mismatch")
	}
	payload, err := os.ReadFile(file.Name())
	if err != nil {
		return nil, proposalError(err)
	}
	message.GetSnapshot().Data = payload
	if err := current.group.Install(ctx, message); err != nil {
		if errors.Is(err, consensus.ErrSnapshotStale) {
			return nil, rpcError(connect.CodeFailedPrecondition, "snapshot was superseded")
		}
		return nil, proposalError(err)
	}
	return connect.NewResponse(&cluster.InstallSnapshotResponse{LastIncludedIndex: header.LastIncludedIndex}), nil
}
