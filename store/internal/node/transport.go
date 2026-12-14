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
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	snapshotFormat     = storeCompatibility
	snapshotChunk      = checkpoint.ChunkBytes
	snapshotFrame      = snapshotChunk + (64 << 10)
	maxCatalogSnapshot = catalog.MaxSnapshotBytes
	maxRaftBatch       = 128
)

// Zero is not a valid first Protobuf tag. Old and new Stores reject
// incompatible Raft envelopes before admitting any message in the batch.
var raftWirePrefix = []byte{0, snapshotFormat}

func marshalPeerMessage(message *raftpb.Message) ([]byte, error) {
	return proto.MarshalOptions{}.MarshalAppend(bytes.Clone(raftWirePrefix), message)
}

func unmarshalPeerMessage(raw []byte, message *raftpb.Message) error {
	if !bytes.HasPrefix(raw, raftWirePrefix) {
		return errors.New("unsupported Raft peer format")
	}
	return proto.Unmarshal(raw[len(raftWirePrefix):], message)
}

func cleanCheckpointStages(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return err
	}
	files, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, file := range files {
		if !file.IsDir() && strings.HasPrefix(file.Name(), ".staging-") {
			if err := os.Remove(filepath.Join(path, file.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

type delivery struct {
	group    uint64
	local    *raftReplica
	msg      *raftpb.Message
	size     int
	queuedAt time.Time
}

// storePeer holds the connection and RPC clients for a remote Store.
type storePeer struct {
	messaging clusterv1connect.MessagingServiceClient
	storeID   uint64
	origin    string
	client    *http.Client
	transport *http.Transport
	raft      clusterv1connect.RaftTransportServiceClient
	placement clusterv1connect.PlacementServiceClient
	merge     clusterv1connect.StoreMergeServiceClient
	txn       clusterv1connect.TransactionServiceClient
	outbound  *raftPeerQueue
	snapshots chan delivery
}

type simulatedRTTTransport struct {
	base http.RoundTripper
	rtt  time.Duration
}

func (t *simulatedRTTTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	half := max(t.rtt/2, time.Nanosecond)
	if err := sleepWithContext(req.Context(), half); err != nil {
		return nil, err
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	// SendMessages delivers one-way Raft frames (MsgApp / MsgAppResp, MsgHeartbeat / MsgHeartbeatResp),
	// so applying rtt/2 on each leg models a full 1x RTT per consensus round-trip.
	// Request/response Store-to-Store RPCs pay rtt/2 outbound + rtt/2 inbound = 1x RTT.
	if !strings.HasSuffix(req.URL.Path, "/SendMessages") {
		if err := sleepWithContext(req.Context(), max(t.rtt-half, 0)); err != nil {
			_ = resp.Body.Close()
			return nil, err
		}
	}
	return resp, nil
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

const policyHeader = "Hitch-Messaging-Policy"

type policyTransport struct {
	base   http.RoundTripper
	digest string
}

func (p policyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	copy := req.Clone(req.Context())
	copy.Header.Set(policyHeader, p.digest)
	return p.base.RoundTrip(copy)
}

func newStorePeer(credentials *identity.Credentials, storeID uint64, origin string, networkRTT time.Duration, policy string) *storePeer {
	transport := credentials.ClientTransport(identity.Store(storeID))
	roundTripper := http.RoundTripper(transport)
	if networkRTT > 0 {
		roundTripper = &simulatedRTTTransport{base: transport, rtt: networkRTT}
	}
	if policy != "" {
		roundTripper = policyTransport{base: roundTripper, digest: policy}
	}
	client := &http.Client{
		Transport:     roundTripper,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	opts := []connect.ClientOption{
		connect.WithCodec(pooledProtoCodec{}),
		connect.WithAcceptCompression("gzip", nil, nil),
		connect.WithReadMaxBytes(maxInternal),
		connect.WithSendMaxBytes(maxInternal),
	}
	return &storePeer{
		storeID: storeID, origin: origin, client: client, transport: transport,
		raft:      clusterv1connect.NewRaftTransportServiceClient(client, origin, opts...),
		placement: clusterv1connect.NewPlacementServiceClient(client, origin, opts...),
		merge:     clusterv1connect.NewStoreMergeServiceClient(client, origin, opts...),
		txn:       clusterv1connect.NewTransactionServiceClient(client, origin, opts...),
		messaging: clusterv1connect.NewMessagingServiceClient(client, origin, opts...),
		snapshots: make(chan delivery, 4),
	}
}

func (n *Node) enqueue(groupID uint64, messages []*raftpb.Message) {
	local := n.localReplica(groupID)
	if n.ctx.Err() != nil || local == nil {
		return
	}
	for _, msg := range messages {
		if msg.GetFrom() != local.replicaID {
			continue
		}
		peer := n.storePeer(local.storeForReplica(msg.GetTo()))
		if peer == nil {
			continue
		}
		entry := delivery{group: groupID, local: local, msg: msg}
		if msg.GetType() == raftpb.MessageType_MsgSnap {
			select {
			case peer.snapshots <- entry:
			case <-n.ctx.Done():
			default:
				local.raft.ReportSnapshot(msg.GetTo(), false)
			}
			continue
		}
		entry.size = raftEnvelopeSize(entry)
		if result := peer.outbound.offer(entry); result == peerOfferByteLimit || result == peerOfferMessageLimit {
			n.raftTransport.reject(raftRole(groupID), result)
		}
	}
}

func raftEnvelopeSize(entry delivery) int {
	// SendMessagesRequest.messages contains one length-delimited RaftMessage.
	// The first three RaftMessage fields are nonzero IDs. Field four is the payload.
	size := protowire.SizeTag(1) + protowire.SizeVarint(entry.group) +
		protowire.SizeTag(2) + protowire.SizeVarint(entry.msg.GetFrom()) +
		protowire.SizeTag(3) + protowire.SizeVarint(entry.msg.GetTo()) +
		protowire.SizeTag(4) + protowire.SizeBytes(len(raftWirePrefix)+proto.Size(entry.msg))
	return protowire.SizeTag(3) + protowire.SizeBytes(size)
}

func (n *Node) startStorePeer(p *storePeer) {
	p.outbound = newRaftPeerQueue(maxInternal - proto.Size(n.newRaftBatch(p)))
	n.worker.Go(func() { n.dispatchPeer(p, peerCatalogLane) })
	n.worker.Go(func() { n.dispatchPeer(p, peerShardLane) })
	n.worker.Go(func() { n.dispatchPeer(p, peerStandbyLane) })
	n.worker.Go(func() {
		defer p.transport.CloseIdleConnections()
		for {
			select {
			case <-n.ctx.Done():
				return
			case entry := <-p.snapshots:
				err := n.sendSnapshot(p, entry)
				entry.local.raft.ReportSnapshot(entry.msg.GetTo(), err == nil)
			}
		}
	})
}

func (n *Node) dispatchPeer(p *storePeer, lane peerDispatchLane) {
	defer p.transport.CloseIdleConnections()
	defer p.outbound.close()
	var storage [maxRaftBatch]delivery
	for {
		count := p.outbound.take(n.ctx, lane, storage[:])
		if count == 0 {
			return
		}
		entries := storage[:count]
		n.raftTransport.observeQueue(lane.role(), entries)
		n.sendBatch(p, lane, entries)
		p.outbound.complete(lane, entries)
		clear(entries)
	}
}

func (n *Node) newRaftBatch(p *storePeer) *cluster.SendMessagesRequest {
	return &cluster.SendMessagesRequest{
		SourceStoreId: n.cfg.StoreID, TargetStoreId: p.storeID, ClusterIncarnation: n.cfg.Incarnation,
	}
}

func (n *Node) sendBatch(p *storePeer, lane peerDispatchLane, entries []delivery) {
	batch := n.newRaftBatch(p)
	batch.Messages = make([]*cluster.RaftMessage, 0, len(entries))
	for _, item := range entries {
		if n.localReplica(item.group) != item.local {
			continue
		}
		wire, err := marshalPeerMessage(item.msg)
		if err != nil {
			continue
		}
		batch.Messages = append(batch.Messages, &cluster.RaftMessage{
			ShardId: item.group, SourceReplicaId: item.msg.GetFrom(), TargetReplicaId: item.msg.GetTo(), Payload: wire,
		})
	}
	if len(batch.Messages) == 0 {
		return
	}
	switch lane {
	case peerShardLane:
		p.outbound.startPrimarySend()
	case peerStandbyLane:
		n.raftTransport.standbyBatches.Add(1)
	}
	n.deliverBatch(p, batch)
}

func (n *Node) deliverBatch(p *storePeer, batch *cluster.SendMessagesRequest) {
	if len(batch.Messages) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, 2*time.Second)
	defer cancel()
	err := n.sendPeerBatch(ctx, p, batch)
	if err == nil {
		return
	}
	if raftMembershipRejected(err) {
		if groups := splitShardGroups(batch.Messages); len(groups) > 1 {
			// A receiver may have stepped some messages before rejecting
			// membership in another group. Raft accepts duplicate messages.
			// These retries share the original deadline and have no nested retry.
			for _, group := range groups {
				request := &cluster.SendMessagesRequest{
					SourceStoreId: batch.SourceStoreId, TargetStoreId: batch.TargetStoreId,
					ClusterIncarnation: batch.ClusterIncarnation, Messages: group,
				}
				if ctx.Err() != nil || n.sendPeerBatch(ctx, p, request) != nil {
					n.reportPeerUnreachable(group)
				}
			}
			return
		}
	}
	n.reportPeerUnreachable(batch.Messages)
}

func (n *Node) sendPeerBatch(ctx context.Context, p *storePeer, batch *cluster.SendMessagesRequest) error {
	start := time.Now()
	_, err := p.raft.SendMessages(ctx, connect.NewRequest(batch))
	elapsed := time.Since(start)
	n.raftTransport.observeSend(raftRole(batch.Messages[0].ShardId), rpcOutcome(nil, err), elapsed, len(batch.Messages))
	return err
}

func (n *Node) reportPeerUnreachable(messages []*cluster.RaftMessage) {
	for _, entry := range messages {
		if local := n.localReplica(entry.ShardId); local != nil && local.replicaID == entry.SourceReplicaId {
			local.raft.ReportUnreachable(entry.TargetReplicaId)
		}
	}
}

func splitShardGroups(messages []*cluster.RaftMessage) [][]*cluster.RaftMessage {
	var groups [][]*cluster.RaftMessage
	byGroup := make(map[uint64]int)
	for _, message := range messages {
		id := message.GetShardId()
		if id <= catalogGroupID {
			return nil
		}
		index, exists := byGroup[id]
		if !exists {
			index = len(groups)
			byGroup[id] = index
			groups = append(groups, nil)
		}
		groups[index] = append(groups[index], message)
	}
	return groups
}

func raftMembershipRejected(err error) bool {
	var wire *connect.Error
	if !errors.As(err, &wire) || wire.Code() != connect.CodePermissionDenied || !connect.IsWireError(err) {
		return false
	}
	for _, detail := range wire.Details() {
		value, err := detail.Value()
		if failure, ok := value.(*cluster.RoutingFailure); err == nil && ok &&
			failure.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET {
			return true
		}
	}
	return false
}

func (n *Node) SendMessages(ctx context.Context, req *connect.Request[cluster.SendMessagesRequest]) (*connect.Response[cluster.SendMessagesResponse], error) {
	if err := n.authorizeRaft(ctx, req.Msg.SourceStoreId, req.Msg.TargetStoreId, req.Msg.ClusterIncarnation); err != nil {
		return nil, err
	}
	if count := len(req.Msg.Messages); count == 0 || count > maxRaftBatch {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid Raft batch size")
	}
	messages := make([]*raftpb.Message, len(req.Msg.Messages))
	recipients := make([]*raftReplica, len(req.Msg.Messages))
	for i, entry := range req.Msg.Messages {
		if entry == nil {
			return nil, rpcError(connect.CodeInvalidArgument, "nil Raft message envelope")
		}
		message := new(raftpb.Message)
		if err := unmarshalPeerMessage(entry.Payload, message); err != nil || message.GetFrom() != entry.SourceReplicaId ||
			message.GetTo() != entry.TargetReplicaId || message.GetType() == raftpb.MessageType_MsgSnap ||
			raft.IsLocalMsg(message.GetType()) {
			return nil, rpcError(connect.CodeInvalidArgument, "invalid Raft message envelope")
		}
		messages[i] = message
		local, err := n.assignedReplica(entry.ShardId, req.Msg.SourceStoreId, entry.SourceReplicaId, entry.TargetReplicaId)
		if err != nil {
			return nil, err
		}
		recipients[i] = local
	}
	for start := 0; start < len(messages); {
		local := recipients[start]
		end := start + 1
		for end < len(messages) && recipients[end] == local {
			end++
		}
		began := time.Now()
		err := local.raft.StepVerifiedBatch(ctx, messages[start:end], local.joining)
		if err != nil {
			err = peerStepError(err)
		}
		n.raftTransport.observeAdmission(raftRole(req.Msg.Messages[start].ShardId), rpcOutcome(nil, err), time.Since(began))
		if err != nil {
			return nil, err
		}
		start = end
	}
	return connect.NewResponse(new(cluster.SendMessagesResponse)), nil
}

func (n *Node) authorizeRaft(ctx context.Context, source, target uint64, incarnation []byte) error {
	caller, err := permit(ctx, identity.StoreRole)
	if err != nil {
		return err
	}
	if !bytes.Equal(incarnation, n.cfg.Incarnation) {
		return rpcError(connect.CodeFailedPrecondition, "different cluster incarnation")
	}
	if source == target || caller != identity.Store(source) || n.storePeer(source) == nil || target != n.cfg.StoreID {
		return rpcError(connect.CodePermissionDenied, "Raft transport identity does not match the envelope")
	}
	return nil
}

func (n *Node) assignedReplica(groupID, sourceStore, sourceReplica, targetReplica uint64) (*raftReplica, error) {
	local := n.localReplica(groupID)
	if local == nil || local.replicaID != targetReplica || local.storeForReplica(sourceReplica) != sourceStore {
		return nil, raftMembershipError("Raft peer is not assigned to the group")
	}
	return local, nil
}

func peerStepError(err error) error {
	if errors.Is(err, consensus.ErrPeerNotMember) {
		return raftMembershipError("Raft peer is outside the applied membership")
	}
	return proposalError(err)
}

func raftMembershipError(message string) error {
	err := connect.NewError(connect.CodePermissionDenied, errors.New(message))
	detail, encodeErr := connect.NewErrorDetail(&cluster.RoutingFailure{
		Reason: cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET,
	})
	if encodeErr == nil {
		err.AddDetail(detail)
	}
	return err
}

func snapshotResumeKey(
	shard *cluster.ShardTarget,
	targetReplicaID, lastIncludedIndex, lastIncludedTerm uint64,
	formatVersion uint32,
	payloadSHA256 []byte,
) (checkpoint.ResumeKey, bool) {
	if shard == nil || shard.ShardId == 0 || shard.RangeEpoch == 0 || shard.MembershipVersion == 0 ||
		len(shard.ClusterIncarnation) != 16 || targetReplicaID == 0 ||
		lastIncludedIndex == 0 || lastIncludedTerm == 0 || len(payloadSHA256) != sha256.Size {
		return checkpoint.ResumeKey{}, false
	}
	return checkpoint.ResumeKey{
		ShardID:           shard.ShardId,
		RangeEpoch:        shard.RangeEpoch,
		MembershipVersion: shard.MembershipVersion,
		Incarnation:       [16]byte(shard.ClusterIncarnation),
		TargetReplicaID:   targetReplicaID,
		LastIncludedIndex: lastIncludedIndex,
		LastIncludedTerm:  lastIncludedTerm,
		FormatVersion:     formatVersion,
		PayloadSHA256:     [sha256.Size]byte(payloadSHA256),
	}, true
}

func validSnapshotChunkKind(kind cluster.SnapshotChunkKind) bool {
	return kind == cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_METADATA ||
		kind == cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_SORTED_ENTRIES
}

func (n *Node) snapshotBase(local *raftReplica, target checkpoint.ResumeKey) (checkpoint.Descriptor, []byte) {
	if local.shardState != nil {
		if d, ok := local.raft.SelectedCheckpoint(); ok {
			return d, n.snapshotResume.BaseManifest(target, d)
		}
	}
	return checkpoint.Descriptor{}, nil
}

func matchesSnapshotChunk(manifest []byte, index uint64, sum []byte) bool {
	return index > 0 && index < uint64(len(manifest)/sha256.Size) &&
		bytes.Equal(sum, manifest[index*sha256.Size:(index+1)*sha256.Size])
}

func (n *Node) QuerySnapshotProgress(ctx context.Context, req *connect.Request[cluster.QuerySnapshotProgressRequest]) (*connect.Response[cluster.QuerySnapshotProgressResponse], error) {
	caller, err := permit(ctx, identity.StoreRole)
	if err != nil {
		return nil, err
	}
	sourceStoreID, ok := caller.StoreID()
	if !ok || req.Msg.GetShard() == nil || req.Msg.GetTarget() == nil {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot progress query")
	}
	if err := n.authorizeRaft(ctx, sourceStoreID, req.Msg.Target.StoreId, req.Msg.Shard.ClusterIncarnation); err != nil {
		return nil, err
	}
	local := n.localReplica(req.Msg.Shard.ShardId)
	if local == nil || local.replicaID != req.Msg.Target.ReplicaId || !local.hasStore(sourceStoreID) {
		return nil, raftMembershipError("Raft peer is not assigned to the group")
	}
	if req.Msg.FormatVersion != snapshotFormat {
		return nil, rpcError(connect.CodeInvalidArgument, "unsupported snapshot format")
	}
	key, ok := snapshotResumeKey(
		req.Msg.Shard,
		req.Msg.Target.ReplicaId,
		req.Msg.LastIncludedIndex,
		req.Msg.LastIncludedTerm,
		req.Msg.FormatVersion,
		req.Msg.PayloadSha256,
	)
	if !ok {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot progress query")
	}
	verifiedChunks, verifiedBytes := n.snapshotResume.Progress(key)
	response := &cluster.QuerySnapshotProgressResponse{
		VerifiedChunks: verifiedChunks,
		VerifiedBytes:  verifiedBytes,
	}
	if base, sums := n.snapshotBase(local, key); len(sums) != 0 {
		response.BaseSha256, response.BaseChunkSha256 = base.Sum[:], sums
	}
	return connect.NewResponse(response), nil
}

func (n *Node) sendSnapshot(p *storePeer, entry delivery) (err error) {
	group := raftRole(entry.group)
	started := time.Now()
	defer func() { n.raftCheckpoint.observer(group)(consensus.CheckpointSend, time.Since(started), err == nil) }()
	select {
	case n.snapSendSlots <- struct{}{}:
		defer func() { <-n.snapSendSlots }()
	default:
		return consensus.ErrCheckpointBusy
	}
	if n.localReplica(entry.group) != entry.local {
		return errors.New("snapshot sender was retired")
	}
	snapshot := entry.msg.GetSnapshot()
	payload := snapshot.GetData()
	target := entry.local.route.Load().Target
	var source io.ReadSeeker
	var descriptor checkpoint.Descriptor
	if entry.local.shardState != nil {
		file, desc, err := entry.local.raft.OpenCheckpoint(payload)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, file.Close()) }()
		route, err := mvcc.SnapshotRouteFrom(file)
		if err != nil {
			return err
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return err
		}
		target = route.Target
		source, descriptor = file, desc
	} else {
		if len(payload) == 0 || len(payload) > maxCatalogSnapshot {
			return errors.New("Catalog snapshot payload is outside the supported bounds")
		}
		source = bytes.NewReader(payload)
		descriptor = checkpoint.Descriptor{Size: uint64(len(payload)), Sum: sha256.Sum256(payload)}
	}
	metadata := snapshot.GetMetadata()
	raftWire, err := marshalPeerMessage(&raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(entry.msg.GetFrom()), To: proto.Uint64(entry.msg.GetTo()),
		Term: proto.Uint64(entry.msg.GetTerm()), Snapshot: &raftpb.Snapshot{Metadata: metadata},
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(n.ctx, 2*time.Minute)
	defer cancel()
	totalChunks := (descriptor.Size + snapshotChunk - 1) / snapshotChunk
	targetPeer := &cluster.RaftPeer{StoreId: p.storeID, ReplicaId: entry.msg.GetTo()}

	var startChunk, startOffset uint64
	var baseRoot, manifest []byte
	if totalChunks > 1 {
		queryCtx, queryCancel := context.WithTimeout(ctx, 2*time.Second)
		progress, progressErr := p.raft.QuerySnapshotProgress(queryCtx, connect.NewRequest(&cluster.QuerySnapshotProgressRequest{
			Shard:             target,
			Target:            targetPeer,
			LastIncludedIndex: metadata.GetIndex(),
			LastIncludedTerm:  metadata.GetTerm(),
			PayloadSha256:     descriptor.Sum[:],
			FormatVersion:     snapshotFormat,
		}))
		queryCancel()
		if progressErr == nil && entry.local.shardState != nil {
			root, sums := progress.Msg.BaseSha256, progress.Msg.BaseChunkSha256
			if len(root) == sha256.Size && !bytes.Equal(root, descriptor.Sum[:]) &&
				len(sums) >= 2*sha256.Size && len(sums) <= checkpoint.MaxManifestBytes && len(sums)%sha256.Size == 0 {
				baseRoot, manifest = root, sums
			}
		}
		if progressErr == nil && progress.Msg.VerifiedChunks > 0 && progress.Msg.VerifiedChunks < totalChunks &&
			progress.Msg.VerifiedBytes == progress.Msg.VerifiedChunks*snapshotChunk && progress.Msg.VerifiedBytes < descriptor.Size {
			if _, seekErr := source.Seek(int64(progress.Msg.VerifiedBytes), io.SeekStart); seekErr == nil {
				startChunk = progress.Msg.VerifiedChunks
				startOffset = progress.Msg.VerifiedBytes
			} else {
				_, _ = source.Seek(0, io.SeekStart)
			}
		}
	}

	stream := p.raft.InstallSnapshot(ctx)
	header := &cluster.SnapshotHeader{
		Shard:             target,
		Source:            &cluster.RaftPeer{StoreId: n.cfg.StoreID, ReplicaId: entry.msg.GetFrom()},
		Target:            targetPeer,
		LastIncludedIndex: metadata.GetIndex(), LastIncludedTerm: metadata.GetTerm(),
		RaftMessage: raftWire, SizeBytes: descriptor.Size, PayloadSha256: descriptor.Sum[:],
		FormatVersion: snapshotFormat, TotalChunks: totalChunks,
		StartChunkIndex: startChunk, StartOffsetBytes: startOffset,
		BaseSha256: baseRoot,
	}
	if err := stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Header{Header: header}}); err != nil {
		return err
	}
	buffer := make([]byte, snapshotChunk)
	chunkIndex, offset := startChunk, startOffset
	var sent uint64
	for remaining := descriptor.Size - startOffset; remaining > 0; {
		if err := ctx.Err(); err != nil || n.localReplica(entry.group) != entry.local {
			return errors.Join(err, errors.New("snapshot send interrupted"))
		}
		chunk := buffer[:min(remaining, snapshotChunk)]
		if _, err := io.ReadFull(source, chunk); err != nil {
			return err
		}
		kind := cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_METADATA
		if entry.local.shardState != nil && chunkIndex > 0 {
			kind = cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_SORTED_ENTRIES
		}
		chunkSum := sha256.Sum256(chunk)
		data := chunk
		if matchesSnapshotChunk(manifest, chunkIndex, chunkSum[:]) {
			kind = cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_REFERENCE
			data = nil
		}
		if err := stream.Send(&cluster.InstallSnapshotRequest{
			Frame: &cluster.InstallSnapshotRequest_Chunk{
				Chunk: &cluster.SnapshotChunk{
					ChunkIndex:  chunkIndex,
					OffsetBytes: offset,
					Kind:        kind,
					ChunkSha256: chunkSum[:],
					Data:        data,
				},
			},
		}); err != nil {
			return err
		}
		sent += uint64(len(data))
		chunkIndex++
		offset += uint64(len(chunk))
		remaining -= uint64(len(chunk))
		if remaining > 0 {
			if err := n.operations.paceBackgroundIO(ctx); err != nil {
				return err
			}
		}
	}
	resp, err := stream.CloseAndReceive()
	if err != nil {
		return err
	}
	if resp.Msg.LastIncludedIndex != header.LastIncludedIndex {
		return fmt.Errorf("snapshot receiver returned index %d, want %d", resp.Msg.LastIncludedIndex, header.LastIncludedIndex)
	}
	n.raftCheckpoint.size(group, consensus.CheckpointSend, sent)
	return nil
}

type snapshotBaseReader struct {
	file     *os.File
	base     checkpoint.Descriptor
	manifest []byte
	buffer   []byte
}

func (n *Node) openSnapshotBase(local *raftReplica, key checkpoint.ResumeKey, header *cluster.SnapshotHeader) (*snapshotBaseReader, error) {
	if local.shardState == nil || len(header.BaseSha256) != sha256.Size ||
		header.TotalChunks != (header.SizeBytes+snapshotChunk-1)/snapshotChunk ||
		header.StartChunkIndex >= header.TotalChunks || header.StartOffsetBytes != header.StartChunkIndex*snapshotChunk {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid incremental snapshot header")
	}
	base, manifest := n.snapshotBase(local, key)
	if len(manifest) == 0 || !bytes.Equal(base.Sum[:], header.BaseSha256) {
		return nil, rpcError(connect.CodeFailedPrecondition, "snapshot base was superseded")
	}
	file, _, err := local.raft.OpenCheckpoint(base.Encode())
	if err != nil {
		n.snapshotResume.ForgetBase(base)
		return nil, rpcError(connect.CodeFailedPrecondition, "snapshot base is unavailable")
	}
	return &snapshotBaseReader{file: file, base: base, manifest: manifest}, nil
}

func (b *snapshotBaseReader) read(chunk *cluster.SnapshotChunk, size uint64) ([]byte, error) {
	if b == nil || len(chunk.Data) != 0 || !matchesSnapshotChunk(b.manifest, chunk.ChunkIndex, chunk.ChunkSha256) ||
		chunk.OffsetBytes != chunk.ChunkIndex*snapshotChunk || chunk.OffsetBytes >= size || chunk.OffsetBytes >= b.base.Size {
		return nil, checkpoint.ErrChunkFrame
	}
	length := min(snapshotChunk, size-chunk.OffsetBytes)
	if length != min(snapshotChunk, b.base.Size-chunk.OffsetBytes) {
		return nil, checkpoint.ErrChunkFrame
	}
	if b.buffer == nil {
		b.buffer = make([]byte, snapshotChunk)
	}
	data := b.buffer[:length]
	_, err := b.file.ReadAt(data, int64(chunk.OffsetBytes))
	return data, err
}

func (n *Node) InstallSnapshot(ctx context.Context, stream *connect.ClientStream[cluster.InstallSnapshotRequest]) (_ *connect.Response[cluster.InstallSnapshotResponse], err error) {
	if !stream.Receive() {
		if err := stream.Err(); err != nil {
			return nil, err
		}
		return nil, rpcError(connect.CodeInvalidArgument, "snapshot header required")
	}
	header := stream.Msg().GetHeader()
	if header == nil || header.Shard == nil || header.Source == nil || header.Target == nil {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot header")
	}
	if err := n.authorizeRaft(ctx, header.Source.StoreId, header.Target.StoreId, header.Shard.ClusterIncarnation); err != nil {
		return nil, err
	}
	current, err := n.assignedReplica(header.Shard.ShardId, header.Source.StoreId, header.Source.ReplicaId, header.Target.ReplicaId)
	if err != nil {
		return nil, err
	}
	group := raftRole(header.Shard.ShardId)
	started := time.Now()
	defer func() { n.raftCheckpoint.observer(group)(consensus.CheckpointInstall, time.Since(started), err == nil) }()
	if err := current.raft.CheckPeer(ctx, header.Source.ReplicaId, raftpb.MsgSnap, current.joining); err != nil {
		return nil, peerStepError(err)
	}
	limit := uint64(checkpoint.MaxBytes)
	if current.shardState == nil {
		limit = maxCatalogSnapshot
	}
	resumeKey, validKey := snapshotResumeKey(
		header.Shard,
		header.Target.ReplicaId,
		header.LastIncludedIndex,
		header.LastIncludedTerm,
		header.FormatVersion,
		header.PayloadSha256,
	)
	if !validKey || header.FormatVersion != snapshotFormat || header.SizeBytes == 0 || header.SizeBytes > limit ||
		header.TotalChunks == 0 || header.TotalChunks > header.SizeBytes {
		return nil, rpcError(connect.CodeInvalidArgument, "unsupported snapshot format or size")
	}
	message := new(raftpb.Message)
	if err := unmarshalPeerMessage(header.RaftMessage, message); err != nil || message.GetType() != raftpb.MessageType_MsgSnap ||
		message.GetFrom() != header.Source.ReplicaId || message.GetTo() != header.Target.ReplicaId || message.GetTerm() == 0 ||
		len(message.GetSnapshot().GetData()) != 0 ||
		message.GetSnapshot().GetMetadata().GetIndex() != header.LastIncludedIndex ||
		message.GetSnapshot().GetMetadata().GetTerm() != header.LastIncludedTerm {
		return nil, rpcError(connect.CodeInvalidArgument, "Raft snapshot envelope does not match the header")
	}
	membership := message.GetSnapshot().GetMetadata().GetConfState()
	targetReplica := header.Target.ReplicaId
	if !slices.Contains(membership.GetVoters(), targetReplica) && !slices.Contains(membership.GetVotersOutgoing(), targetReplica) &&
		!slices.Contains(membership.GetLearners(), targetReplica) && !slices.Contains(membership.GetLearnersNext(), targetReplica) {
		return nil, rpcError(connect.CodeFailedPrecondition, "Raft snapshot omits the recipient replica")
	}
	select {
	case n.snapSlots <- struct{}{}:
		defer func() { <-n.snapSlots }()
	default:
		return nil, rpcError(connect.CodeResourceExhausted, "all snapshot staging slots are in use")
	}
	required := header.SizeBytes - min(header.StartOffsetBytes, header.SizeBytes)
	if current.shardState != nil {
		required += header.SizeBytes // The durable artifact and prepared Tarp generation coexist.
	}
	if err := checkpoint.CheckSpace(n.snapshotStaging, required); err != nil {
		return nil, snapshotStageError(err)
	}
	var base *snapshotBaseReader
	if len(header.BaseSha256) != 0 {
		base, err = n.openSnapshotBase(current, resumeKey, header)
		if err != nil {
			return nil, err
		}
		defer base.file.Close()
	}
	writer, err := n.snapshotResume.Begin(
		ctx,
		resumeKey,
		header.SizeBytes,
		header.TotalChunks,
		header.StartChunkIndex,
		header.StartOffsetBytes,
		snapshotChunk,
	)
	if err != nil {
		switch {
		case errors.Is(err, checkpoint.ErrResumeOffset):
			return nil, rpcError(connect.CodeFailedPrecondition, err.Error())
		case errors.Is(err, checkpoint.ErrResumeActive):
			return nil, rpcError(connect.CodeResourceExhausted, err.Error())
		case errors.Is(err, checkpoint.ErrChunkFrame):
			return nil, rpcError(connect.CodeInvalidArgument, err.Error())
		default:
			return nil, snapshotStageError(err)
		}
	}
	defer func() { _ = writer.Close() }()

	paced := n.paceWriter(ctx, io.Discard)
	for stream.Receive() {
		chunk := stream.Msg().GetChunk()
		reference := chunk.GetKind() == cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_REFERENCE
		if chunk == nil || !reference && !validSnapshotChunkKind(chunk.Kind) {
			return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot chunk frame")
		}
		data := chunk.Data
		if reference {
			data, err = base.read(chunk, header.SizeBytes)
			if errors.Is(err, checkpoint.ErrChunkFrame) {
				return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot reference")
			}
			if err != nil {
				n.snapshotResume.ForgetBase(base.base)
				return nil, rpcError(connect.CodeDataLoss, "unreadable snapshot base")
			}
		}
		if err := writer.AppendChunk(ctx, chunk.ChunkIndex, chunk.OffsetBytes, chunk.ChunkSha256, data); err != nil {
			if reference && errors.Is(err, checkpoint.ErrChunkDigest) {
				n.snapshotResume.ForgetBase(base.base)
			}
			switch {
			case errors.Is(err, checkpoint.ErrChunkFrame):
				return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot chunk frame")
			case errors.Is(err, checkpoint.ErrChunkDigest), errors.Is(err, checkpoint.ErrIncompleteStream):
				return nil, rpcError(connect.CodeDataLoss, "snapshot chunk digest or length mismatch")
			default:
				return nil, snapshotStageError(err)
			}
		}
		if _, err := paced.Write(data); err != nil {
			return nil, proposalError(err)
		}
	}
	if err := stream.Err(); err != nil {
		// Preserve Connect's receive status, including the per-frame size limit.
		return nil, err
	}
	artifact, verifiedChunks, err := writer.Commit(ctx)
	if err != nil {
		switch {
		case errors.Is(err, checkpoint.ErrIncompleteStream):
			return nil, rpcError(connect.CodeDataLoss, "snapshot length mismatch")
		case errors.Is(err, checkpoint.ErrDigestMismatch):
			return nil, rpcError(connect.CodeDataLoss, "snapshot digest mismatch")
		default:
			return nil, snapshotStageError(err)
		}
	}
	defer func() {
		if cleanupErr := artifact.Close(); cleanupErr != nil && err == nil {
			err = proposalError(cleanupErr)
		}
	}()
	file, err := artifact.Open()
	if err != nil {
		return nil, proposalError(err)
	}
	if current.shardState != nil {
		route, err := mvcc.SnapshotRouteFrom(file)
		err = errors.Join(err, file.Close())
		if err != nil || !proto.Equal(route.Target, header.Shard) {
			return nil, rpcError(connect.CodeInvalidArgument, "snapshot application target does not match the header")
		}
	} else {
		payload, err := io.ReadAll(io.LimitReader(file, int64(maxCatalogSnapshot)))
		if err = errors.Join(err, file.Close()); err != nil {
			return nil, proposalError(err)
		}
		if !proto.Equal(current.Route().Target, header.Shard) {
			return nil, rpcError(connect.CodeInvalidArgument, "snapshot catalog target does not match the header")
		}
		message.GetSnapshot().Data = payload
	}
	authorized, err := n.assignedReplica(header.Shard.ShardId, header.Source.StoreId, header.Source.ReplicaId, header.Target.ReplicaId)
	if err != nil {
		return nil, err
	}
	if authorized != current {
		return nil, rpcError(connect.CodePermissionDenied, "the snapshot recipient was retired")
	}
	if current.shardState != nil {
		err = current.raft.InstallCheckpoint(ctx, message, artifact, current.joining, func() bool {
			local, err := n.assignedReplica(header.Shard.ShardId, header.Source.StoreId, header.Source.ReplicaId, header.Target.ReplicaId)
			return err == nil && local == current
		})
		if err == nil {
			writer.RememberBase()
		}
	} else {
		err = current.raft.InstallVerified(ctx, message, current.joining)
	}
	if err != nil {
		if errors.Is(err, checkpoint.ErrSpace) || errors.Is(err, syscall.ENOSPC) {
			return nil, snapshotStageError(err)
		}
		if errors.Is(err, consensus.ErrSnapshotStale) || errors.Is(err, mvcc.ErrStaleTarget) {
			return nil, rpcError(connect.CodeFailedPrecondition, "snapshot was superseded")
		}
		return nil, peerStepError(err)
	}
	n.raftCheckpoint.size(group, consensus.CheckpointInstall, header.SizeBytes-header.StartOffsetBytes)
	return connect.NewResponse(&cluster.InstallSnapshotResponse{
		LastIncludedIndex: header.LastIncludedIndex,
		VerifiedChunks:    verifiedChunks,
		VerifiedBytes:     header.SizeBytes,
	}), nil
}

func snapshotStageError(err error) error {
	if errors.Is(err, checkpoint.ErrSpace) || errors.Is(err, checkpoint.ErrSize) || errors.Is(err, syscall.ENOSPC) {
		return connect.NewError(connect.CodeResourceExhausted, err)
	}
	return proposalError(err)
}
