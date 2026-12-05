package node

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestRaftPeerQueueBudgets(t *testing.T) {
	const firstGroup, secondGroup, thirdGroup = catalogGroupID + 1, catalogGroupID + 2, catalogGroupID + 3
	t.Run("messages", func(t *testing.T) {
		q := newRaftPeerQueue(maxInternal)
		offer := func(group uint64, want peerOfferResult) {
			t.Helper()
			if got := q.offer(delivery{group: group, size: 1}); got != want {
				t.Fatalf("group %d offer = %d, want %d", group, got, want)
			}
		}
		for range peerShardGroupMessages {
			offer(firstGroup, peerOfferAccepted)
		}
		offer(firstGroup, peerOfferMessageLimit)
		for range peerQueueMessages - peerRoleReservedItems - peerShardGroupMessages {
			offer(secondGroup, peerOfferAccepted)
		}
		offer(thirdGroup, peerOfferMessageLimit)
		for range peerRoleReservedItems {
			offer(catalogGroupID, peerOfferAccepted)
		}
		offer(catalogGroupID, peerOfferMessageLimit)
		batch := make([]delivery, maxRaftBatch)
		batch = batch[:q.take(t.Context(), peerShardLane, batch)]
		if len(batch) != peerShardGroupMessages || batch[0].group != firstGroup {
			t.Fatalf("unexpected first dispatch: %+v", batch)
		}
		offer(thirdGroup, peerOfferMessageLimit)
		q.complete(peerShardLane, batch)
		offer(thirdGroup, peerOfferAccepted)
	})

	t.Run("bytes", func(t *testing.T) {
		const large = 6 << 20
		q := newRaftPeerQueue(maxInternal)
		offer := func(group uint64, size int, want peerOfferResult) {
			t.Helper()
			if got := q.offer(delivery{group: group, size: size}); got != want {
				t.Fatalf("group %d offer of %d bytes = %d, want %d", group, size, got, want)
			}
		}
		offer(firstGroup, maxInternal+1, peerOfferByteLimit)
		offer(firstGroup, large, peerOfferAccepted)
		offer(firstGroup, large, peerOfferAccepted)
		offer(firstGroup, large, peerOfferByteLimit)
		offer(secondGroup, large, peerOfferAccepted)
		offer(secondGroup, large, peerOfferAccepted)
		offer(thirdGroup, 1, peerOfferByteLimit)
		offer(catalogGroupID, maxInternal, peerOfferAccepted)
		offer(catalogGroupID, 1, peerOfferByteLimit)
		batch := make([]delivery, maxRaftBatch)
		batch = batch[:q.take(t.Context(), peerShardLane, batch)]
		if len(batch) != 1 || batch[0].group != firstGroup {
			t.Fatalf("unexpected dispatch %+v", batch)
		}
		offer(thirdGroup, 1, peerOfferByteLimit)
		q.complete(peerShardLane, batch)
		offer(thirdGroup, 1, peerOfferAccepted)
		batch = batch[:q.take(t.Context(), peerShardLane, batch)]
		if len(batch) != 1 || batch[0].group != secondGroup {
			t.Fatalf("remaining group work bypassed the ready FIFO: %+v", batch)
		}
	})
}

func TestRaftPeerQueueSharedBatchRetainsChargesUntilCompletion(t *testing.T) {
	const first, second, independent = catalogGroupID + 1, catalogGroupID + 2, catalogGroupID + 3
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	q := newRaftPeerQueue(64)
	offer := func(group uint64, size int) {
		t.Helper()
		if got := q.offer(delivery{group: group, size: size}); got != peerOfferAccepted {
			t.Fatalf("group %d offer = %d", group, got)
		}
	}
	offer(first, 32)
	offer(second, 32)
	batch := make([]delivery, maxRaftBatch)
	if count := q.take(ctx, peerShardLane, batch); count != 2 || batch[0].group != first || batch[1].group != second {
		t.Fatalf("shared batch has %d messages: %+v", count, batch[:count])
	}
	q.primarySince = time.Now().Add(-peerStandbyAfter)
	offer(first, 4)
	offer(second, 8)
	offer(independent, 16)
	next := make([]delivery, maxRaftBatch)
	if count := q.take(ctx, peerStandbyLane, next); count != 1 || next[0].group != independent {
		t.Fatalf("shared RPC groups were available before completion: %+v", next[:count])
	}
	if q.bytes[raftShard] != 92 || q.items[raftShard] != 5 {
		t.Fatalf("in-flight charges = %d bytes, %d items", q.bytes[raftShard], q.items[raftShard])
	}
	q.complete(peerShardLane, batch[:2])
	if q.bytes[raftShard] != 28 || q.items[raftShard] != 3 {
		t.Fatalf("remaining charges = %d bytes, %d items", q.bytes[raftShard], q.items[raftShard])
	}
	if count := q.take(ctx, peerShardLane, batch); count != 2 || batch[0].group != first || batch[0].size != 4 ||
		batch[1].group != second || batch[1].size != 8 {
		t.Fatalf("follow-up ready orders and charges = %+v", batch[:count])
	}
	q.complete(peerShardLane, batch[:2])
	q.complete(peerStandbyLane, next[:1])
	if len(q.groups) != 0 || q.bytes[raftShard] != 0 || q.items[raftShard] != 0 {
		t.Fatal("empty queue retained completed groups or budget charges")
	}
}

func TestRaftPeerQueueStandbyLeavesOrdinaryBatchesWithPrimary(t *testing.T) {
	const first, second, next = catalogGroupID + 1, catalogGroupID + 2, catalogGroupID + 3
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	q := newRaftPeerQueue(64)
	offer := func(group uint64) {
		t.Helper()
		if got := q.offer(delivery{group: group, size: 16}); got != peerOfferAccepted {
			t.Fatalf("group %d offer = %d", group, got)
		}
	}
	batch := make([]delivery, maxRaftBatch)
	offer(first)
	offer(second)
	assertStandbyIdle := func() {
		t.Helper()
		short, stop := context.WithTimeout(ctx, peerStandbyAfter/5)
		defer stop()
		var reserve [maxRaftBatch]delivery
		if count := q.take(short, peerStandbyLane, reserve[:]); count != 0 {
			t.Fatalf("standby took ordinary data work: %+v", reserve[:count])
		}
	}
	assertStandbyIdle() // There is ready work but no primary RPC.
	count := q.take(ctx, peerShardLane, batch)
	if count != 2 || batch[0].group != first || batch[1].group != second {
		t.Fatalf("primary batch = %+v", batch[:count])
	}
	q.startPrimarySend()
	offer(next)
	assertStandbyIdle() // The primary is still within one heartbeat.
	q.complete(peerShardLane, batch[:count])
	count = q.take(ctx, peerShardLane, batch)
	if count != 1 || batch[0].group != next {
		t.Fatalf("queued ordinary batch = %+v", batch[:count])
	}
	q.complete(peerShardLane, batch[:count])
}

func TestRaftEnvelopeSizeMatchesProtobuf(t *testing.T) {
	for _, id := range []uint64{1, 128, ^uint64(0)} {
		for _, size := range []int{0, 120, 124, 128, 16 << 10, maxInternal - 512} {
			message := &raftpb.Message{From: new(id), To: new(id), Type: raftpb.MsgApp.Enum(),
				Entries: []*raftpb.Entry{{Data: make([]byte, size)}},
			}
			payload, err := marshalPeerMessage(message)
			if err != nil {
				t.Fatal(err)
			}
			request := &cluster.SendMessagesRequest{Messages: []*cluster.RaftMessage{
				{ShardId: id, SourceReplicaId: id, TargetReplicaId: id, Payload: payload},
			}}
			if got, want := raftEnvelopeSize(delivery{group: id, msg: message}), proto.Size(request); got != want {
				t.Fatalf("group %d with %d payload bytes, budgeted %d, encoded %d", id, size, got, want)
			}
		}
	}
}

type peerDispatchEvent struct {
	group  uint64
	source uint64
	groups []uint64
	index  []uint64
	seenAt time.Time
}

type blockingRaftReceiver struct {
	clusterv1connect.UnimplementedRaftTransportServiceHandler
	gates  map[uint64]<-chan struct{}
	events chan<- peerDispatchEvent
}

func (r blockingRaftReceiver) SendMessages(ctx context.Context, req *connect.Request[cluster.SendMessagesRequest]) (*connect.Response[cluster.SendMessagesResponse], error) {
	first := req.Msg.Messages[0]
	event := peerDispatchEvent{group: first.GetShardId(), source: first.GetSourceReplicaId(), seenAt: time.Now()}
	for _, entry := range req.Msg.Messages {
		if raftRole(entry.GetShardId()) != raftRole(event.group) {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("batch mixes catalog and data"))
		}
		var message raftpb.Message
		if err := unmarshalPeerMessage(entry.GetPayload(), &message); err != nil {
			return nil, err
		}
		event.groups = append(event.groups, entry.GetShardId())
		event.index = append(event.index, message.GetIndex())
	}
	select {
	case r.events <- event:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	for i, group := range event.groups {
		if release := r.gates[group]; release != nil && event.index[i] == 1 {
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	return connect.NewResponse(new(cluster.SendMessagesResponse)), nil
}

func peerDispatchFixture(t *testing.T, slow uint64, groups ...uint64) (*Node, <-chan peerDispatchEvent, chan struct{}) {
	t.Helper()
	release := make(chan struct{})
	n, events := peerDispatchFixtureWithGates(t, map[uint64]<-chan struct{}{slow: release}, groups...)
	return n, events, release
}

func peerDispatchFixtureWithGates(t *testing.T, gates map[uint64]<-chan struct{}, groups ...uint64) (*Node, <-chan peerDispatchEvent) {
	t.Helper()
	const peerID = 2
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan peerDispatchEvent, 10)
	_, handler := clusterv1connect.NewRaftTransportServiceHandler(blockingRaftReceiver{gates: gates, events: events})
	server := httptest.NewServer(handler)
	p := &storePeer{storeID: peerID, transport: server.Client().Transport.(*http.Transport),
		raft: clusterv1connect.NewRaftTransportServiceClient(server.Client(), server.URL)}
	n := &Node{ctx: ctx, storePeers: map[uint64]*storePeer{peerID: p}, replicas: make(map[uint64]*raftReplica)}
	for _, group := range groups {
		n.replicas[group] = peerDispatchReplica(1)
	}
	n.startStorePeer(p)
	t.Cleanup(func() {
		// Test shards have no consensus group. A canceled send must no longer
		// resolve to their replica when dispatch reports the transport error.
		n.mu.Lock()
		n.replicas = nil
		n.mu.Unlock()
		cancel()
		n.worker.Wait()
		server.Close()
	})
	return n, events
}

func peerDispatchReplica(replica uint64) *raftReplica {
	return &raftReplica{replicaID: replica, replicaStores: map[uint64]uint64{2: 2}}
}

func enqueuePeerDispatch(n *Node, group, source uint64, indexes ...uint64) {
	messages := make([]*raftpb.Message, 0, len(indexes))
	for _, index := range indexes {
		messages = append(messages, &raftpb.Message{From: new(source), To: new(uint64(2)), Type: raftpb.MsgApp.Enum(), Index: new(index)})
	}
	n.enqueue(group, messages)
}

func readPeerDispatch(t *testing.T, events <-chan peerDispatchEvent) peerDispatchEvent {
	t.Helper()
	select {
	case event := <-events:
		return event
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for peer dispatch")
		return peerDispatchEvent{}
	}
}

func TestRaftPeerDispatchIsolatesGroupsAndPreservesOrder(t *testing.T) {
	const slow, other = catalogGroupID + 1, catalogGroupID + 2
	n, events, release := peerDispatchFixture(t, slow, slow, other, catalogGroupID)
	check := func(event peerDispatchEvent, group uint64, indexes ...uint64) {
		t.Helper()
		if event.group != group || !slices.Equal(event.index, indexes) {
			t.Fatalf("delivered %+v, want group %d and indexes %v", event, group, indexes)
		}
	}
	enqueuePeerDispatch(n, slow, 1, 1)
	check(readPeerDispatch(t, events), slow, 1)
	queue := n.storePeer(2).outbound
	queue.mu.Lock()
	primaryStarted := queue.primarySince
	queue.mu.Unlock()
	if primaryStarted.IsZero() {
		t.Fatal("primary RPC was not tracked")
	}
	enqueuePeerDispatch(n, slow, 1, 2, 3)
	enqueuePeerDispatch(n, other, 1, 4)
	enqueuePeerDispatch(n, catalogGroupID, 1, 5)
	first, second := readPeerDispatch(t, events), readPeerDispatch(t, events)
	if first.group == catalogGroupID {
		first, second = second, first
	}
	check(first, other, 4)
	if waited := first.seenAt.Sub(primaryStarted); waited < peerStandbyAfter {
		t.Fatalf("standby dispatched after %v, before a heartbeat", waited)
	}
	if batches := n.raftTransport.standbyBatches.Load(); batches != 1 {
		t.Fatalf("standby dispatched %d batches, want 1", batches)
	}
	check(second, catalogGroupID, 5)
	close(release)
	check(readPeerDispatch(t, events), slow, 2, 3)
}

func TestRaftPeerDispatchBatchesReadyShardGroups(t *testing.T) {
	const slow, firstReleased, first, second = catalogGroupID + 1, catalogGroupID + 2, catalogGroupID + 3, catalogGroupID + 4
	blocked, ready := make(chan struct{}), make(chan struct{})
	n, events := peerDispatchFixtureWithGates(t, map[uint64]<-chan struct{}{slow: blocked, firstReleased: ready},
		slow, firstReleased, first, second, catalogGroupID)
	for _, group := range []uint64{slow, firstReleased} {
		enqueuePeerDispatch(n, group, 1, 1)
		if event := readPeerDispatch(t, events); !slices.Equal(event.groups, []uint64{group}) {
			t.Fatalf("initial blocked dispatch = %+v", event)
		}
	}
	enqueuePeerDispatch(n, first, 1, 2, 3)
	enqueuePeerDispatch(n, second, 1, 4)
	enqueuePeerDispatch(n, catalogGroupID, 1, 5)
	if event := readPeerDispatch(t, events); !slices.Equal(event.groups, []uint64{catalogGroupID}) {
		t.Fatalf("catalog was not independent of both busy shard workers: %+v", event)
	}
	close(ready)
	event := readPeerDispatch(t, events)
	if !slices.Equal(event.groups, []uint64{first, first, second}) || !slices.Equal(event.index, []uint64{2, 3, 4}) {
		t.Fatalf("ready shard Raft groups were not batched in FIFO order: %+v", event)
	}
	close(blocked)
}

func TestRaftPeerDispatchReplacesSaturatedRetiredQueue(t *testing.T) {
	const group = catalogGroupID + 1
	n, events, release := peerDispatchFixture(t, group, group)
	enqueuePeerDispatch(n, group, 1, 1)
	if first := readPeerDispatch(t, events); first.group != group || first.source != 1 || !slices.Equal(first.index, []uint64{1}) {
		t.Fatalf("blocked dispatch = %+v", first)
	}
	retired := n.localReplica(group)
	queue := n.storePeer(2).outbound
	queue.mu.Lock()
	activeBytes := queue.groups[group].bytes
	queue.mu.Unlock()
	indexes := make([]uint64, peerShardGroupMessages-1)
	for i := range indexes {
		indexes[i] = uint64(i + 2)
	}
	enqueuePeerDispatch(n, group, 1, indexes...)
	queue.mu.Lock()
	before := queue.groups[group].items
	queue.mu.Unlock()
	if before != peerShardGroupMessages {
		t.Fatalf("retired group charged %d messages, want %d", before, peerShardGroupMessages)
	}

	n.mu.Lock()
	n.replicas[group] = peerDispatchReplica(3)
	n.mu.Unlock()
	enqueuePeerDispatch(n, group, 3, 500, 501)
	late := delivery{group: group, local: retired, size: 1, msg: &raftpb.Message{From: proto.Uint64(1)}}
	if result := queue.offer(late); result != peerOfferRetired {
		t.Fatalf("late retired replica offer = %d", result)
	}
	queue.mu.Lock()
	current := queue.groups[group]
	remaining := len(current.pending)
	wantBytes := activeBytes
	for _, entry := range current.pending {
		wantBytes += entry.size
	}
	bytes, items, sending := queue.bytes[raftShard], queue.items[raftShard], current.sending
	queue.mu.Unlock()
	if remaining != 2 || items != 3 || bytes != wantBytes || !sending {
		t.Fatalf("replacement queue has %d pending, %d charged, %d bytes (want %d), sending=%t", remaining, items, bytes, wantBytes, sending)
	}
	select {
	case event := <-events:
		t.Fatalf("replacement overlapped retired RPC: %+v", event)
	default:
	}
	close(release)
	event := readPeerDispatch(t, events)
	if event.group != group || event.source != 3 || !slices.Equal(event.index, []uint64{500, 501}) {
		t.Fatalf("replacement dispatch = %+v", event)
	}
}

func TestRaftPeerQueueRetiresReadyEntryWhenReplacementRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	q := newRaftPeerQueue(128)
	const group = catalogGroupID + 1
	if result := q.offer(delivery{group: group, size: 8, msg: &raftpb.Message{From: proto.Uint64(1)}}); result != peerOfferAccepted {
		t.Fatalf("original offer = %d", result)
	}
	if result := q.offer(delivery{group: group, size: 129, msg: &raftpb.Message{From: proto.Uint64(3)}}); result != peerOfferByteLimit {
		t.Fatalf("oversized replacement offer = %d", result)
	}
	if len(q.ready[raftShard]) != 0 || len(q.groups) != 0 || q.bytes[raftShard] != 0 || q.items[raftShard] != 0 {
		t.Fatal("retired ready entry or charges were retained after replacement")
	}
	if result := q.offer(delivery{group: group, size: 8, msg: &raftpb.Message{From: proto.Uint64(3)}}); result != peerOfferAccepted {
		t.Fatalf("replacement offer = %d", result)
	}
	batch := make([]delivery, maxRaftBatch)
	if count := q.take(ctx, peerShardLane, batch); count != 1 || batch[0].msg.GetFrom() != 3 {
		t.Fatalf("dispatched %d messages, first from %d", count, batch[0].msg.GetFrom())
	}
	q.complete(peerShardLane, batch[:1])
}
