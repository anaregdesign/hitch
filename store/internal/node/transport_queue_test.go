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
	const firstGroup, secondGroup, thirdGroup = catalogID + 1, catalogID + 2, catalogID + 3
	t.Run("messages", func(t *testing.T) {
		q := newRaftPeerQueue(maxInternal)
		offer := func(group uint64, want peerOfferResult) {
			t.Helper()
			if got := q.offer(delivery{group: group, size: 1}); got != want {
				t.Fatalf("group %d offer = %d, want %d", group, got, want)
			}
		}
		for range peerDataGroupMessages {
			offer(firstGroup, peerOfferAccepted)
		}
		offer(firstGroup, peerOfferMessageLimit)
		for range peerQueueMessages - peerRoleReservedItems - peerDataGroupMessages {
			offer(secondGroup, peerOfferAccepted)
		}
		offer(thirdGroup, peerOfferMessageLimit)
		for range peerRoleReservedItems {
			offer(catalogID, peerOfferAccepted)
		}
		offer(catalogID, peerOfferMessageLimit)
		batch := make([]delivery, maxRaftBatch)
		batch = batch[:q.take(t.Context(), raftData, batch)]
		if len(batch) != peerDataGroupMessages || batch[0].group != firstGroup {
			t.Fatalf("unexpected first dispatch: %+v", batch)
		}
		offer(thirdGroup, peerOfferMessageLimit)
		q.complete(batch)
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
		offer(catalogID, maxInternal, peerOfferAccepted)
		offer(catalogID, 1, peerOfferByteLimit)
		batch := make([]delivery, maxRaftBatch)
		batch = batch[:q.take(t.Context(), raftData, batch)]
		if len(batch) != 1 || batch[0].group != firstGroup {
			t.Fatalf("unexpected dispatch %+v", batch)
		}
		offer(thirdGroup, 1, peerOfferByteLimit)
		q.complete(batch)
		offer(thirdGroup, 1, peerOfferAccepted)
		batch = batch[:q.take(t.Context(), raftData, batch)]
		if len(batch) != 1 || batch[0].group != secondGroup {
			t.Fatalf("remaining group work bypassed the ready FIFO: %+v", batch)
		}
	})
}

func TestRaftEnvelopeSizeMatchesProtobuf(t *testing.T) {
	for _, id := range []uint64{1, 128, ^uint64(0)} {
		for _, size := range []int{0, 120, 124, 128, 16 << 10, maxInternal - 512} {
			message := &raftpb.Message{From: new(id), To: new(id), Type: raftpb.MsgApp.Enum(),
				Entries: []*raftpb.Entry{{Data: make([]byte, size)}},
			}
			payload, err := proto.Marshal(message)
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
	index  []uint64
}

type blockingRaftReceiver struct {
	clusterv1connect.UnimplementedRaftTransportServiceHandler
	slowGroup uint64
	release   <-chan struct{}
	events    chan<- peerDispatchEvent
}

func (r blockingRaftReceiver) SendMessages(ctx context.Context, req *connect.Request[cluster.SendMessagesRequest]) (*connect.Response[cluster.SendMessagesResponse], error) {
	first := req.Msg.Messages[0]
	event := peerDispatchEvent{group: first.GetShardId(), source: first.GetSourceReplicaId()}
	for _, entry := range req.Msg.Messages {
		if entry.GetShardId() != event.group {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("batch mixes Raft groups"))
		}
		var message raftpb.Message
		if err := proto.Unmarshal(entry.GetPayload(), &message); err != nil {
			return nil, err
		}
		event.index = append(event.index, message.GetIndex())
	}
	select {
	case r.events <- event:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if event.group == r.slowGroup && event.index[0] == 1 {
		select {
		case <-r.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return connect.NewResponse(new(cluster.SendMessagesResponse)), nil
}

func peerDispatchFixture(t *testing.T, slow uint64, groups ...uint64) (*Node, <-chan peerDispatchEvent, chan struct{}) {
	t.Helper()
	const peerID = 2
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	events := make(chan peerDispatchEvent, 10)
	_, handler := clusterv1connect.NewRaftTransportServiceHandler(blockingRaftReceiver{slowGroup: slow, release: release, events: events})
	server := httptest.NewServer(handler)
	p := &peer{id: peerID, transport: server.Client().Transport.(*http.Transport),
		raft: clusterv1connect.NewRaftTransportServiceClient(server.Client(), server.URL)}
	n := &Node{ctx: ctx, peers: map[uint64]*peer{peerID: p}, groups: make(map[uint64]*shard)}
	for _, group := range groups {
		n.groups[group] = peerDispatchShard(1)
	}
	n.startPeer(p)
	t.Cleanup(func() {
		// Test shards have no consensus group. A canceled send must no longer
		// resolve to their replica when dispatch reports the transport error.
		n.mu.Lock()
		n.groups = nil
		n.mu.Unlock()
		cancel()
		n.worker.Wait()
		server.Close()
	})
	return n, events, release
}

func peerDispatchShard(replica uint64) *shard {
	return &shard{replicaID: replica, stores: map[uint64]uint64{2: 2}}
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
	const slow, other = catalogID + 1, catalogID + 2
	n, events, release := peerDispatchFixture(t, slow, slow, other, catalogID)
	check := func(event peerDispatchEvent, group uint64, indexes ...uint64) {
		t.Helper()
		if event.group != group || !slices.Equal(event.index, indexes) {
			t.Fatalf("delivered %+v, want group %d and indexes %v", event, group, indexes)
		}
	}
	enqueuePeerDispatch(n, slow, 1, 1)
	check(readPeerDispatch(t, events), slow, 1)
	enqueuePeerDispatch(n, slow, 1, 2, 3)
	enqueuePeerDispatch(n, other, 1, 4)
	enqueuePeerDispatch(n, catalogID, 1, 5)
	first, second := readPeerDispatch(t, events), readPeerDispatch(t, events)
	if first.group == catalogID {
		first, second = second, first
	}
	check(first, other, 4)
	check(second, catalogID, 5)
	close(release)
	check(readPeerDispatch(t, events), slow, 2, 3)
}

func TestRaftPeerDispatchDropsRetiredQueuedReplica(t *testing.T) {
	const group = catalogID + 1
	n, events, release := peerDispatchFixture(t, group, group)
	enqueuePeerDispatch(n, group, 1, 1)
	readPeerDispatch(t, events)
	enqueuePeerDispatch(n, group, 1, 2)
	n.mu.Lock()
	n.groups[group] = peerDispatchShard(3)
	n.mu.Unlock()
	enqueuePeerDispatch(n, group, 3, 3)
	close(release)
	event := readPeerDispatch(t, events)
	if event.group != group || event.source != 3 || !slices.Equal(event.index, []uint64{3}) {
		t.Fatalf("replacement dispatch = %+v", event)
	}
}
