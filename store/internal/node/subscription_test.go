package node

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

func TestMessagingStreamWaitOnlyForLeaseOrWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &subscriptionWaiter{wake: make(chan struct{}, 1)}
		start := time.Now()
		lease := start.UnixMilli() + messaging.AssignmentMillis
		for _, outstanding := range []bool{false, true} {
			// An append or ACK can arrive before the previous send returns.
			signal(w.wake)
			if err := w.wait(t.Context(), lease, outstanding); err != nil || !time.Now().Equal(start) {
				t.Fatalf("latched wake delayed by %v: %v", time.Since(start), err)
			}
		}
		if err := w.wait(t.Context(), lease, false); err != nil || time.Now().UnixMilli() != lease-messaging.AssignmentMillis/2 {
			t.Fatalf("unexpected idle renewal after %v: %v", time.Since(start), err)
		}
		if err := w.wait(t.Context(), lease, true); connect.CodeOf(err) != connect.CodeDeadlineExceeded || time.Now().UnixMilli() != lease {
			t.Fatalf("unexpected ACK expiry after %v: %v", time.Since(start), err)
		}
	})
}

func TestMessagingRelayReceiptSurvivesOnlyGroupProgress(t *testing.T) {
	s := &cluster.TopicPartitionState{
		Next: 1, PendingEventId: []byte("id"), PendingDigest: []byte("digest"), PendingKey: []byte("key"),
		History: []*cluster.TopicEvent{{}}, Groups: []*cluster.GroupPosition{{Ranges: []*cluster.DeliveryRange{{End: 1}}}},
	}
	prior := receiptOf(s)
	fresh := proto.CloneOf(s)
	fresh.Groups[0].Next = 1
	fresh.Groups[0].Ranges = nil
	fresh.History = nil
	if !prior.matches(fresh) {
		t.Fatal("an ACK and prefix trim invalidated the unchanged receipt")
	}
	for field, change := range map[string]func(*cluster.TopicPartitionState){
		"tail":   func(v *cluster.TopicPartitionState) { v.Next++ },
		"id":     func(v *cluster.TopicPartitionState) { v.PendingEventId[0]++ },
		"key":    func(v *cluster.TopicPartitionState) { v.PendingKey[0]++ },
		"digest": func(v *cluster.TopicPartitionState) { v.PendingDigest[0]++ },
	} {
		got := proto.CloneOf(fresh)
		change(got)
		if prior.matches(got) {
			t.Fatalf("accepted changed %s after verification", field)
		}
	}
}

func TestMessagingPipelineAckRecoveryAcrossLeaderTransfer(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "", 3)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["test-coordinator"],"groups":{"workers":["test-coordinator"]},"retention_bytes":8192,"retain_until_ack":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.start(p.ID)
	}
	// These clients connect to a single Store without SDK rediscovery.
	// Establish both the timestamp authority and the partition leader
	// before opening either stream. Only transfer leadership after ACK.
	readyLeader := func(group uint64) *qualificationStore {
		var id uint64
		for _, p := range f.stores[1:] {
			r := p.node.localReplica(group)
			if r == nil {
				return nil
			}
			current := r.raft.Leader()
			if current == 0 || id != 0 && current != id {
				return nil
			}
			id = current
		}
		ctx, cancel := context.WithTimeout(f.ctx, time.Second)
		defer cancel()
		if err := f.stores[id].node.localReplica(group).raft.QuorumReadBarrier(ctx); err != nil {
			return nil
		}
		return f.stores[id]
	}
	var leader *qualificationStore
	f.wait("Catalog and messaging quorums before Subscribe", func() bool {
		if readyLeader(catalogGroupID) == nil {
			return false
		}
		leader = readyLeader(2)
		return leader != nil
	})
	target := leader.node.localReplica(2).shardState.Target()
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}
	sub := &cluster.SubscribeRequest{Target: target, Topic: topic, Group: "workers", Consumer: "worker", MaxEvents: 8, MaxBytes: 4096, MaxInFlight: 4}
	ctx, cancel := context.WithTimeout(f.ctx, 25*time.Second)
	defer cancel()
	client := func() clusterv1connect.MessagingServiceClient {
		return clusterv1connect.NewMessagingServiceClient(f.client(leader, f.writer), leader.origin)
	}
	open := func() *connect.ServerStreamForClient[cluster.SubscribeResponse] {
		t.Helper()
		stream, err := client().Subscribe(ctx, connect.NewRequest(sub))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = stream.Close() })
		return stream
	}
	read := func(stream *connect.ServerStreamForClient[cluster.SubscribeResponse], next uint64, offset int) []byte {
		t.Helper()
		if !stream.Receive() {
			t.Fatalf("expected offset %d: %v", offset, stream.Err())
		}
		d := stream.Msg()
		if d.NextOffset != next || d.OldestOffset != next || d.OffsetExpired {
			t.Fatalf("unexpected floor or cursor at %d: %v", offset, d)
		}
		if offset < 0 {
			if len(d.Events) != 0 || len(d.AckToken) != 0 || d.EndOffset != next {
				t.Fatalf("expected empty delivery: %v", d)
			}
		} else if len(d.Events) != 1 || d.Events[0].Offset != uint64(offset) || !bytes.Equal(d.Events[0].Publication.Payload, []byte{byte(offset)}) || len(d.AckToken) != 32 {
			t.Fatalf("wrong delivery at %d: %v", offset, d)
		}
		return d.AckToken
	}
	ack := func(next uint64, tokens ...[]byte) {
		t.Helper()
		reply, err := client().Ack(ctx, connect.NewRequest(&cluster.AckRequest{
			Target: target, Topic: topic, Group: sub.Group, Consumer: sub.Consumer,
			AckToken: tokens[0], AdditionalTokens: tokens[1:],
		}))
		if err != nil || reply.Msg.NextOffset != next {
			t.Fatalf("ACK expected %d: %v %v", next, reply, err)
		}
	}
	// Both connections use the same scope. They must observe the same
	// durable assignment even if both try to issue a new range.
	a, b := open(), open()
	read(a, 0, -1)
	read(b, 0, -1)
	key := []byte("order")
	var tokens [][]byte
	for i := range 4 {
		r := f.onePhase(target, key, key)
		r.Request.Publications = []*kv.Publication{{TopicId: topic.TopicId, Key: key, Payload: []byte{byte(i)}}}
		f.apply(2, r)
		token := read(a, 0, i)
		if !bytes.Equal(token, read(b, 0, i)) {
			t.Fatal("concurrent streams minted independent tokens")
		}
		tokens = append(tokens, token)
	}
	ack(1, tokens[2], tokens[0])
	next := leader.ID%3 + 1
	if err := leader.node.localReplica(2).raft.TransferLeader(ctx, next); err != nil {
		t.Fatal(err)
	}
	f.wait("pipeline leadership transfer", func() bool {
		return leader.node.messages.active() == 0 && f.stores[next].node.localReplica(2).raft.IsLeader()
	})
	leader = f.stores[next]
	// Simulate a lost ACK response. No new writes wake the replacement.
	ack(1, tokens[2], tokens[0])
	resumed := open()
	for _, i := range []int{1, 3} {
		if !bytes.Equal(tokens[i], read(resumed, 1, i)) {
			t.Fatalf("offset %d changed after takeover", i)
		}
	}
	ack(4, tokens[3], tokens[1])
	read(open(), 4, -1)
}
