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

func TestPartitionDeltaCarriesOnlyNewLane(t *testing.T) {
	before := &cluster.TopicPartitionState{Next: 7, ReclaimedAt: 3, Lanes: []*cluster.ProducerLane{{Prefixes: []*cluster.PrefixReceipt{{Key: []byte("a"), Count: 7}}}}}
	state := proto.CloneOf(before)
	state.Groups = []*cluster.GroupPosition{{Group: "workers", Next: 7}}
	_, delta := partitionDelta(before, state)
	if len(delta.Lanes) != 0 || len(delta.Groups) != 1 || delta.ReclaimedAt != 3 {
		t.Fatalf("ACK rewrote progress or dropped fence: %v", delta)
	}
	state.Next++
	state.Lanes = append(state.Lanes, &cluster.ProducerLane{Slot: 1, Sequence: 7, Prefixes: []*cluster.PrefixReceipt{{Key: []byte("b"), Count: 1, Offset: 7}}})
	_, delta = partitionDelta(before, state)
	if len(delta.Lanes) != 1 || string(delta.Lanes[0].Prefixes[0].Key) != "b" || delta.ReclaimedAt != 3 {
		t.Fatalf("append delta: %v", delta)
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

// HA-03. Observe both competitors in the registry before release. A timeout
// shorter than the lease rules out expiry as the source of the first wake.
func TestAssignmentWaitersReleaseAndLeadership(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["test-coordinator"],"groups":{"workers":["test-coordinator"]},"retention_bytes":8192,"retain_until_ack":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.start(p.ID)
	}
	target := f.leader(catalogGroupID).node.catalog.Route(2).Target
	leader := f.leader(2)
	ctx, cancel := context.WithTimeout(f.ctx, 12*time.Second)
	defer cancel()
	httpClient := f.client(leader, f.writer)
	client := clusterv1connect.NewMessagingServiceClient(httpClient, leader.origin)
	assignments := clusterv1connect.NewAssignmentServiceClient(httpClient, leader.origin)
	sub := &cluster.SubscribeRequest{Target: target, Topic: &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}, Group: "workers", Consumer: "first", MaxEvents: 1, MaxBytes: 4096}
	stream, err := client.Subscribe(ctx, connect.NewRequest(sub))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Receive() || stream.Msg().AssignmentEpoch == 0 {
		t.Fatalf("open: %v", stream.Err())
	}
	first := stream.Msg().AssignmentEpoch
	type result struct {
		name  string
		epoch uint64
		err   error
	}
	completed := make(chan result, 3)
	launch := func(life context.Context, name string) {
		in := proto.CloneOf(sub)
		in.WaitForAssignment = true
		in.ExpectedAssignmentEpoch = proto.Uint64(first)
		in.Consumer = name
		go func() {
			s, err := client.Subscribe(life, connect.NewRequest(in))
			if err != nil {
				completed <- result{name, 0, err}
				return
			}
			defer s.Close()
			if !s.Receive() {
				completed <- result{name, 0, s.Err()}
				return
			}
			completed <- result{name, s.Msg().AssignmentEpoch, nil}
		}()
	}
	await := func() result {
		t.Helper()
		select {
		case r := <-completed:
			return r
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return result{}
		}
	}
	waitFor := func(count int) {
		t.Helper()
		f.wait("standby leases", func() bool {
			m := &leader.node.messages
			m.mu.Lock()
			defer m.mu.Unlock()
			n := 0
			for w := range m.streams {
				if w.standby {
					n++
				}
			}
			return n == count
		})
	}
	abandoned, stop := context.WithCancel(ctx)
	defer stop()
	launch(abandoned, "abandoned")
	waitFor(1)
	stop()
	if r := await(); r.err == nil {
		t.Fatalf("cancelled standby acquired: %+v", r)
	}
	waitFor(0)
	launch(ctx, "second")
	launch(ctx, "third")
	waitFor(2)
	q := connect.NewRequest(&cluster.ReleaseAssignmentRequest{Target: target, Topic: sub.Topic, Group: sub.Group, Consumer: sub.Consumer, Epoch: first})
	if _, err := assignments.ReleaseAssignment(ctx, q); err != nil {
		t.Fatal(err)
	}
	winner := await()
	if winner.err != nil || winner.epoch != first+2 {
		t.Fatalf("winner: %+v", winner)
	}
	if stream.Receive() || connect.CodeOf(stream.Err()) != connect.CodeAborted {
		t.Fatalf("revoked stream: %v", stream.Err())
	}
	waitFor(1)
	if _, err := assignments.ReleaseAssignment(ctx, q); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("release retry: %v", err)
	}
	info, err := client.Inspect(ctx, connect.NewRequest(&cluster.InspectRequest{Target: target, Topic: sub.Topic, Group: sub.Group}))
	if err != nil || info.Msg.Owner != winner.name || info.Msg.Epoch != winner.epoch {
		t.Fatalf("owner after delayed release: %v, %v", info, err)
	}
	if err := leader.node.localReplica(2).raft.TransferLeader(ctx, leader.ID%3+1); err != nil {
		t.Fatal(err)
	}
	if r := await(); r.name == winner.name || connect.CodeOf(r.err) != connect.CodeUnavailable {
		t.Fatalf("standby on leader loss: %+v", r)
	}
	f.wait("freed stream slots", func() bool { return leader.node.messages.active() == 0 })
}

func TestStandbyLatchesAppliedReleaseBeforeArming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m messageSignals
		m.init()
		w := &subscriptionWaiter{topic: &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}, group: "g", wake: make(chan struct{}, 1)}
		if !m.register(w) {
			t.Fatal("admission")
		}
		defer m.remove(w)
		now := time.Now()
		g := &cluster.GroupPosition{Group: "g", Epoch: 3, LeaseUntilMillis: now.UnixMilli() + messaging.AssignmentMillis}
		released := &cluster.TopicPartitionState{Topic: w.topic, NowMillis: now.UnixMilli(), Groups: []*cluster.GroupPosition{{Group: "g", Epoch: 4}}}
		m.applied(released)
		m.armStandby(w, g)
		if err := w.waitUntil(t.Context(), g.LeaseUntilMillis, false); err != nil || !time.Now().Equal(now) {
			t.Fatalf("lost early wake: %v", err)
		}
		m.applied(&cluster.TopicPartitionState{Topic: w.topic, Groups: []*cluster.GroupPosition{g}, Next: 1})
		if err := w.waitUntil(t.Context(), g.LeaseUntilMillis, false); err != nil || time.Now().UnixMilli() != g.LeaseUntilMillis {
			t.Fatalf("standby should wait for expiry: %v", err)
		}
	})
}
