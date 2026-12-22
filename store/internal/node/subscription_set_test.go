package node

import (
	"context"
	"math"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

func returnCredit(i uint32, id uint64, park bool) *cluster.SubscribeManyRequest {
	return &cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Credit{Credit: &cluster.SubscribeManyCredit{Index: i, FrameId: id, Park: park}}}
}
func resumeMember(i uint32) *cluster.SubscribeManyRequest {
	return &cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Resume{Resume: i}}
}
func refreshMember(i uint32, epoch uint64) *cluster.SubscribeManyRequest {
	return &cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Refresh{Refresh: &cluster.SubscribeManyRefresh{Index: i, ExpectedAssignmentEpoch: epoch}}}
}

func TestSubscriptionSetCreditAndFairness(t *testing.T) {
	capacity := setCost{2, 3, 120}
	s := subscriptionSet{free: capacity, members: make([]setMember, 3), live: 3}
	for i := range s.members {
		s.members[i] = setMember{in: &cluster.SubscribeRequest{MaxEvents: 2, MaxBytes: 80, Target: &cluster.ShardTarget{ClusterIncarnation: []byte("a")}}, waiter: subscriptionWaiter{index: uint32(i)}, dirty: true}
	}
	read := func(i uint32) *cluster.SubscribeManyResponse {
		t.Helper()
		m, _ := s.nextNotice(1)
		if m == nil || m.waiter.index != i {
			t.Fatalf("expected %d, got %v", i, m)
		}
		if err := s.command(grantNotice(i, m.notice)); err != nil {
			t.Fatal(err)
		}
		s.reading++
		s.grants = s.grants[1:]
		return s.finish(setRead{member: m, result: subscriptionRead{delivery: &cluster.SubscribeResponse{Events: []*cluster.TopicEvent{{Offset: 9}}, OutstandingBytes: 40}, epoch: 4, frameEnd: 10, lease: 40000, outstanding: true}}, 1)
	}
	one, two := read(0), read(1)
	if s.free != (setCost{0, 1, 40}) || one.FrameId != 1 || two.FrameId != 1 {
		t.Fatal(s.free)
	}
	if err := s.command(grantNotice(2, 1)); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("unsolicited grant")
	}
	if s.command(returnCredit(1, 1, false)) != nil {
		t.Fatal("return")
	}
	s.members[1].dirty = true
	if d := read(2); d.FrameId != 1 {
		t.Fatal("waiting member starved")
	}
	if s.command(returnCredit(2, 1, true)) != nil || s.members[2].phase != setParked {
		t.Fatal("park")
	}
	if d := read(1); d.FrameId != 2 {
		t.Fatal("held member blocked a ready member")
	}
	before := s.free
	for _, bad := range []*cluster.SubscribeManyRequest{returnCredit(1, 1, true), returnCredit(2, 1, false), returnCredit(3, 1, false), refreshMember(0, 4), resumeMember(0), {}} {
		if connect.CodeOf(s.command(bad)) != connect.CodeInvalidArgument || s.free != before {
			t.Fatal("invalid command granted credit")
		}
	}
	if s.command(resumeMember(2)) != nil || s.members[2].sent != 0 || s.members[2].in.GetExpectedAssignmentEpoch() != 4 {
		t.Fatal("resume lost pin or retained volatile position")
	}
	if s.command(returnCredit(0, 1, false)) != nil || s.command(returnCredit(1, 2, false)) != nil || s.free != capacity {
		t.Fatal("leaked credit")
	}
	s.members[2].seq = math.MaxUint64
	if d := read(2); d.Code != uint32(connect.CodeResourceExhausted) || d.FrameId != 0 || s.free != capacity {
		t.Fatalf("sequence exhaustion: %v", d)
	}
}

func TestSubscriptionSetSharedSignals(t *testing.T) {
	var signals messageSignals
	signals.init()
	if !signals.admitSet() {
		t.Fatal("admission")
	}
	members := make([]setMember, maxSetMembers)
	notices := make(chan *subscriptionWaiter, len(members))
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}
	for i := range members {
		members[i].waiter = subscriptionWaiter{notices: notices, index: uint32(i), topic: topic, shard: 2}
	}
	charge, ok := signals.stage(len(members), 0)
	if !ok {
		t.Fatal("stage")
	}
	signals.attachSet(members)
	if signals.active() != 1 || len(signals.byPartition) != 1 {
		t.Fatal("registration not shared")
	}
	signals.applied(&cluster.TopicPartitionState{Topic: topic})
	signals.applied(&cluster.TopicPartitionState{Topic: topic})
	signals.leadershipChanged(2)
	if len(notices) != len(members) {
		t.Fatal("lost or repeated edge")
	}
	signals.consumed(<-notices)
	signals.applied(&cluster.TopicPartitionState{Topic: topic})
	if len(notices) != len(members) {
		t.Fatal("missed subsequent edge")
	}
	signals.removeSet(members, charge)
	if signals.active() != 0 || len(signals.byPartition) != 0 || signals.members != 0 {
		t.Fatal("leaked registry")
	}
}

func TestSubscriptionSetParkReleaseAndRefresh(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["test-coordinator"],"groups":{"one":["test-coordinator"],"two":["test-coordinator"]},"retention_bytes":8192,"retain_until_ack":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.start(p.ID)
	}
	target := f.leader(catalogGroupID).node.catalog.Route(2).Target
	leader := f.leader(2)
	ctx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
	defer cancel()
	c := f.client(leader, f.writer)
	sets := clusterv1connect.NewSubscriptionSetServiceClient(c, leader.origin)
	releases := clusterv1connect.NewAssignmentServiceClient(c, leader.origin)
	one := &cluster.SubscribeRequest{Target: target, Topic: &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}, Group: "one", Consumer: "reader", WaitForAssignment: true, MaxEvents: 1, MaxBytes: 1024}
	two := proto.CloneOf(one)
	two.Group = "two"
	open := &cluster.SubscribeManyOpen{Subscriptions: []*cluster.SubscribeRequest{one, two}, MaxEvents: 1, MaxBytes: 1024, MaxInFlight: 1, InitiallyParked: []uint32{1}}
	// Validate the entire roster before granting the first lease, including
	// inactive members. No malformed open can consume an admission slot.
	for _, bad := range []func(*cluster.SubscribeManyOpen){
		func(v *cluster.SubscribeManyOpen) { v.Subscriptions[1] = v.Subscriptions[0] },
		func(v *cluster.SubscribeManyOpen) { v.Subscriptions[1].MaxInFlight = 2 },
		func(v *cluster.SubscribeManyOpen) { v.Subscriptions[1].StartOffset = proto.Uint64(0) },
		func(v *cluster.SubscribeManyOpen) { v.MaxInFlight = 0 },
		func(v *cluster.SubscribeManyOpen) { v.MaxBytes = 1023 },
		func(v *cluster.SubscribeManyOpen) { v.MaxEvents = 4097 },
		func(v *cluster.SubscribeManyOpen) { v.InitiallyParked = []uint32{1, 1} },
		func(v *cluster.SubscribeManyOpen) { v.InitiallyParked = []uint32{2} },
	} {
		v := proto.CloneOf(open)
		bad(v)
		invalid := sets.SubscribeMany(ctx)
		if err := invalid.Send(&cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Open{Open: v}}); err != nil {
			t.Fatal(err)
		}
		if _, err := invalid.Receive(); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("invalid open: %v", err)
		}
		_ = invalid.CloseRequest()
		_ = invalid.CloseResponse()
	}
	stream := sets.SubscribeMany(ctx)
	defer stream.CloseResponse()
	defer stream.CloseRequest()
	send := func(cmd *cluster.SubscribeManyRequest) {
		t.Helper()
		if err := stream.Send(cmd); err != nil {
			t.Fatal(err)
		}
	}
	receive := func() *cluster.SubscribeManyResponse {
		t.Helper()
		for {
			d, err := stream.Receive()
			if err != nil {
				t.Fatal(err)
			}
			if d.Attached {
				continue
			}
			if d.NoticeId == 0 || d.Idle {
				return d
			}
			send(grantNotice(d.Index, d.NoticeId))
		}
	}
	frame := func(i uint32, seq uint64) *cluster.SubscribeManyResponse {
		t.Helper()
		d := receive()
		for d.Idle {
			d = receive()
		}
		if d.Index != i || d.FrameId != seq {
			t.Fatalf("member %d seq %d: %v", i, seq, d)
		}
		return d
	}
	send(&cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Open{Open: open}})
	d := frame(0, 1)
	epoch := d.Delivery.GetAssignmentEpoch()
	if epoch == 0 || len(d.Delivery.Incarnation) == 0 || leader.node.messages.active() != 1 {
		t.Fatalf("missing readiness or unexpected slots: %v", d)
	}
	send(returnCredit(0, 1, true))
	send(resumeMember(1))
	frame(1, 1)
	if _, err := releases.ReleaseAssignment(ctx, connect.NewRequest(&cluster.ReleaseAssignmentRequest{Target: target, Topic: one.Topic, Group: one.Group, Consumer: one.Consumer, Epoch: epoch})); err != nil {
		t.Fatal(err)
	}
	send(returnCredit(1, 1, true))
	send(resumeMember(0))
	if r := frame(0, 0); r.Code != uint32(connect.CodeAborted) || r.Delivery != nil {
		t.Fatalf("stale resume: %v", r)
	}
	// Refresh the fenced member while a peer holds the lease. The opening
	// wait policy still applies. No repeated ABORTED or extra Refresh is
	// needed, and the other member can reuse our only unit of credit.
	peer := proto.CloneOf(one)
	peer.Consumer = "peer"
	other, err := clusterv1connect.NewMessagingServiceClient(c, leader.origin).Subscribe(ctx, connect.NewRequest(peer))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if !other.Receive() || other.Msg().AssignmentEpoch != epoch+2 {
		t.Fatalf("peer acquisition: %v", other.Err())
	}
	held := other.Msg().AssignmentEpoch
	send(refreshMember(0, held))
	if f := receive(); !f.Idle {
		t.Fatal("missing idle refund", f)
	}
	f.wait("refreshed member waiting for the peer", func() bool {
		m := &leader.node.messages
		m.mu.Lock()
		defer m.mu.Unlock()
		for w := range m.byPartition[partitionOf(one.Topic)] {
			if w.notices != nil && w.index == 0 && w.standby && w.epoch == held {
				return true
			}
		}
		return false
	})
	send(resumeMember(1))
	frame(1, 2)
	send(returnCredit(1, 2, true))
	if _, err := releases.ReleaseAssignment(ctx, connect.NewRequest(&cluster.ReleaseAssignmentRequest{
		Target: target, Topic: peer.Topic, Group: peer.Group, Consumer: peer.Consumer, Epoch: held,
	})); err != nil {
		t.Fatal(err)
	}
	if r := frame(0, 2); r.Delivery.GetAssignmentEpoch() != held+2 {
		t.Fatalf("refresh: %v", r)
	}
	send(returnCredit(0, 1, false))
	if _, err := stream.Receive(); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("stale credit: %v", err)
	}
	f.wait("released set slots", func() bool { return leader.node.messages.active() == 0 })
}

func grantNotice(i uint32, id uint64) *cluster.SubscribeManyRequest {
	return &cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Grant{Grant: &cluster.SubscribeManyGrant{Index: i, NoticeId: id}}}
}
