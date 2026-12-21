package sdk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
	"google.golang.org/protobuf/proto"
)

func testMembers(n int) []SubscriptionMember {
	m := make([]SubscriptionMember, n)
	for i := range m {
		m[i] = SubscriptionMember{Keyspace: fmt.Sprintf("space-%d", i), Subscription: Subscription{
			TopicID: "queue", Group: "test", Consumer: "one", ClusterIncarnation: []byte("initial"), Generation: 4,
		}, MaxEvents: 2, MaxBytes: 128}
	}
	return m
}

func TestSetBudgetAndPins(t *testing.T) {
	members := testMembers(3)
	limits := SubscriptionLimits{6, 384, 2}
	pin := uint64(0)
	members[0].Subscription.ExpectedAssignmentEpoch = &pin
	states, err := validateMembers(members, limits, nil)
	if err != nil {
		t.Fatal(err)
	}
	pin = 10
	members[0].Subscription.ClusterIncarnation[0] = 'x'
	if string(states[0].Subscription.ClusterIncarnation) != "initial" || *states[0].Subscription.ExpectedAssignmentEpoch != 0 {
		t.Fatal("borrowed caller pins")
	}
	if _, err := validateMembers(members, limits, nil); err == nil {
		t.Fatal("accepted mixed incarnation")
	}
	if _, err := validateMembers(testMembers(2), limits, []uint32{0, 0}); err == nil {
		t.Fatal("duplicate park")
	}
	if _, err := validateMembers(testMembers(8193), limits, nil); err == nil {
		t.Fatal("membership cap")
	}
	states[2].MaxEvents = 3
	routes := []*setRoute{{members: []int{0, 2}}, {members: []int{1}}}
	if !allocateRoutes(routes, states, limits) || routes[0].limits != (SubscriptionLimits{4, 256, 1}) || routes[1].limits != (SubscriptionLimits{2, 128, 1}) {
		t.Fatal("unbalanced route credit")
	}
	for _, bad := range []SubscriptionLimits{{4, 384, 2}, {6, 255, 2}, {6, 384, 1}} {
		if allocateRoutes(routes, states, bad) {
			t.Fatal("insufficient route budget", bad)
		}
	}
	if splitSubscriptionBudget([]uint32{math.MaxUint32, 1}, math.MaxUint32) != nil {
		t.Fatal("overflow")
	}
}

type testGatewaySet func(context.Context, *connect.BidiStream[messaging.SubscribeManyRequest, cluster.SubscribeManyResponse]) error

func (f testGatewaySet) SubscribeMany(ctx context.Context, s *connect.BidiStream[messaging.SubscribeManyRequest, cluster.SubscribeManyResponse]) error {
	return f(ctx, s)
}

func TestSetReconnectWithHeldFrame(t *testing.T) {
	var opens atomic.Int32
	event := &cluster.TopicEvent{Offset: 3, Publication: &Publication{Payload: []byte("value")}}
	size := uint32(proto.Size(event))
	server := testGatewaySet(func(ctx context.Context, stream *connect.BidiStream[messaging.SubscribeManyRequest, cluster.SubscribeManyResponse]) error {
		q, err := stream.Receive()
		if err != nil {
			return err
		}
		open := q.GetOpen()
		if len(open.GetSubscriptions()) != 2 {
			return invalidSet()
		}
		if !open.Subscriptions[0].WaitForAssignment || open.Subscriptions[1].WaitForAssignment {
			t.Errorf("wait policy changed after %d opens", opens.Load())
			return invalidSet()
		}
		switch opens.Add(1) {
		case 1:
			if err := stream.Send(&cluster.SubscribeManyResponse{Index: 0, FrameId: 1, Delivery: &Delivery{AssignmentEpoch: 9, Incarnation: []byte("initial"), OutstandingBytes: size, Events: []*cluster.TopicEvent{event}}}); err != nil {
				return err
			}
			return connect.NewError(connect.CodeUnavailable, errors.New("drain"))
		case 2:
			if !reflect.DeepEqual(open.InitiallyParked, []uint32{0}) || open.MaxInFlight != 1 || open.MaxEvents != 3 || open.MaxBytes != 256-size || open.Subscriptions[0].GetExpectedAssignmentEpoch() != 9 {
				t.Errorf("incorrect parked reopen %v", open)
				return invalidSet()
			}
			if err := stream.Send(&cluster.SubscribeManyResponse{Index: 1, FrameId: 1, Delivery: &Delivery{AssignmentEpoch: 2, Incarnation: []byte("initial")}}); err != nil {
				return err
			}
			q, err = stream.Receive()
			if err != nil {
				return err
			}
			if _, ok := q.Command.(*messaging.SubscribeManyRequest_Resume); !ok || q.GetResume() != 0 {
				t.Error("stale credit crossed streams")
				return invalidSet()
			}
			q, err = stream.Receive()
			if err != nil {
				return err
			}
			if q.GetCredit().GetIndex() != 1 || !q.GetCredit().GetPark() || q.GetCredit().GetFrameId() != 1 {
				return invalidSet()
			}
			q, err = stream.Receive()
			if err != nil {
				return err
			}
			if q.GetResume() != 1 {
				return invalidSet()
			}
			if err := stream.Send(&cluster.SubscribeManyResponse{Index: 1, Code: uint32(connect.CodeAborted)}); err != nil {
				return err
			}
			q, err = stream.Receive()
			if err != nil {
				return err
			}
			if q.GetRefresh().GetExpectedAssignmentEpoch() != 12 {
				return invalidSet()
			}
			if err := stream.Send(&cluster.SubscribeManyResponse{Index: 1, Code: uint32(connect.CodeNotFound)}); err != nil {
				return err
			}
			return stream.Send(&cluster.SubscribeManyResponse{Index: 0, Delivery: &Delivery{OffsetExpired: true, Incarnation: []byte("initial")}})
		default:
			return invalidSet()
		}
	})
	_, handler := messagingv1connect.NewSubscriptionSetServiceHandler(server)
	ts := httptest.NewUnstartedServer(handler)
	ts.EnableHTTP2 = true
	ts.StartTLS()
	defer ts.Close()
	client := newClient(&gatewayBackend{sets: messagingv1connect.NewSubscriptionSetServiceClient(ts.Client(), ts.URL)}, time.Second)
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	members := testMembers(2)
	members[0].Subscription.WaitForAssignment = true
	set, err := client.SubscribeMany(ctx, members, SubscriptionLimits{4, 256, 2})
	if err != nil {
		t.Fatal(err)
	}
	defer set.Close()
	next := func(index int) *MemberDelivery {
		t.Helper()
		d, err := set.Receive()
		if err != nil || d.Index != index {
			t.Fatalf("receive %d: %v %v", index, d, err)
		}
		return d
	}
	held := next(0)
	free := next(1)
	if free.Err != nil || held.Err != nil {
		t.Fatal("unexpected status")
	}
	held.Release()
	held.Release()
	resume := free.Park()
	resume()
	resume()
	if f := next(1); connect.CodeOf(f.Err) != connect.CodeAborted {
		t.Fatal("expected abort")
	}
	if set.Refresh(1, 12) != nil || set.Refresh(1, 12) == nil {
		t.Fatal("refresh gate")
	}
	if f := next(1); connect.CodeOf(f.Err) != connect.CodeNotFound {
		t.Fatal("expected terminal member")
	}
	if f := next(0); !errors.Is(f.Err, ErrOffsetExpired) {
		t.Fatal("expiry")
	}
	if _, err := set.Receive(); !errors.Is(err, io.EOF) {
		t.Fatal("missing end")
	}
	if opens.Load() != 2 {
		t.Fatal("unexpected reopens")
	}
}

func TestSetRejectsInvalidFramesAndCredits(t *testing.T) {
	limits := SubscriptionLimits{2, 128, 1}
	entries, err := validateMembers(testMembers(2), limits, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &SubscriptionSet{ctx: t.Context(), frames: make(chan *MemberDelivery, 2), commands: make(chan setCommand, 4)}
	r := &setRoute{limits: limits, members: []int{1, 0}}
	f := &cluster.SubscribeManyResponse{FrameId: 1, Delivery: &Delivery{AssignmentEpoch: 3}}
	if err := s.accept(r, entries, f); err != nil {
		t.Fatal(err)
	}
	held := <-s.frames
	if held.Index != 1 {
		t.Fatal("route remapping")
	}
	for _, bad := range []*cluster.SubscribeManyResponse{f, {Index: 2}, {Index: 1, FrameId: 1, Delivery: f.Delivery}, {Index: 1, FrameId: 2, Delivery: f.Delivery}, {Index: 1, Delivery: f.Delivery, Code: 1}} {
		if err := s.accept(r, entries, bad); err == nil {
			t.Fatal("accepted", bad)
		}
	}
	states := []gatewayMember{{held: held, sequence: 2}}
	credit := func(id uint64) error {
		return gatewayCommand(s, states, &messaging.SubscribeManyRequest{Command: &messaging.SubscribeManyRequest_Credit{Credit: &cluster.SubscribeManyCredit{FrameId: id}}})
	}
	if credit(1) == nil || credit(2) != nil || credit(2) == nil || len(s.commands) != 1 {
		t.Fatal("stale credit")
	}
}

func TestSetFullCapacityAcrossStores(t *testing.T) {
	limits := SubscriptionLimits{6, 384, 3}
	entries, err := validateMembers(testMembers(3), limits, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, routes := range [][]*setRoute{
		{{members: []int{0, 1}}, {members: []int{2}}},
		{{members: []int{0}}, {members: []int{1, 2}}},
	} {
		if !allocateRoutes(routes, entries, limits) {
			t.Fatal("sufficient budget")
		}
		for _, r := range routes {
			n := uint32(len(r.members))
			if r.limits != (SubscriptionLimits{2 * n, 128 * n, n}) {
				t.Fatalf("stranded credit: %v %v", r.members, r.limits)
			}
		}
	}
}
