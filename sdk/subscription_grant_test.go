package sdk

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
)

type grantServer func(context.Context, *connect.BidiStream[cluster.SubscribeManyRequest, cluster.SubscribeManyResponse]) error

func (g grantServer) SubscribeMany(ctx context.Context, s *connect.BidiStream[cluster.SubscribeManyRequest, cluster.SubscribeManyResponse]) error {
	return g(ctx, s)
}

type replanFunc func(context.Context, []memberState, bool) ([]*setRoute, error)

func (f replanFunc) setRoutes(ctx context.Context, m []memberState, b bool) ([]*setRoute, error) {
	return f(ctx, m, b)
}

func TestGrantReplanWhileHeld(t *testing.T) {
	// Use a single usable frame. Route A drops after its first delivery.
	// Delay its fresh lookup until B delivers, then restore A and park B.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first := make(chan struct{})
	looking := make(chan struct{})
	recoverRoute := make(chan struct{})
	peer := func(index int, disconnect bool) *setRoute {
		_, h := clusterv1connect.NewSubscriptionSetServiceHandler(grantServer(func(ctx context.Context, s *connect.BidiStream[cluster.SubscribeManyRequest, cluster.SubscribeManyResponse]) error {
			q, err := s.Receive()
			if err != nil {
				return err
			}
			if len(q.GetOpen().GetSubscriptions()) != 1 {
				return badFrame()
			}
			if err := s.Send(&cluster.SubscribeManyResponse{Attached: true}); err != nil {
				return err
			}
			if index == 1 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-first:
				}
			}
			for range 2 {
				if err := s.Send(&cluster.SubscribeManyResponse{NoticeId: 1}); err != nil {
					return err
				}
			}
			cmd, err := s.Receive()
			if err != nil {
				return err
			}
			if cmd.GetGrant().GetNoticeId() != 1 {
				return badFrame()
			}
			if err := s.Send(&cluster.SubscribeManyResponse{FrameId: 1, Delivery: &Delivery{AssignmentEpoch: 1}}); err != nil {
				return err
			}
			if disconnect {
				close(first)
				return connect.NewError(connect.CodeUnavailable, ErrUnavailable)
			}
			for {
				if _, err := s.Receive(); err != nil {
					return err
				}
			}
		}))
		srv := httptest.NewUnstartedServer(h)
		srv.EnableHTTP2 = true
		srv.StartTLS()
		t.Cleanup(srv.Close)
		return &setRoute{direct: &routing.MessageClient{SubscriptionSetServiceClient: clusterv1connect.NewSubscriptionSetServiceClient(srv.Client(), srv.URL)}, members: []int{index}, targets: []*cluster.ShardTarget{{ShardId: 2}}}
	}
	a, b, replacement := peer(0, true), peer(1, false), peer(0, false)
	limits := SubscriptionLimits{2, 128, 1}
	entries, err := validateMembers(testMembers(2), limits, nil)
	if err != nil {
		t.Fatal(err)
	}
	planner := replanFunc(func(ctx context.Context, subset []memberState, refresh bool) ([]*setRoute, error) {
		if len(subset) != 1 || subset[0].Keyspace != "space-0" || !refresh {
			return nil, badFrame()
		}
		close(looking)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-recoverRoute:
		}
		return []*setRoute{replacement}, nil
	})
	s := &SubscriptionSet{ctx: ctx, cancel: cancel, done: make(chan struct{}), frames: make(chan *MemberDelivery, 2), commands: make(chan setCommand, 4), remaining: 2}
	go func() {
		defer close(s.done)
		defer cancel()
		s.err = s.directRound(planner, []*setRoute{a, b}, entries, limits, 3*time.Second)
	}()
	defer s.Close()
	next := func(idx int) *MemberDelivery {
		t.Helper()
		f, err := s.Receive()
		if err != nil || f.Err != nil || f.Index != idx {
			t.Fatalf("member %d: %v %v", idx, f, err)
		}
		return f
	}
	held := next(0)
	select {
	case <-looking:
	case <-ctx.Done():
		t.Fatal("route did not enter recovery")
	}
	select {
	case <-s.frames:
		t.Fatal("held credit reused")
	default:
	}
	held.Release()
	held.Release()
	sporadic := next(1)
	sporadic.Park()
	close(recoverRoute)
	late := next(0)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	late.Release()
}

func TestGrantIdleRefundAndRotation(t *testing.T) {
	limits := SubscriptionLimits{2, 128, 1}
	entries, err := validateMembers(testMembers(2), limits, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := &setRoute{members: []int{0, 1}, commands: make(chan setCommand, 3), attached: true}
	owners := []memberRoute{{r, 0}, {r, 1}}
	p := grantPool{free: limits}
	arrive := func(f *cluster.SubscribeManyResponse) {
		t.Helper()
		if err := p.arrive(nil, r, entries, f); err != nil {
			t.Fatal(err)
		}
	}
	issue := func(want int) {
		t.Helper()
		if err := p.dispatch(entries, owners); err != nil || len(r.commands) != 1 || (<-r.commands).index != want {
			t.Fatal("unfair grant", want, err)
		}
	}
	arrive(&cluster.SubscribeManyResponse{NoticeId: 1})
	issue(0)
	arrive(&cluster.SubscribeManyResponse{Index: 1, NoticeId: 1})
	arrive(&cluster.SubscribeManyResponse{NoticeId: 1, Idle: true})
	if p.free != limits {
		t.Fatal("lost idle credit")
	}
	if err := p.arrive(nil, r, entries, &cluster.SubscribeManyResponse{NoticeId: 1, Idle: true}); err == nil {
		t.Fatal("duplicate refund")
	}
	arrive(&cluster.SubscribeManyResponse{NoticeId: 2})
	issue(1)
}
