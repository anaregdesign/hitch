package sdk

import (
	"context"
	"errors"
	"math"
	"net/http"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
)

// NewGatewaySubscriptionSetHandler authenticates each requested Keyspace
// before delegating a single logical subscription to the Direct SDK.
func NewGatewaySubscriptionSetHandler(authorize func(context.Context, string) (*Client, error), opts ...connect.HandlerOption) (string, http.Handler) {
	path, h := messagingv1connect.NewSubscriptionSetServiceHandler(messagingService{authorize}, opts...)
	return path, limitSubscriptions(h)
}

func invalidSet() error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New("invalid SubscribeMany command"))
}

func (s messagingService) openSet(ctx context.Context, open *messaging.SubscribeManyOpen) (*SubscriptionSet, error) {
	claim := ctx.Value(ingressKey{}).(*ingressClaim)
	if err := claim.enter(ctx); err != nil {
		return nil, err
	}
	defer claim.leave()
	var client *Client
	members := make([]SubscriptionMember, len(open.Subscriptions))
	for i, q := range open.Subscriptions {
		if q == nil || q.Topic == nil || q.StartOffset != nil {
			return nil, invalidSet()
		}
		space, err := s.keyspace(ctx, q.Topic.Keyspace)
		if err != nil {
			return nil, err
		}
		if client != nil && client != space.client {
			return nil, invalidSet()
		}
		client = space.client
		sub := subscription(q.Topic, q.Group, q.Consumer, q.Incarnation)
		sub.Generation, sub.MaxInFlight, sub.RoutingRevision = q.Generation, q.MaxInFlight, q.RoutingRevision
		sub.WaitForAssignment, sub.ExpectedAssignmentEpoch = q.WaitForAssignment, q.ExpectedAssignmentEpoch
		members[i] = SubscriptionMember{q.Topic.Keyspace, sub, q.MaxEvents, q.MaxBytes}
	}
	set, err := client.subscribeSet(ctx, members, SubscriptionLimits{open.MaxEvents, open.MaxBytes, open.MaxInFlight}, open.InitiallyParked)
	if err != nil {
		return nil, subscriptionError(ctx, err)
	}
	return set, nil
}

// IDs are bound to this downstream stream. The Direct SDK may be on a
// different physical sequence after reconnecting to a Store.
type gatewayMember struct {
	held     *MemberDelivery
	sequence uint64
	resume   func()
	aborted  bool
}

func gatewayCommand(set *SubscriptionSet, states []gatewayMember, q *messaging.SubscribeManyRequest) error {
	switch cmd := q.Command.(type) {
	case *messaging.SubscribeManyRequest_Credit:
		c := cmd.Credit
		if c == nil || c.Index >= uint32(len(states)) {
			return invalidSet()
		}
		m := &states[c.Index]
		if m.held == nil || c.FrameId != m.sequence {
			return invalidSet()
		}
		if c.Park {
			m.resume = m.held.Park()
		} else {
			m.held.Release()
		}
		m.held = nil
	case *messaging.SubscribeManyRequest_Resume:
		if cmd.Resume >= uint32(len(states)) || states[cmd.Resume].resume == nil {
			return invalidSet()
		}
		states[cmd.Resume].resume()
		states[cmd.Resume].resume = nil
	case *messaging.SubscribeManyRequest_Refresh:
		r := cmd.Refresh
		if r == nil || r.Index >= uint32(len(states)) || !states[r.Index].aborted {
			return invalidSet()
		}
		states[r.Index].aborted = false
		return wireError(set.Refresh(int(r.Index), r.ExpectedAssignmentEpoch))
	default:
		return invalidSet()
	}
	return nil
}

func (s messagingService) SubscribeMany(ctx context.Context, stream *connect.BidiStream[messaging.SubscribeManyRequest, cluster.SubscribeManyResponse]) error {
	writer, ok := ctx.Value(subscriptionWriterKey{}).(*http.ResponseController)
	if !ok {
		return connect.NewError(connect.CodeInternal, errors.New("subscription writer is missing"))
	}
	claim := ctx.Value(ingressKey{}).(*ingressClaim)
	open := new(messaging.SubscribeManyOpen)
	for {
		req, err := stream.Receive()
		if err != nil {
			return subscriptionError(ctx, err)
		}
		page := req.GetOpen()
		if page == nil || len(page.Subscriptions) == 0 || len(page.Subscriptions) > openPageMembers || len(page.InitiallyParked) > len(page.Subscriptions) ||
			uint64(len(open.Subscriptions))+uint64(len(page.Subscriptions)) > math.MaxUint32 ||
			page.MaxBytes == 0 || page.MaxBytes > 256<<20 || page.MaxInFlight == 0 || page.MaxInFlight > 4096 || page.MaxEvents == 0 || page.MaxEvents > 4096 {
			return invalidSet()
		}
		base := uint32(len(open.Subscriptions))
		var payload uint32
		if base == 0 {
			open.MaxEvents, open.MaxBytes, open.MaxInFlight = page.MaxEvents, page.MaxBytes, page.MaxInFlight
			payload = page.MaxBytes
		} else if page.MaxEvents != open.MaxEvents || page.MaxBytes != open.MaxBytes || page.MaxInFlight != open.MaxInFlight {
			return invalidSet()
		}
		if err := claim.charge(ingressCost{members: uint64(len(page.Subscriptions)), bytes: 2048*uint64(len(page.Subscriptions)) + uint64(payload)}); err != nil {
			return err
		}
		for _, i := range page.InitiallyParked {
			if i >= uint32(len(page.Subscriptions)) {
				return invalidSet()
			}
			open.InitiallyParked = append(open.InitiallyParked, base+i)
		}
		open.Subscriptions = append(open.Subscriptions, page.Subscriptions...)
		if !page.More {
			break
		}
	}
	if err := writer.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	set, err := s.openSet(ctx, open)
	if err != nil {
		return err
	}
	defer set.Close()
	states := make([]gatewayMember, len(open.Subscriptions))
	for _, i := range open.InitiallyParked {
		states[i].resume = func() { set.command(setCommand{int(i), resumeMember, 0}) }
	}

	type incoming struct {
		cmd *messaging.SubscribeManyRequest
		err error
	}
	commands := make(chan incoming)
	done := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(done)
		for {
			q, err := stream.Receive()
			select {
			case <-stop:
				return
			case commands <- incoming{q, err}:
				if err != nil {
					return
				}
			}
		}
	}()
	defer func() {
		close(stop)
		_ = writer.SetReadDeadline(time.Now())
		<-done
	}()

	for {
		select {
		case <-ctx.Done():
			return subscriptionError(ctx, ctx.Err())
		case <-set.done:
			return subscriptionError(ctx, set.err)
		case command := <-commands:
			if command.err != nil {
				return subscriptionError(ctx, command.err)
			}
			if err := gatewayCommand(set, states, command.cmd); err != nil {
				return err
			}
		case d := <-set.frames:
			set.received(d)
			m := &states[d.Index]
			frame := &cluster.SubscribeManyResponse{Index: uint32(d.Index), Delivery: d.Delivery}
			if d.Err == nil {
				m.sequence++
				if m.sequence == 0 {
					return badFrame()
				}
				m.held = d
				frame.FrameId = m.sequence
			} else if d.Delivery == nil {
				frame.Code = uint32(connect.CodeOf(d.Err))
				m.aborted = frame.Code == uint32(connect.CodeAborted)
			}
			if err := writer.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
				return err
			}
			if err := stream.Send(frame); err != nil {
				return subscriptionError(ctx, err)
			}
			if err := writer.SetWriteDeadline(time.Time{}); err != nil {
				return err
			}
			if set.remaining == 0 {
				return nil
			}
		}
	}
}
