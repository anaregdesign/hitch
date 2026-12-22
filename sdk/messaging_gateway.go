package sdk

import (
	"bytes"
	"context"

	"connectrpc.com/connect"
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
)

func (b *gatewayBackend) openSubscription(attempt context.Context, s *SubscriptionStream) (*Delivery, error) {
	// The Gateway can drain a stream after sending HTTP 200. At that point
	// RoundTrip has returned, so advance the preferred origin here. A
	// concurrent transport failure or reconnect may already have done so.
	if len(b.transport.hosts) > 1 {
		current := b.transport.preferred.Load()
		s.reconnect = func() { b.transport.preferred.CompareAndSwap(current, current+1) }
	}
	err := s.handshake(attempt, func(ctx context.Context) (*deliveryStream, error) {
		return b.messages.Subscribe(ctx, connect.NewRequest(&messaging.SubscribeRequest{
			Topic: s.space.topic(s.sub), Group: s.sub.Group, Consumer: s.sub.Consumer, Generation: s.sub.Generation, RoutingRevision: s.sub.RoutingRevision,
			WaitForAssignment: s.sub.WaitForAssignment, ExpectedAssignmentEpoch: s.sub.ExpectedAssignmentEpoch,
			Incarnation: s.sub.ClusterIncarnation, StartOffset: s.start,
			MaxEvents: s.count, MaxBytes: s.credit, MaxInFlight: s.sub.MaxInFlight,
		}))
	})
	if err != nil {
		return nil, err
	}
	first := s.wire.Msg()
	if len(first.Incarnation) == 0 || len(first.Incarnation) > 64 {
		return nil, connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
	}
	if len(s.sub.ClusterIncarnation) == 0 {
		s.sub.ClusterIncarnation = bytes.Clone(first.Incarnation)
	}
	return first, nil
}

func (b *gatewayBackend) ack(ctx context.Context, in *messaging.AckRequest) (uint64, error) {
	var next uint64
	err := retryConfirmation(ctx, func() error {
		res, err := b.messages.Ack(ctx, connect.NewRequest(in))
		if err == nil {
			next = res.Msg.NextOffset
		}
		return err
	}, false)
	return next, err
}

func (b *gatewayBackend) nack(ctx context.Context, in *messaging.NackRequest) (*ClusterNackResponse, error) {
	var out *ClusterNackResponse
	err := retryConfirmation(ctx, func() error {
		res, err := b.messages.Nack(ctx, connect.NewRequest(in))
		if err == nil {
			out = res.Msg
		}
		return err
	}, false)
	return out, err
}

func (b *gatewayBackend) inspect(ctx context.Context, in *messaging.InspectRequest) (*ClusterInspectResponse, error) {
	return unary(ctx, in, b.messages.Inspect)
}

// The operator service can inspect absent and deleted Groups. Its endpoint
// must never be selected by a Keyspace caller.
type operatorGateway struct{ *gatewayBackend }

func (b operatorGateway) inspect(ctx context.Context, in *messaging.InspectRequest) (*ClusterInspectResponse, error) {
	return unary(ctx, &admin.InspectRequest{Topic: in.Topic, Group: in.Group, RoutingRevision: in.RoutingRevision}, b.admin.Inspect)
}

func (b operatorGateway) control(ctx context.Context, in *ClusterControlRequest) (*ClusterControlResponse, error) {
	return unary(ctx, in, b.admin.Control)
}

func (b *gatewayBackend) releaseAssignment(ctx context.Context, in *messaging.ReleaseAssignmentRequest) error {
	_, err := b.assignments.ReleaseAssignment(ctx, connect.NewRequest(in))
	return err
}
