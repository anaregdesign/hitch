package sdk

import (
	"context"
	"errors"
	"net/http"
	"time"

	"connectrpc.com/connect"
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
)

type messagingService struct {
	authorize func(context.Context, string) (*Client, error)
}
type messagingAdminService struct {
	authorize func(context.Context, string) (*MessagingAdmin, error)
}

// NewGatewayMessagingHandler exposes messaging for authorized Direct clients.
func NewGatewayMessagingHandler(authorize func(context.Context, string) (*Client, error), opts ...connect.HandlerOption) (string, http.Handler) {
	path, h := messagingv1connect.NewMessagingServiceHandler(messagingService{authorize}, opts...)
	return path, limitSubscriptions(h)
}

// NewGatewayAssignmentHandler exposes conditional lease release for authorized Direct clients.
func NewGatewayAssignmentHandler(authorize func(context.Context, string) (*Client, error), opts ...connect.HandlerOption) (string, http.Handler) {
	return messagingv1connect.NewAssignmentServiceHandler(messagingService{authorize}, opts...)
}

// NewGatewayAdminHandler exposes Group management for authorized Direct operators.
func NewGatewayAdminHandler(authorize func(context.Context, string) (*MessagingAdmin, error), opts ...connect.HandlerOption) (string, http.Handler) {
	return adminv1connect.NewMessagingAdminServiceHandler(messagingAdminService{authorize}, opts...)
}

func (s messagingAdminService) operator(ctx context.Context, name string) (*MessagingAdmin, error) {
	a, err := s.authorize(ctx, name)
	if err != nil {
		return nil, err
	}
	if _, ok := a.backend.(*directBackend); !ok {
		return nil, connect.NewError(connect.CodeInternal, errors.New("expected a Direct operator"))
	}
	return a, nil
}

func (s messagingService) keyspace(ctx context.Context, name string) (*Keyspace, error) {
	c, err := s.authorize(ctx, name)
	if err != nil {
		return nil, err
	}
	if _, ok := c.backend.(*directBackend); !ok {
		return nil, connect.NewError(connect.CodeInternal, errors.New("expected a Direct client"))
	}
	space, err := c.Keyspace(name)
	if err != nil {
		return nil, wireError(err)
	}
	return space, nil
}

type subscriptionWriterKey struct{}

const maxSubscriptions = 256

// Count the request body and the lifetime of the stream in the admission
// limit. A slow subscriber must not take a slot away from its own ACK.
func limitSubscriptions(next http.Handler) http.Handler {
	fallback, _ := NewGatewaySubscriptions(nil)
	errorsOut := connect.NewErrorWriter()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != messagingv1connect.MessagingServiceSubscribeProcedure && r.URL.Path != messagingv1connect.SubscriptionSetServiceSubscribeManyProcedure && r.URL.Path != messagingv1connect.AssignmentWatchServiceWatchAssignmentsProcedure {
			next.ServeHTTP(w, r)
			return
		}
		claim, _ := r.Context().Value(ingressKey{}).(*ingressClaim)
		if claim == nil {
			claim = &ingressClaim{pool: fallback}
			r = r.WithContext(context.WithValue(r.Context(), ingressKey{}, claim))
		}
		if err := claim.charge(ingressCost{streams: 1, bytes: 4096}); err != nil {
			_ = errorsOut.Write(w, r, err)
			return
		}
		defer claim.close()
		writer := http.NewResponseController(w)
		if err := writer.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			_ = errorsOut.Write(w, r, connect.NewError(connect.CodeInternal, err))
			return
		}
		defer writer.SetReadDeadline(time.Time{})
		ctx := context.WithValue(r.Context(), subscriptionWriterKey{}, writer)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func subscription(topic *ClusterTopicPartition, group, consumer string, incarnation []byte) Subscription {
	return Subscription{
		TopicID: topic.GetTopicId(), Partition: topic.GetPartition(), Group: group, Consumer: consumer, ClusterIncarnation: incarnation,
	}
}

// A deliberate Gateway drain is transient for the subscriber. A cancellation
// from the caller remains terminal.
func subscriptionError(ctx context.Context, err error) error {
	if errors.Is(context.Cause(ctx), ErrUnavailable) {
		return connect.NewError(connect.CodeUnavailable, ErrUnavailable)
	}
	return wireError(err)
}

func (s messagingService) Subscribe(ctx context.Context, req *connect.Request[messaging.SubscribeRequest], out *connect.ServerStream[Delivery]) error {
	in := req.Msg
	if in.MaxEvents == 0 || in.MaxEvents > 128 || in.MaxBytes == 0 || in.MaxBytes > 4<<20 || in.MaxInFlight > maxDeliveryRanges {
		return invalidSet()
	}
	claim := ctx.Value(ingressKey{}).(*ingressClaim)
	if err := claim.charge(ingressCost{bytes: uint64(in.MaxBytes)}); err != nil {
		return err
	}
	if err := claim.enter(ctx); err != nil {
		return err
	}
	space, err := s.keyspace(ctx, in.Topic.GetKeyspace())
	claim.leave()
	if err != nil {
		return err
	}
	writer, ok := ctx.Value(subscriptionWriterKey{}).(*http.ResponseController)
	if !ok {
		return connect.NewError(connect.CodeInternal, errors.New("subscription writer is missing"))
	}
	if err := writer.SetReadDeadline(time.Time{}); err != nil {
		return err
	}

	sub := subscription(in.Topic, in.Group, in.Consumer, in.Incarnation)
	sub.RoutingRevision = in.RoutingRevision
	sub.Generation, sub.MaxInFlight = in.Generation, in.MaxInFlight
	sub.WaitForAssignment = in.WaitForAssignment
	sub.ExpectedAssignmentEpoch = in.ExpectedAssignmentEpoch
	stream, err := space.Subscribe(ctx, sub, in.StartOffset, in.MaxEvents, in.MaxBytes)
	if err != nil {
		return subscriptionError(ctx, err)
	}
	defer stream.Close()

	// Do not queue, acknowledge or advance on send. The Store owns all
	// progress. Offset expiry has a final frame containing the lost interval.
	for {
		delivery, err := stream.Receive()
		if err != nil && (delivery == nil || !errors.Is(err, ErrOffsetExpired)) {
			return subscriptionError(ctx, err)
		}
		if err := writer.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		if err := out.Send(delivery); err != nil {
			return err
		}
		if err := writer.SetWriteDeadline(time.Time{}); err != nil {
			return err
		}
		if delivery.OffsetExpired {
			return nil
		}
	}
}

func (s messagingService) Ack(ctx context.Context, req *connect.Request[messaging.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	in := req.Msg
	space, err := s.keyspace(ctx, in.Topic.GetKeyspace())
	if err != nil {
		return nil, err
	}
	sub := subscription(in.Topic, in.Group, in.Consumer, in.Incarnation)
	var next uint64
	if in.Effects == nil {
		next, err = space.AckCompleted(ctx, sub, in.Tokens)
	} else {
		if len(in.Tokens) != 1 {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("ACK with effects requires one token"))
		}
		next, err = space.AckWithEffects(ctx, sub, in.Tokens[0], in.Effects)
	}
	if err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(&cluster.AckResponse{NextOffset: next}), nil
}

func (s messagingService) ReleaseAssignment(ctx context.Context, req *connect.Request[messaging.ReleaseAssignmentRequest]) (*connect.Response[cluster.ReleaseAssignmentResponse], error) {
	in := req.Msg
	space, err := s.keyspace(ctx, in.Topic.GetKeyspace())
	if err != nil {
		return nil, err
	}
	sub := subscription(in.Topic, in.Group, in.Consumer, in.Incarnation)
	sub.Generation = in.Generation
	sub.RoutingRevision = in.RoutingRevision
	if err := space.ReleaseAssignment(ctx, sub, in.Epoch); err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(&cluster.ReleaseAssignmentResponse{}), nil
}

func (s messagingService) Nack(ctx context.Context, req *connect.Request[messaging.NackRequest]) (*connect.Response[ClusterNackResponse], error) {
	in := req.Msg
	space, err := s.keyspace(ctx, in.Topic.GetKeyspace())
	if err != nil {
		return nil, err
	}
	result, err := space.Nack(ctx, subscription(in.Topic, in.Group, in.Consumer, in.Incarnation), in.Token, in.Reason)
	if err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(result), nil
}

func (s messagingService) Inspect(ctx context.Context, req *connect.Request[messaging.InspectRequest]) (*connect.Response[ClusterInspectResponse], error) {
	in := req.Msg
	space, err := s.keyspace(ctx, in.Topic.GetKeyspace())
	if err != nil {
		return nil, err
	}
	sub := subscription(in.Topic, in.Group, "", in.Incarnation)
	sub.RoutingRevision = in.RoutingRevision
	result, err := space.Inspect(ctx, sub)
	if err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(result), nil
}

func (s messagingAdminService) Inspect(ctx context.Context, req *connect.Request[admin.InspectRequest]) (*connect.Response[ClusterInspectResponse], error) {
	in := req.Msg
	operator, err := s.operator(ctx, in.Topic.GetKeyspace())
	if err != nil {
		return nil, err
	}
	result, err := operator.Inspect(ctx, in.Topic, in.Group)
	if err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(result), nil
}

func (s messagingAdminService) Control(ctx context.Context, req *connect.Request[ClusterControlRequest]) (*connect.Response[ClusterControlResponse], error) {
	operator, err := s.operator(ctx, req.Msg.Topic.GetKeyspace())
	if err != nil {
		return nil, err
	}
	result, err := operator.Control(ctx, req.Msg)
	if err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(result), nil
}
