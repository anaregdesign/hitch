package sdk

import (
	"context"
	"net/http"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
	"google.golang.org/protobuf/proto"
)

// NewGatewayAssignmentBatchHandler authenticates every Keyspace before
// invoking the same batch operation used by Direct consumers.
func NewGatewayAssignmentBatchHandler(authorize func(context.Context, string) (*Client, error), opts ...connect.HandlerOption) (string, http.Handler) {
	return messagingv1connect.NewAssignmentBatchServiceHandler(messagingService{authorize}, opts...)
}

func (s messagingService) assignmentBatch(ctx context.Context, p []AssignmentPosition, release bool) ([]*cluster.AssignmentResult, error) {
	var client *Client
	for _, a := range p {
		space, err := s.keyspace(ctx, a.Keyspace)
		if err != nil {
			return nil, err
		}
		if client != nil && client != space.client {
			return nil, wireError(invalidRequest("mixed assignment principals"))
		}
		client = space.client
	}
	results, err := client.assignmentCall(ctx, p, release)
	if err != nil {
		return nil, wireError(err)
	}
	var size int
	out := make([]*cluster.AssignmentResult, len(results))
	for i, v := range results {
		r := &cluster.AssignmentResult{State: v.State, Attempted: v.Attempted, Confirmed: v.Confirmed}
		if v.Err != nil {
			r.Code = uint32(connect.CodeOf(v.Err))
		}
		// Responses may combine several Store chunks. Reserve space for
		// remaining status records even when Inspect includes large policies.
		if size+proto.Size(r)+5+16*(len(out)-i-1) > 8<<20 {
			r = &cluster.AssignmentResult{Code: uint32(connect.CodeResourceExhausted), Attempted: v.Attempted}
		}
		size += proto.Size(r) + 5
		out[i] = r
	}
	return out, nil
}

func (s messagingService) InspectMany(ctx context.Context, req *connect.Request[messaging.InspectManyRequest]) (*connect.Response[cluster.InspectManyResponse], error) {
	if len(req.Msg.Items) == 0 || len(req.Msg.Items) > assignmentChunkItems || proto.Size(req.Msg) > assignmentChunkBytes {
		return nil, wireError(invalidRequest("invalid assignment chunk"))
	}
	p := make([]AssignmentPosition, len(req.Msg.Items))
	for i, v := range req.Msg.Items {
		if v == nil || v.Topic == nil {
			return nil, wireError(invalidRequest("missing assignment position"))
		}
		p[i] = AssignmentPosition{Keyspace: v.Topic.Keyspace, Subscription: subscription(v.Topic, v.Group, "", v.Incarnation)}
		p[i].Subscription.RoutingRevision = v.RoutingRevision
	}
	out, err := s.assignmentBatch(ctx, p, false)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.InspectManyResponse{Results: out}), nil
}

func (s messagingService) ReleaseAssignments(ctx context.Context, req *connect.Request[messaging.ReleaseAssignmentsRequest]) (*connect.Response[cluster.ReleaseAssignmentsResponse], error) {
	if len(req.Msg.Items) == 0 || len(req.Msg.Items) > assignmentChunkItems || proto.Size(req.Msg) > assignmentChunkBytes {
		return nil, wireError(invalidRequest("invalid assignment chunk"))
	}
	p := make([]AssignmentPosition, len(req.Msg.Items))
	for i, v := range req.Msg.Items {
		if v == nil || v.Topic == nil {
			return nil, wireError(invalidRequest("missing assignment position"))
		}
		sub := subscription(v.Topic, v.Group, v.Consumer, v.Incarnation)
		sub.ExpectedAssignmentEpoch = &v.Epoch
		sub.Generation = v.Generation
		sub.RoutingRevision = v.RoutingRevision
		p[i] = AssignmentPosition{Keyspace: v.Topic.Keyspace, Subscription: sub}
	}
	out, err := s.assignmentBatch(ctx, p, true)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.ReleaseAssignmentsResponse{Results: out}), nil
}
