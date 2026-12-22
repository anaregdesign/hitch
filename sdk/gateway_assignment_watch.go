package sdk

import (
	"context"
	"math"
	"net/http"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
	"google.golang.org/protobuf/proto"
)

// NewGatewayAssignmentWatchHandler delegates assignment discovery to a
// Direct client, charging this Gateway's independent stream budget.
func NewGatewayAssignmentWatchHandler(authorize func(context.Context, string) (*Client, error), opts ...connect.HandlerOption) (string, http.Handler) {
	path, h := messagingv1connect.NewAssignmentWatchServiceHandler(messagingService{authorize}, opts...)
	return path, limitSubscriptions(h)
}

func (s messagingService) openWatch(ctx context.Context, in *messaging.WatchAssignmentsRequest) (*AssignmentWatch, error) {
	n := len(in.Items)
	if n == 0 || n > watchPageMembers || len(in.Consumers) != n || proto.Size(in) > watchPageBytes || in.ResumeRevision == math.MaxUint64 {
		return nil, invalidRequest("invalid assignment watch page")
	}
	claim, ok := ctx.Value(ingressKey{}).(*ingressClaim)
	if !ok {
		return nil, invalidRequest("missing assignment watch admission")
	}
	if err := claim.charge(ingressCost{members: uint64(n), bytes: uint64(n) * 2048}); err != nil {
		return nil, err
	}
	if err := claim.enter(ctx); err != nil {
		return nil, err
	}
	defer claim.leave()
	var c *Client
	p := make([]AssignmentPosition, n)
	granted := map[string]bool{}
	for i, item := range in.Items {
		if item == nil || item.Topic == nil {
			return nil, invalidRequest("missing watch position")
		}
		k := item.Topic.Keyspace
		if !granted[k] {
			space, err := s.keyspace(ctx, k)
			if err != nil {
				return nil, err
			}
			if c != nil && c != space.client {
				return nil, invalidRequest("mixed watch principals")
			}
			c = space.client
			granted[k] = true
		}
		sub := subscription(item.Topic, item.Group, in.Consumers[i], item.Incarnation)
		sub.RoutingRevision = item.RoutingRevision
		p[i] = AssignmentPosition{Keyspace: k, Subscription: sub}
	}
	return c.watchAssignments(ctx, p, in.ResumeRevision)
}

func (s messagingService) WatchAssignments(ctx context.Context, req *connect.Request[messaging.WatchAssignmentsRequest], out *connect.ServerStream[cluster.WatchAssignmentsResponse]) error {
	writer, ok := ctx.Value(subscriptionWriterKey{}).(*http.ResponseController)
	if !ok {
		return wireError(invalidRequest("missing watch response controller"))
	}
	if err := writer.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	w, err := s.openWatch(ctx, req.Msg)
	if err != nil {
		return subscriptionError(ctx, err)
	}
	defer w.Close()
	// Coalescing may skip local snapshots. Allocate a contiguous sequence
	// for this wire stream, independent of the backend's receive rate.
	revision := req.Msg.ResumeRevision
	for {
		snap, err := w.Receive()
		if err != nil {
			return subscriptionError(ctx, err)
		}
		if revision == math.MaxUint64 {
			return wireError(invalidRequest("assignment revision exhausted"))
		}
		revision++
		reply := &cluster.WatchAssignmentsResponse{Revision: revision, Assigned: make([]uint32, len(snap.Assigned))}
		for i, k := range snap.Assigned {
			reply.Assigned[i] = uint32(k)
		}
		if err := writer.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		if err := out.Send(reply); err != nil {
			return err
		}
		if err := writer.SetWriteDeadline(time.Time{}); err != nil {
			return err
		}
	}
}
