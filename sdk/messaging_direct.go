package sdk

import (
	"bytes"
	"context"
	"errors"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
)

type messageCall func(context.Context, *routing.MessageClient, *cluster.ShardTarget) error

// routeMessage consults the owning shard, refreshing on a stale target.
// Once a Catalog incarnation has been observed no retry may unpin it.
func (b *directBackend) routeMessage(ctx context.Context, topic *ClusterTopicPartition, incarnation []byte, invoke messageCall) error {
	pos := append(append([]byte(topic.Keyspace), 0), TopicAnchor(topic)...)
	var last error
	lookup := b.router.Lookup
	for range 2 {
		route, err := lookup(ctx, pos)
		if errors.Is(err, routing.ErrCatalogUnavailable) {
			return connect.NewError(connect.CodeUnavailable, routing.ErrCatalogUnavailable)
		}
		if err != nil {
			return err
		}
		lookup = b.router.Refresh
		if len(incarnation) == 0 {
			incarnation = route.Target.ClusterIncarnation
		} else if !bytes.Equal(incarnation, route.Target.ClusterIncarnation) {
			// A cached route may be stale. Refresh once, never change the pin.
			last = connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
			continue
		}
		for pass := range 2 {
			for _, rep := range route.Replicas {
				if rep.Learner || (rep.ReplicaId == route.LeaderReplicaId) != (pass == 0) {
					continue
				}
				c, err := b.router.Messages(rep.Store)
				if err != nil {
					return err
				}
				last = invoke(ctx, c, route.Target)
				if last == nil {
					return nil
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if connect.CodeOf(last) != connect.CodeUnavailable && !routing.IsMessageRedirect(last) {
					return last
				}
			}
		}
	}
	// Never carry Store routing hints or transport addresses over the
	// public RPC boundary after the routing budget is exhausted.
	if last == nil || routing.IsMessageRedirect(last) || connect.CodeOf(last) == connect.CodeUnavailable {
		return connect.NewError(connect.CodeUnavailable, errors.New("Topic partition owner unavailable"))
	}
	return last
}

func (b *directBackend) openSubscription(attempt context.Context, s *SubscriptionStream) (*Delivery, error) {
	t := s.space.topic(s.sub)
	err := b.routeMessage(attempt, t, s.sub.ClusterIncarnation, func(attempt context.Context, c *routing.MessageClient, target *cluster.ShardTarget) error {
		if len(s.sub.ClusterIncarnation) == 0 {
			s.sub.ClusterIncarnation = bytes.Clone(target.ClusterIncarnation)
		}
		return s.handshake(attempt, func(ctx context.Context) (*deliveryStream, error) {
			return c.Subscribe(ctx, connect.NewRequest(&cluster.SubscribeRequest{
				Target: target, Topic: t, Group: s.sub.Group, Consumer: s.sub.Consumer, Generation: s.sub.Generation, RoutingRevision: s.sub.RoutingRevision,
				WaitForAssignment: s.sub.WaitForAssignment, ExpectedAssignmentEpoch: s.sub.ExpectedAssignmentEpoch,
				StartOffset: s.start, MaxEvents: s.count, MaxBytes: s.credit, MaxInFlight: s.sub.MaxInFlight,
			}))
		})
	})
	if err != nil {
		return nil, err
	}
	return s.wire.Msg(), nil
}

func (b *directBackend) confirm(ctx context.Context, topic *ClusterTopicPartition, incarnation []byte, invoke messageCall) error {
	return retryConfirmation(ctx, func() error {
		return b.routeMessage(ctx, topic, incarnation, func(ctx context.Context, c *routing.MessageClient, target *cluster.ShardTarget) error {
			if len(incarnation) == 0 {
				incarnation = target.ClusterIncarnation
			}
			return invoke(ctx, c, target)
		})
	}, true)
}

func (b *directBackend) ack(ctx context.Context, in *messaging.AckRequest) (uint64, error) {
	var next uint64
	err := b.confirm(ctx, in.Topic, in.Incarnation, func(ctx context.Context, c *routing.MessageClient, target *cluster.ShardTarget) error {
		res, err := c.Ack(ctx, connect.NewRequest(&cluster.AckRequest{
			Target: target, Topic: in.Topic, Group: in.Group, Consumer: in.Consumer,
			AckToken: in.Tokens[0], AdditionalTokens: in.Tokens[1:], Effects: in.Effects,
		}))
		if err == nil {
			next = res.Msg.NextOffset
		}
		return err
	})
	return next, err
}

func (b *directBackend) nack(ctx context.Context, in *messaging.NackRequest) (*ClusterNackResponse, error) {
	var out *ClusterNackResponse
	err := b.confirm(ctx, in.Topic, in.Incarnation, func(ctx context.Context, c *routing.MessageClient, target *cluster.ShardTarget) error {
		res, err := c.Nack(ctx, connect.NewRequest(&cluster.NackRequest{
			Target: target, Topic: in.Topic, Group: in.Group, Consumer: in.Consumer,
			AckToken: in.Token, Reason: in.Reason,
		}))
		if err == nil {
			out = res.Msg
		}
		return err
	})
	return out, err
}

func (b *directBackend) inspect(ctx context.Context, in *messaging.InspectRequest) (*ClusterInspectResponse, error) {
	var out *ClusterInspectResponse
	err := b.routeMessage(ctx, in.Topic, in.Incarnation, func(ctx context.Context, c *routing.MessageClient, target *cluster.ShardTarget) error {
		res, err := c.Inspect(ctx, connect.NewRequest(&cluster.InspectRequest{Target: target, Topic: in.Topic, Group: in.Group, RoutingRevision: in.RoutingRevision}))
		if err != nil {
			return err
		}
		if !bytes.Equal(res.Msg.Incarnation, target.ClusterIncarnation) {
			return connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
		}
		out = res.Msg
		return nil
	})
	return out, err
}

func (b *directBackend) control(ctx context.Context, in *ClusterControlRequest) (*ClusterControlResponse, error) {
	req := &cluster.ControlRequest{
		Topic: in.Topic, Group: in.Group, ExpectedIncarnation: in.ExpectedIncarnation, ExpectedRevision: in.ExpectedRevision, RoutingRevision: in.RoutingRevision,
		Action: in.Action, Reason: in.Reason, Policy: in.Policy, Assignment: in.Assignment, ExpectedNext: in.ExpectedNext,
		ReleaseProtection: in.ReleaseProtection, DeadLetterId: in.DeadLetterId,
	}
	switch start := in.Start.(type) {
	case *ClusterControlRequest_Offset:
		req.Start = &cluster.ControlRequest_Offset{Offset: start.Offset}
	case *ClusterControlRequest_UnixMillis:
		req.Start = &cluster.ControlRequest_UnixMillis{UnixMillis: start.UnixMillis}
	case *ClusterControlRequest_Earliest:
		req.Start = &cluster.ControlRequest_Earliest{Earliest: start.Earliest}
	case *ClusterControlRequest_Latest:
		req.Start = &cluster.ControlRequest_Latest{Latest: start.Latest}
	}
	var out *ClusterControlResponse
	err := b.routeMessage(ctx, req.Topic, req.ExpectedIncarnation, func(ctx context.Context, c *routing.MessageClient, target *cluster.ShardTarget) error {
		req.Target = target
		res, err := c.Control(ctx, connect.NewRequest(req))
		if err == nil {
			out = res.Msg
		}
		return err
	})
	return out, err
}

func (b *directBackend) releaseAssignment(ctx context.Context, in *messaging.ReleaseAssignmentRequest) error {
	return b.routeMessage(ctx, in.Topic, in.Incarnation, func(ctx context.Context, c *routing.MessageClient, target *cluster.ShardTarget) error {
		_, err := c.ReleaseAssignment(ctx, connect.NewRequest(&cluster.ReleaseAssignmentRequest{
			Target: target, Topic: in.Topic, Group: in.Group, Consumer: in.Consumer, Generation: in.Generation, Epoch: in.Epoch, RoutingRevision: in.RoutingRevision,
		}))
		return err
	})
}
