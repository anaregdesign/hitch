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

func (b *gatewayBackend) assignmentPlan(_ context.Context, p []AssignmentPosition, ids []int, out []AssignmentResult, release, _ bool) []assignmentChunk {
	if release {
		return assignmentChunks(ids, func(i int) *messaging.ReleaseAssignmentRequest {
			sub := p[i].Subscription
			return &messaging.ReleaseAssignmentRequest{Topic: assignmentTopic(p[i]), Group: sub.Group, Consumer: sub.Consumer, Generation: sub.Generation, Incarnation: sub.ClusterIncarnation, Epoch: *sub.ExpectedAssignmentEpoch, RoutingRevision: sub.RoutingRevision}
		}, func(items []*messaging.ReleaseAssignmentRequest) *messaging.ReleaseAssignmentsRequest {
			return &messaging.ReleaseAssignmentsRequest{Items: items}
		}, nil, b, out)
	}
	return assignmentChunks(ids, func(i int) *messaging.InspectRequest {
		sub := p[i].Subscription
		return &messaging.InspectRequest{Topic: assignmentTopic(p[i]), Group: sub.Group, Incarnation: sub.ClusterIncarnation, RoutingRevision: sub.RoutingRevision}
	}, func(items []*messaging.InspectRequest) *messaging.InspectManyRequest {
		return &messaging.InspectManyRequest{Items: items}
	}, nil, b, out)
}

func (b *directBackend) assignmentPlan(ctx context.Context, p []AssignmentPosition, ids []int, out []AssignmentResult, release, refresh bool) []assignmentChunk {
	type destination struct {
		client *routing.MessageClient
		target *cluster.ShardTarget
	}
	cached := make(map[uint64]destination)
	targets := make([]*cluster.ShardTarget, len(p))
	groups := make(map[*routing.MessageClient][]int)
	var order []*routing.MessageClient

	resolve := func(i int) (destination, error) {
		if err := ctx.Err(); err != nil {
			return destination{}, err
		}
		topic := assignmentTopic(p[i])
		sub := p[i].Subscription
		pos := append(append([]byte(topic.Keyspace), 0), TopicAnchor(topic)...)
		route, err := b.router.Lookup(ctx, pos)
		if err != nil {
			return destination{}, err
		}
		pin := sub.ClusterIncarnation
		if d, ok := cached[route.Target.ShardId]; ok && bytes.Equal(route.Target.ClusterIncarnation, d.target.ClusterIncarnation) && (len(pin) == 0 || bytes.Equal(pin, d.target.ClusterIncarnation)) {
			return d, nil
		}
		if refresh || (len(pin) > 0 && !bytes.Equal(pin, route.Target.ClusterIncarnation)) {
			route, err = b.router.Refresh(ctx, pos)
			if err != nil {
				return destination{}, err
			}
		}
		if len(pin) > 0 && !bytes.Equal(pin, route.Target.ClusterIncarnation) {
			return destination{}, connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
		}
		d := destination{target: route.Target}
		for _, rep := range route.Replicas {
			if !rep.Learner && rep.ReplicaId == route.LeaderReplicaId {
				d.client, err = b.router.Messages(rep.Store)
				if err != nil {
					return destination{}, err
				}
				break
			}
		}
		if d.client == nil || refresh {
			// A route with a stale or absent hint needs a read barrier to locate
			// this shard's leader. Never probe with an ambiguous release.
			err = b.routeMessage(ctx, topic, route.Target.ClusterIncarnation, func(ctx context.Context, c *routing.MessageClient, target *cluster.ShardTarget) error {
				r, err := c.Inspect(ctx, connect.NewRequest(&cluster.InspectRequest{Target: target, Topic: topic, Group: sub.Group, RoutingRevision: sub.RoutingRevision}))
				if err != nil {
					return err
				}
				if !bytes.Equal(r.Msg.Incarnation, target.ClusterIncarnation) {
					return connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
				}
				d = destination{c, target}
				return nil
			})
			if err != nil {
				return destination{}, err
			}
		}
		cached[d.target.ShardId] = d
		return d, nil
	}
	for _, i := range ids {
		d, err := resolve(i)
		if err != nil {
			if errors.Is(err, routing.ErrCatalogUnavailable) {
				err = connect.NewError(connect.CodeUnavailable, routing.ErrCatalogUnavailable)
			}
			out[i] = AssignmentResult{Err: normalizeError(err)}
			continue
		}
		if len(groups[d.client]) == 0 {
			order = append(order, d.client)
		}
		groups[d.client] = append(groups[d.client], i)
		targets[i] = d.target
	}
	var chunks []assignmentChunk
	for _, client := range order {
		if release {
			chunks = append(chunks, assignmentChunks(groups[client], func(i int) *cluster.ReleaseAssignmentRequest {
				s := p[i].Subscription
				return &cluster.ReleaseAssignmentRequest{Target: targets[i], Topic: assignmentTopic(p[i]), Group: s.Group, Consumer: s.Consumer, Generation: s.Generation, Epoch: *s.ExpectedAssignmentEpoch, RoutingRevision: s.RoutingRevision}
			}, func(items []*cluster.ReleaseAssignmentRequest) *cluster.ReleaseAssignmentsRequest {
				return &cluster.ReleaseAssignmentsRequest{Items: items}
			}, client, nil, out)...)
		} else {
			chunks = append(chunks, assignmentChunks(groups[client], func(i int) *cluster.InspectRequest {
				s := p[i].Subscription
				return &cluster.InspectRequest{Target: targets[i], Topic: assignmentTopic(p[i]), Group: s.Group, RoutingRevision: s.RoutingRevision}
			}, func(items []*cluster.InspectRequest) *cluster.InspectManyRequest {
				return &cluster.InspectManyRequest{Items: items}
			}, client, nil, out)...)
		}
	}
	return chunks
}
