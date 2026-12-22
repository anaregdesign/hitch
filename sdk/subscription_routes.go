package sdk

import (
	"bytes"
	"context"
	"sync"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
)

type setBackend interface {
	setRoutes(context.Context, []memberState, bool) ([]*setRoute, error)
}

type setRoute struct {
	direct       *routing.MessageClient
	gateway      *gatewayBackend
	members      []int
	targets      []*cluster.ShardTarget
	limits, used SubscriptionLimits
	commands     chan setCommand
	attached     bool
	cancel       context.CancelFunc
	joined       sync.WaitGroup
}

const openPageMembers = 8192

// A reconnect through a single Gateway keeps previously delivered
// frames charged. The Gateway itself runs the Direct grant scheduler.
func gatewayWindow(r *setRoute, entries []memberState, free SubscriptionLimits) bool {
	if free.MaxInFlight == 0 {
		return false
	}
	for _, i := range r.members {
		m := &entries[i]
		if m.MaxEvents > free.MaxEvents || m.MaxBytes > free.MaxBytes {
			return false
		}
	}
	r.limits = free
	return true
}

func (b *gatewayBackend) setRoutes(_ context.Context, entries []memberState, _ bool) ([]*setRoute, error) {
	r := &setRoute{gateway: b}
	for i, m := range entries {
		if !m.terminal {
			r.members = append(r.members, i)
		}
	}
	if len(r.members) == 0 {
		return nil, nil
	}
	return []*setRoute{r}, nil
}

func (b *directBackend) setRoutes(ctx context.Context, entries []memberState, refresh bool) ([]*setRoute, error) {
	var routes []*setRoute
	byStore := make(map[*routing.MessageClient]*setRoute)
	refreshed := make(map[uint64]bool)
	owners := make(map[uint64]*routing.MessageClient)
	for i, m := range entries {
		if m.terminal {
			continue
		}
		topic := (&Keyspace{name: m.Keyspace}).topic(m.Subscription)
		pos := append(append([]byte(m.Keyspace), 0), TopicAnchor(topic)...)
		route, err := b.router.Lookup(ctx, pos)
		if err != nil {
			return nil, err
		}
		if (refresh && !refreshed[route.Target.ShardId]) || !bytes.Equal(route.Target.ClusterIncarnation, m.Subscription.ClusterIncarnation) {
			route, err = b.router.Refresh(ctx, pos)
			if err != nil {
				return nil, err
			}
			refreshed[route.Target.ShardId] = true
		}
		if !bytes.Equal(route.Target.ClusterIncarnation, m.Subscription.ClusterIncarnation) {
			return nil, connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
		}
		target := route.Target
		client := owners[target.ShardId]
		if client == nil {
			for _, rep := range route.Replicas {
				if !rep.Learner && rep.ReplicaId == route.LeaderReplicaId {
					client, err = b.router.Messages(rep.Store)
					if err != nil {
						return nil, err
					}
					break
				}
			}
			if client == nil {
				// A Catalog leader without a replica of this shard has no
				// leader hint. Resolve once per shard during planning with
				// a read barrier instead of repeatedly opening on a follower.
				err = b.routeMessage(ctx, topic, m.Subscription.ClusterIncarnation, func(ctx context.Context, c *routing.MessageClient, t *cluster.ShardTarget) error {
					res, err := c.Inspect(ctx, connect.NewRequest(&cluster.InspectRequest{Target: t, Topic: topic, Group: m.Subscription.Group}))
					if err != nil {
						return err
					}
					if !bytes.Equal(res.Msg.Incarnation, t.ClusterIncarnation) {
						return connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
					}
					client, target = c, t
					return nil
				})
				if err != nil {
					return nil, err
				}
			}
			owners[target.ShardId] = client
		}
		r := byStore[client]
		if r == nil {
			r = &setRoute{direct: client}
			byStore[client] = r
			routes = append(routes, r)
		}
		r.members = append(r.members, i)
		r.targets = append(r.targets, target)
	}
	return routes, nil
}

type setPipe struct {
	open                        func() error
	send                        func(setCommand) error
	receive                     func() (*cluster.SubscribeManyResponse, error)
	closeRequest, closeResponse func() error
}

func (c setCommand) credit() *cluster.SubscribeManyCredit {
	return &cluster.SubscribeManyCredit{Index: uint32(c.index), FrameId: c.value, Park: c.kind == parkCredit}
}

func (c setCommand) refresh() *cluster.SubscribeManyRefresh {
	return &cluster.SubscribeManyRefresh{Index: uint32(c.index), ExpectedAssignmentEpoch: c.value}
}

func (r *setRoute) pipe(ctx context.Context, entries []memberState) setPipe {
	var parked []uint32
	for j, i := range r.members {
		if entries[i].parked || entries[i].held != 0 {
			parked = append(parked, uint32(j))
		}
	}
	if r.gateway != nil {
		open := &messaging.SubscribeManyOpen{MaxEvents: r.limits.MaxEvents, MaxBytes: r.limits.MaxBytes, MaxInFlight: r.limits.MaxInFlight, InitiallyParked: parked}
		for _, i := range r.members {
			m := entries[i]
			sub := m.Subscription
			open.Subscriptions = append(open.Subscriptions, &messaging.SubscribeRequest{
				Topic: (&Keyspace{name: m.Keyspace}).topic(sub), Group: sub.Group, Consumer: sub.Consumer, Generation: sub.Generation, RoutingRevision: sub.RoutingRevision, Incarnation: sub.ClusterIncarnation,
				WaitForAssignment: sub.WaitForAssignment, ExpectedAssignmentEpoch: sub.ExpectedAssignmentEpoch, MaxInFlight: 1, MaxEvents: m.MaxEvents, MaxBytes: m.MaxBytes})
		}
		wire := r.gateway.sets.SubscribeMany(ctx)
		return setPipe{func() error {
			return pages(len(open.Subscriptions), parked, func(lo, hi int, local []uint32, more bool) error {
				page := &messaging.SubscribeManyOpen{Subscriptions: open.Subscriptions[lo:hi], MaxEvents: open.MaxEvents, MaxBytes: open.MaxBytes, MaxInFlight: open.MaxInFlight, InitiallyParked: local, More: more}
				return wire.Send(&messaging.SubscribeManyRequest{Command: &messaging.SubscribeManyRequest_Open{Open: page}})
			})
		}, func(c setCommand) error {
			req := &messaging.SubscribeManyRequest{}
			switch c.kind {
			case resumeMember:
				req.Command = &messaging.SubscribeManyRequest_Resume{Resume: uint32(c.index)}
			case refreshMember:
				req.Command = &messaging.SubscribeManyRequest_Refresh{Refresh: c.refresh()}
			default:
				req.Command = &messaging.SubscribeManyRequest_Credit{Credit: c.credit()}
			}
			return wire.Send(req)
		}, wire.Receive, wire.CloseRequest, wire.CloseResponse}
	}
	open := &cluster.SubscribeManyOpen{MaxEvents: r.limits.MaxEvents, MaxBytes: r.limits.MaxBytes, MaxInFlight: r.limits.MaxInFlight, InitiallyParked: parked}
	for j, i := range r.members {
		m := entries[i]
		sub := m.Subscription
		open.Subscriptions = append(open.Subscriptions, &cluster.SubscribeRequest{
			Target: r.targets[j], Topic: (&Keyspace{name: m.Keyspace}).topic(sub), Group: sub.Group, Consumer: sub.Consumer, Generation: sub.Generation, RoutingRevision: sub.RoutingRevision,
			WaitForAssignment: sub.WaitForAssignment, ExpectedAssignmentEpoch: sub.ExpectedAssignmentEpoch, MaxInFlight: 1, MaxEvents: m.MaxEvents, MaxBytes: m.MaxBytes})
	}
	wire := r.direct.SubscribeMany(ctx)
	return setPipe{func() error {
		return pages(len(open.Subscriptions), parked, func(lo, hi int, local []uint32, more bool) error {
			page := &cluster.SubscribeManyOpen{Subscriptions: open.Subscriptions[lo:hi], MaxEvents: open.MaxEvents, MaxBytes: open.MaxBytes, MaxInFlight: open.MaxInFlight, InitiallyParked: local, More: more}
			return wire.Send(&cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Open{Open: page}})
		})
	}, func(c setCommand) error {
		req := &cluster.SubscribeManyRequest{}
		switch c.kind {
		case grantMember:
			req.Command = &cluster.SubscribeManyRequest_Grant{Grant: &cluster.SubscribeManyGrant{Index: uint32(c.index), NoticeId: c.value}}
		case resumeMember:
			req.Command = &cluster.SubscribeManyRequest_Resume{Resume: uint32(c.index)}
		case refreshMember:
			req.Command = &cluster.SubscribeManyRequest_Refresh{Refresh: c.refresh()}
		default:
			req.Command = &cluster.SubscribeManyRequest_Credit{Credit: c.credit()}
		}
		return wire.Send(req)
	}, wire.Receive, wire.CloseRequest, wire.CloseResponse}
}

// Parked indexes are sorted by construction. Open remains staged until
// the last page, including when membership is an exact page multiple.
func pages(n int, parked []uint32, send func(int, int, []uint32, bool) error) error {
	for lo := 0; lo < n; lo += openPageMembers {
		hi := min(lo+openPageMembers, n)
		var local []uint32
		for len(parked) > 0 && parked[0] < uint32(hi) {
			local = append(local, parked[0]-uint32(lo))
			parked = parked[1:]
		}
		if err := send(lo, hi, local, hi < n); err != nil {
			return err
		}
	}
	return nil
}
