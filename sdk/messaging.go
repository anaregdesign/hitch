package sdk

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

var ErrOffsetExpired = errors.New("requested Topic offset is no longer retained")

func publishRequest(operationID []byte, p *pb.Publication) *pb.ApplyRequest {
	return &pb.ApplyRequest{OperationId: operationID, Publications: []*pb.Publication{p}, Mutations: []*pb.Mutation{{Key: p.GetKey(), Operation: &pb.Mutation_PublishOnly{PublishOnly: &pb.PublishOnly{}}}}}
}

// PreparePublish fixes the complete request before its first dispatch.
// Persist the returned request for LookupApply after an uncertain reply.
func (s *Keyspace) PreparePublish(ctx context.Context, publication *pb.Publication) (*pb.ApplyRequest, error) {
	return s.PrepareApply(ctx, publishRequest(nil, publication))
}

// Publish records one durable obligation without modifying a public record.
// Use the operation ID returned by PreparePublish. Include Publications in
// Apply instead when a business change must share the same decision.
func (s *Keyspace) Publish(ctx context.Context, operationID []byte, publication *pb.Publication) (*pb.ApplyResponse, error) {
	if len(operationID) == 0 || publication == nil {
		return nil, invalidRequest("Publish requires a prepared operation ID and publication")
	}
	return s.Apply(ctx, publishRequest(operationID, publication))
}

// Subscription identifies one independently acknowledged partition. Consumer
// should be a unique process identity within a Group.
type Subscription struct {
	TopicID   string
	Partition uint32
	Group     string
	Consumer  string
}

// Delivery contains the exact interval authenticated by AckToken. An empty
// delivery needs no acknowledgment. NextOffset is the durable resume cursor.
type Delivery struct {
	Events       []*cluster.TopicEvent
	AckToken     []byte
	NextOffset   uint64
	OldestOffset uint64
	// EndOffset minus NextOffset is this Group's lag at the poll.
	EndOffset        uint64
	OutstandingBytes uint32
}

func (s *Keyspace) messageRPC(ctx context.Context, sub Subscription, invoke func(context.Context, clusterv1connect.MessagingServiceClient, *cluster.ShardTarget, *cluster.TopicPartition) error) error {
	if s == nil || s.client == nil || sub.TopicID == "" || len(sub.TopicID) > 64 || sub.Group == "" || sub.Consumer == "" {
		return invalidRequest("invalid subscription")
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	t := &cluster.TopicPartition{Keyspace: s.name, TopicId: sub.TopicID, Partition: sub.Partition}
	pos := append(append([]byte(s.name), 0), contract.TopicAnchor(t)...)
	var last error
	lookup := s.client.router.Lookup
	for range 2 {
		route, err := lookup(ctx, pos)
		if err != nil {
			return err
		}
		lookup = s.client.router.Refresh
		for pass := range 2 {
			for _, rep := range route.Replicas {
				if rep.Learner || (rep.ReplicaId == route.LeaderReplicaId) != (pass == 0) {
					continue
				}
				c, err := s.client.router.Messages(rep.Store)
				if err != nil {
					return err
				}
				last = invoke(ctx, c, route.Target, t)
				if last == nil {
					return nil
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if connect.CodeOf(last) != connect.CodeFailedPrecondition && connect.CodeOf(last) != connect.CodeUnavailable {
					return last
				}
			}
		}
	}
	if last == nil {
		return errors.New("no Topic partition owner")
	}
	return last
}

// Subscribe pulls one bounded range. Use start only to initialize a Group.
// ErrOffsetExpired includes a delivery with the retained lower bound.
func (s *Keyspace) Subscribe(ctx context.Context, sub Subscription, start *uint64, count, credit uint32) (*Delivery, error) {
	var d *Delivery
	err := s.messageRPC(ctx, sub, func(ctx context.Context, c clusterv1connect.MessagingServiceClient, target *cluster.ShardTarget, t *cluster.TopicPartition) error {
		res, err := c.Subscribe(ctx, connect.NewRequest(&cluster.SubscribeRequest{Target: target, Topic: t, Group: sub.Group, Consumer: sub.Consumer, StartOffset: start, MaxEvents: count, MaxBytes: credit}))
		if err != nil {
			return err
		}
		r := res.Msg
		d = &Delivery{Events: r.Events, AckToken: r.AckToken, NextOffset: r.NextOffset, OldestOffset: r.OldestOffset, EndOffset: r.EndOffset, OutstandingBytes: r.OutstandingBytes}
		if r.OffsetExpired {
			return ErrOffsetExpired
		}
		return nil
	})
	return d, err
}

// Ack confirms a whole delivered range after its effects are durable.
func (s *Keyspace) Ack(ctx context.Context, sub Subscription, token []byte) (uint64, error) {
	var next uint64
	err := s.messageRPC(ctx, sub, func(ctx context.Context, c clusterv1connect.MessagingServiceClient, target *cluster.ShardTarget, t *cluster.TopicPartition) error {
		res, err := c.Ack(ctx, connect.NewRequest(&cluster.AckRequest{Target: target, Topic: t, Group: sub.Group, Consumer: sub.Consumer, AckToken: token}))
		if err == nil {
			next = res.Msg.NextOffset
		}
		return err
	})
	return next, err
}
