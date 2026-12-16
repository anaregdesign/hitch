package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
	"google.golang.org/protobuf/proto"
)

var ErrOffsetExpired = errors.New("requested Topic offset is no longer retained")

func publishRequest(operationID []byte, p *Publication) *ApplyRequest {
	return &ApplyRequest{OperationId: operationID, Publications: []*Publication{p}, Mutations: []*Mutation{{Key: p.GetKey(), Operation: &Mutation_PublishOnly{PublishOnly: &PublishOnly{}}}}}
}

// PreparePublish fixes the complete request before its first dispatch.
// Persist the returned request for LookupApply after an uncertain reply.
func (s *Keyspace) PreparePublish(ctx context.Context, publication *Publication) (*ApplyRequest, error) {
	return s.PrepareApply(ctx, publishRequest(nil, publication))
}

// Publish records one durable obligation without modifying a public record.
// Use the operation ID returned by PreparePublish. Include Publications in
// Apply instead when a business change must share the same decision.
func (s *Keyspace) Publish(ctx context.Context, operationID []byte, publication *Publication) (*ApplyResponse, error) {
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
	// Copy Generation and ClusterIncarnation from Inspect for an administered
	// Group. A stream never acquires a newer generation on reconnect.
	Generation         uint64
	ClusterIncarnation []byte
	// MaxInFlight bounds outstanding ranges (1..16). Zero selects one.
	// The event and byte credits are shared across all ranges.
	MaxInFlight uint32
}

const maxDeliveryRanges = 16

// Delivery contains the exact interval authenticated by AckToken. An empty
// delivery needs no acknowledgment. NextOffset is the durable resume cursor
// and can precede Events[0].Offset when several ranges are in flight.
type Delivery struct {
	Events       []*ClusterTopicEvent
	AckToken     []byte
	NextOffset   uint64
	OldestOffset uint64
	// EndOffset minus NextOffset is this Group's lag at this frame.
	EndOffset        uint64
	OutstandingBytes uint32
}

type messageClient struct {
	router  *routing.Router
	timeout time.Duration
}

func (s *Keyspace) messages() messageClient {
	if s == nil || s.client == nil {
		return messageClient{}
	}
	return messageClient{s.client.router, s.client.operationTimeout}
}

// TopicAnchor returns the routing key for a Topic partition. Use it to
// co-locate an AckWithEffects mutation with that partition.
func TopicAnchor(topic *ClusterTopicPartition) []byte {
	return contract.TopicAnchor(topic)
}

func (s *Keyspace) topic(sub Subscription) *ClusterTopicPartition {
	if s == nil {
		return nil
	}
	return &ClusterTopicPartition{Keyspace: s.name, TopicId: sub.TopicID, Partition: sub.Partition}
}

type messageCall func(context.Context, clusterv1connect.MessagingServiceClient, *ClusterShardTarget) error

func (m messageClient) call(ctx context.Context, topic *ClusterTopicPartition, group string, incarnation []byte, invoke messageCall) error {
	if m.router == nil || !ValidKeyspace(topic.GetKeyspace()) || !ValidKeyspace(topic.GetTopicId()) ||
		topic.Partition >= 256 || !ValidKeyspace(group) || len(incarnation) > 64 {
		return invalidRequest("invalid Topic partition or Group")
	}
	ctx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	pos := append(append([]byte(topic.Keyspace), 0), TopicAnchor(topic)...)
	var last error
	lookup := m.router.Lookup
	for range 2 {
		route, err := lookup(ctx, pos)
		if err != nil {
			return err
		}
		lookup = m.router.Refresh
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
				c, err := m.router.Messages(rep.Store)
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
				if connect.CodeOf(last) == connect.CodeOutOfRange {
					return errors.Join(ErrOffsetExpired, last)
				}
				if connect.CodeOf(last) != connect.CodeUnavailable && !routing.IsMessageRedirect(last) {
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

// SubscriptionStream delivers one Group's durable position. Receive has a
// single reader. Call Close to interrupt a blocked Receive and release it.
type SubscriptionStream struct {
	ctx           context.Context
	cancel        context.CancelFunc
	stop          func() bool
	space         *Keyspace
	sub           Subscription
	start         *uint64
	count, credit uint32
	// Only the reader accesses the current wire stream.
	wire       *connect.ServerStreamForClient[cluster.SubscribeResponse]
	disconnect context.CancelFunc
}

// Subscribe creates a lazy subscription. Receive opens the RPC, preferring
// the leader. Only the initial open can request a start position. An empty
// readiness frame or heartbeat needs no Ack.
func (s *Keyspace) Subscribe(ctx context.Context, sub Subscription, start *uint64, count, credit uint32) (*SubscriptionStream, error) {
	if s == nil || s.client == nil || s.client.streams == nil || !sub.valid() ||
		count == 0 || count > 128 || credit == 0 || credit > 4<<20 || sub.MaxInFlight > maxDeliveryRanges {
		return nil, invalidRequest("invalid subscription or credit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.client.streams.Err() != nil {
		return nil, errors.New("Hitch client is closed")
	}
	ctx, cancel := context.WithCancel(ctx)
	sub.ClusterIncarnation = bytes.Clone(sub.ClusterIncarnation)
	stream := &SubscriptionStream{ctx: ctx, cancel: cancel, stop: context.AfterFunc(s.client.streams, cancel), space: s, sub: sub, count: count, credit: credit}
	if start != nil {
		initial := *start
		stream.start = &initial
	}
	return stream, nil
}

func (sub Subscription) valid() bool {
	return ValidKeyspace(sub.TopicID) && sub.Partition < 256 && ValidKeyspace(sub.Group) && ValidKeyspace(sub.Consumer) &&
		len(sub.ClusterIncarnation) <= 64 && (sub.Generation == 0 || len(sub.ClusterIncarnation) != 0)
}

// Close cancels both a live connection and any pending reconnect.
func (s *SubscriptionStream) Close() error {
	s.stop()
	s.cancel()
	return nil
}

// Keep the operation deadline for lookup and handshake only. A successful
// connection must survive the return from the routing call.
func (s *SubscriptionStream) open() (*cluster.SubscribeResponse, error) {
	var first *cluster.SubscribeResponse
	t := s.space.topic(s.sub)
	err := s.space.messages().call(s.ctx, t, s.sub.Group, s.sub.ClusterIncarnation, func(attempt context.Context, c clusterv1connect.MessagingServiceClient, target *ClusterShardTarget) error {
		if len(s.sub.ClusterIncarnation) == 0 {
			s.sub.ClusterIncarnation = bytes.Clone(target.ClusterIncarnation)
		}
		ctx, cancel := context.WithCancel(s.ctx)
		stop := context.AfterFunc(attempt, cancel)
		wire, err := c.Subscribe(ctx, connect.NewRequest(&cluster.SubscribeRequest{
			Target: target, Topic: t, Group: s.sub.Group, Consumer: s.sub.Consumer, Generation: s.sub.Generation,
			StartOffset: s.start, MaxEvents: s.count, MaxBytes: s.credit, MaxInFlight: s.sub.MaxInFlight,
		}))
		if err == nil && !wire.Receive() {
			err = streamEnd(wire)
		}
		if !stop() {
			err = attempt.Err()
		}
		if err != nil {
			cancel()
			if wire != nil {
				_ = wire.Close()
			}
			return err
		}
		first = wire.Msg()
		s.wire, s.disconnect = wire, cancel
		return nil
	})
	return first, err
}

func streamEnd(w *connect.ServerStreamForClient[cluster.SubscribeResponse]) error {
	if err := w.Err(); err != nil {
		return err
	}
	return io.EOF
}

func (s *SubscriptionStream) receive() (*cluster.SubscribeResponse, error) {
	if s.wire == nil {
		return s.open()
	}
	// Allow two missed lease heartbeats, including a full in-flight batch.
	// Arm only while the application is receiving, never during its handler.
	timer := time.AfterFunc(40*time.Second, s.disconnect)
	ok := s.wire.Receive()
	if !timer.Stop() {
		return nil, context.DeadlineExceeded
	}
	if !ok {
		return nil, streamEnd(s.wire)
	}
	return s.wire.Msg(), nil
}

func (s *SubscriptionStream) drop() {
	if s.wire != nil {
		s.disconnect()
		_ = s.wire.Close()
		s.wire = nil
	}
}

func temporaryDelivery(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeUnavailable, connect.CodeDeadlineExceeded:
		return true
	case connect.CodeFailedPrecondition:
		return routing.IsMessageRedirect(err)
	}
	// Preserve terminal application statuses even if the message describes
	// a reset. Only locally synthesized errors can be transport failures.
	if connect.IsWireError(err) || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, routing.ErrCatalogUnavailable) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, net.ErrClosed) {
		return true
	}
	// A TCP reset during a frame can be wrapped as Internal or Unknown,
	// depending on whether the header or body read failed.
	var op *net.OpError
	if errors.As(err, &op) && (op.Op == "read" || op.Op == "write") {
		return true
	}
	// net/http's HTTP/2 stream error type is private. Connect preserves
	// the peer reset as the cause, distinct from malformed frame errors.
	var rpc *connect.Error
	if errors.As(err, &rpc) && rpc.Unwrap() != nil {
		cause := rpc.Unwrap().Error()
		return strings.HasPrefix(cause, "stream error: stream ID ") &&
			(strings.HasSuffix(cause, "; INTERNAL_ERROR; received from peer") || strings.HasSuffix(cause, "; CANCEL; received from peer"))
	}
	return false
}

// Receive returns a single frame. After a transient transport or leader
// failure it resumes from Hitch's durable Group cursor. An unacknowledged
// delivery may repeat. A fenced owner or expired position ends the stream;
// on ErrOffsetExpired the returned delivery describes the missing interval.
func (s *SubscriptionStream) Receive() (*Delivery, error) {
	backoff := 50 * time.Millisecond
	for {
		if err := s.ctx.Err(); err != nil {
			s.drop()
			return nil, err
		}
		r, err := s.receive()
		if stopped := s.ctx.Err(); stopped != nil {
			s.drop()
			return nil, stopped
		}
		if err == nil {
			s.start = nil
			d := &Delivery{Events: r.Events, AckToken: r.AckToken, NextOffset: r.NextOffset, OldestOffset: r.OldestOffset, EndOffset: r.EndOffset, OutstandingBytes: r.OutstandingBytes}
			if r.OffsetExpired {
				s.drop()
				_ = s.Close()
				return d, ErrOffsetExpired
			}
			return d, nil
		}
		s.drop()
		if !temporaryDelivery(err) {
			_ = s.Close()
			return nil, err
		}
		select {
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		case <-time.After(backoff/2 + rand.N(backoff/2)):
		}
		backoff = min(backoff*2, 2*time.Second)
	}
}

// Ack confirms a whole delivered range after its effects are durable.
// It uses the same operation as AckCompleted with a single token.
func (s *Keyspace) Ack(ctx context.Context, sub Subscription, token []byte) (uint64, error) {
	return s.AckCompleted(ctx, sub, [][]byte{token})
}

// AckCompleted atomically confirms 1..16 distinct, durably processed ranges.
// The returned cursor advances only over a contiguous completed prefix.
// Retrying the last successful request in the same order is idempotent
// within the assignment.
func (s *Keyspace) AckCompleted(ctx context.Context, sub Subscription, tokens [][]byte) (uint64, error) {
	return s.ack(ctx, sub, tokens, nil)
}

// AckWithEffects atomically confirms the first outstanding range and applies
// a nonempty KV mutation batch on the Topic's shard. Omit the operation ID
// and publications. After an uncertain outcome retry only the same token
// and effects, or inspect both the Group and application state.
func (s *Keyspace) AckWithEffects(ctx context.Context, sub Subscription, token []byte, effects *ApplyRequest) (uint64, error) {
	if err := kv.ValidateAckEffects(s.Name(), effects); err != nil {
		return 0, publicError(err)
	}
	request := proto.CloneOf(effects)
	request.Keyspace = s.name
	return s.ack(ctx, sub, [][]byte{token}, request)
}

func (s *Keyspace) ack(ctx context.Context, sub Subscription, tokens [][]byte, effects *ApplyRequest) (uint64, error) {
	if s == nil || s.client == nil || len(tokens) == 0 || len(tokens) > maxDeliveryRanges {
		return 0, invalidRequest("expected 1..16 ACK tokens")
	}
	seen := make(map[[32]byte]bool, len(tokens))
	for _, token := range tokens {
		if len(token) != 32 || seen[[32]byte(token)] {
			return 0, invalidRequest("expected distinct 32-byte ACK tokens")
		}
		seen[[32]byte(token)] = true
	}
	t := s.topic(sub)
	var next uint64
	err := s.confirm(ctx, sub, t, func(ctx context.Context, c clusterv1connect.MessagingServiceClient, target *ClusterShardTarget) error {
		res, err := c.Ack(ctx, connect.NewRequest(&cluster.AckRequest{
			Target: target, Topic: t, Group: sub.Group, Consumer: sub.Consumer,
			AckToken: tokens[0], AdditionalTokens: tokens[1:], Effects: effects,
		}))
		if err == nil {
			next = res.Msg.NextOffset
		}
		return err
	})
	return next, err
}

// Nack records a failed head delivery for a protected Group configured with
// max_nacks. Close the old stream and Subscribe again after backoff. Inspect
// any quarantined event before explicitly releasing its pin.
func (s *Keyspace) Nack(ctx context.Context, sub Subscription, token []byte, reason string) (*ClusterNackResponse, error) {
	if len(token) != 32 || !validReason(reason) {
		return nil, invalidRequest("NACK requires a 32-byte ACK token and a nonblank reason of at most 128 bytes")
	}
	t := s.topic(sub)
	var out *ClusterNackResponse
	err := s.confirm(ctx, sub, t, func(ctx context.Context, c clusterv1connect.MessagingServiceClient, target *ClusterShardTarget) error {
		res, err := c.Nack(ctx, connect.NewRequest(&cluster.NackRequest{
			Target: target, Topic: t, Group: sub.Group, Consumer: sub.Consumer,
			AckToken: token, Reason: reason,
		}))
		if err == nil {
			out = res.Msg
		}
		return err
	})
	return out, err
}

func (s *Keyspace) confirm(ctx context.Context, sub Subscription, topic *ClusterTopicPartition, invoke messageCall) error {
	if s == nil || s.client == nil || !sub.valid() {
		return invalidRequest("invalid subscription")
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	for attempt := 0; ; attempt++ {
		err := s.messages().call(ctx, topic, sub.Group, sub.ClusterIncarnation, func(ctx context.Context, c clusterv1connect.MessagingServiceClient, target *ClusterShardTarget) error {
			if len(sub.ClusterIncarnation) == 0 {
				sub.ClusterIncarnation = target.ClusterIncarnation
			}
			return invoke(ctx, c, target)
		})
		if err == nil || attempt >= 3 || !temporaryDelivery(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After((20 * time.Millisecond) << attempt):
		}
	}
}
