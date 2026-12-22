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
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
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

// AssignmentPosition identifies one independently acknowledged partition. Consumer
// should be a unique process identity within a Group.
type AssignmentPosition struct {
	Keyspace     string
	Subscription Subscription
}

// Subscription scopes delivery to an observed Topic routing revision.
type Subscription struct {
	RoutingRevision uint64
	TopicID         string
	Partition       uint32
	Group           string
	Consumer        string
	// Copy Generation and ClusterIncarnation from Inspect for an administered
	// Group. A stream never acquires a newer generation on reconnect.
	Generation         uint64
	ClusterIncarnation []byte
	// MaxInFlight bounds outstanding ranges (1..16). Zero selects one.
	// The event and byte credits are shared across all ranges.
	MaxInFlight uint32
	// WaitForAssignment lets the initial Receive wait for a competing lease
	// to be released or expire. The caller's context or Close ends the wait.
	WaitForAssignment bool
	// ExpectedAssignmentEpoch optionally fences the opening read against
	// Inspect or a successful frame. Zero is a valid pin. The stream updates
	// a supplied pin for reconnects after it acquires a lease.
	ExpectedAssignmentEpoch *uint64
}

const maxDeliveryRanges = 16

// Delivery contains the exact interval authenticated by AckToken. An empty
// delivery needs no acknowledgment. NextOffset is the durable resume cursor
// and can precede Events[0].Offset when several ranges are in flight.
// Incarnation identifies the cluster that issued the frame. It can be
// supplied to Ack and Nack or saved for a new subscription. Use the
// AssignmentEpoch on a successful frame to release this lease.
type Delivery = cluster.SubscribeResponse

type messagingBackend interface {
	groupReader
	releaseAssignment(context.Context, *messaging.ReleaseAssignmentRequest) error
	openSubscription(context.Context, *SubscriptionStream) (*Delivery, error)
	ack(context.Context, *messaging.AckRequest) (uint64, error)
	nack(context.Context, *messaging.NackRequest) (*ClusterNackResponse, error)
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
	wire       *deliveryStream
	disconnect context.CancelFunc
	reconnect  func()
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
		return nil, publicError(err)
	}
	if s.client.streams.Err() != nil {
		return nil, errors.New("Hitch client is closed")
	}
	ctx, cancel := context.WithCancel(ctx)
	sub.ClusterIncarnation = bytes.Clone(sub.ClusterIncarnation)
	if sub.ExpectedAssignmentEpoch != nil {
		pin := *sub.ExpectedAssignmentEpoch
		sub.ExpectedAssignmentEpoch = &pin
	}
	stream := &SubscriptionStream{ctx: ctx, cancel: cancel, stop: context.AfterFunc(s.client.streams, cancel), space: s, sub: sub, count: count, credit: credit}
	if start != nil {
		initial := *start
		stream.start = &initial
	}
	return stream, nil
}

func (sub Subscription) valid() bool {
	return ValidKeyspace(sub.TopicID) && ValidKeyspace(sub.Group) && ValidKeyspace(sub.Consumer) &&
		len(sub.ClusterIncarnation) <= 64 && (sub.Generation == 0 || len(sub.ClusterIncarnation) != 0)
}

// Close cancels both a live connection and any pending reconnect.
func (s *SubscriptionStream) Close() error {
	s.stop()
	s.cancel()
	return nil
}

type deliveryStream = connect.ServerStreamForClient[Delivery]

// Only the handshake inherits the per-operation deadline. Keep the active
// stream bound to the caller, Close and the lease heartbeat watchdog.
func (s *SubscriptionStream) handshake(attempt context.Context, open func(context.Context) (*deliveryStream, error)) error {
	ctx, cancel := context.WithCancel(s.ctx)
	stop := context.AfterFunc(attempt, cancel)
	wire, err := open(ctx)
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
	s.wire, s.disconnect = wire, cancel
	return nil
}

func streamEnd(w *deliveryStream) error {
	if err := w.Err(); err != nil {
		return err
	}
	return io.EOF
}

func (s *SubscriptionStream) receive() (*Delivery, error) {
	if s.wire == nil {
		budget := s.space.client.operationTimeout
		if s.sub.WaitForAssignment {
			// Allow a complete 30-second lease without reopening the stream.
			// A shorter caller deadline still wins.
			budget = max(budget, 40*time.Second)
		}
		ctx, cancel := context.WithTimeout(s.ctx, budget)
		defer cancel()
		return s.space.client.backend.openSubscription(ctx, s)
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
			_ = s.Close()
			return nil, publicError(err)
		}
		r, err := s.receive()
		if stopped := s.ctx.Err(); stopped != nil {
			s.drop()
			_ = s.Close()
			return nil, publicError(stopped)
		}
		if err == nil {
			if len(r.Incarnation) == 0 {
				// On a Direct stream the authenticated route supplies the pin.
				r.Incarnation = bytes.Clone(s.sub.ClusterIncarnation)
			} else if !bytes.Equal(r.Incarnation, s.sub.ClusterIncarnation) {
				s.drop()
				_ = s.Close()
				return nil, publicError(connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged))
			}
			s.start = nil
			s.sub.WaitForAssignment = false
			if s.sub.ExpectedAssignmentEpoch != nil && !r.OffsetExpired {
				*s.sub.ExpectedAssignmentEpoch = r.AssignmentEpoch
			}
			if r.OffsetExpired {
				s.drop()
				_ = s.Close()
				return r, publicError(connect.NewError(connect.CodeOutOfRange, ErrOffsetExpired))
			}
			return r, nil
		}
		s.drop()
		if !temporaryDelivery(err) {
			_ = s.Close()
			return nil, normalizeError(err)
		}
		if s.reconnect != nil {
			s.reconnect()
		}
		select {
		case <-s.ctx.Done():
			_ = s.Close()
			return nil, publicError(s.ctx.Err())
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
	request := effects
	if effects != nil && effects.Keyspace == "" {
		request = bindApplyRequest(effects, s.Name())
	}
	if err := kv.ValidateAckEffects(s.Name(), request); err != nil {
		return 0, publicError(err)
	}
	return s.ack(ctx, sub, [][]byte{token}, request)
}

func (s *Keyspace) ack(ctx context.Context, sub Subscription, tokens [][]byte, effects *ApplyRequest) (uint64, error) {
	if s == nil || s.client == nil || !sub.valid() {
		return 0, invalidRequest("invalid subscription")
	}
	if len(tokens) == 0 || len(tokens) > maxDeliveryRanges {
		return 0, invalidRequest("expected 1..16 ACK tokens")
	}
	seen := make(map[[32]byte]bool, len(tokens))
	for _, token := range tokens {
		if len(token) != 32 || seen[[32]byte(token)] {
			return 0, invalidRequest("expected distinct 32-byte ACK tokens")
		}
		seen[[32]byte(token)] = true
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	next, err := s.client.backend.ack(ctx, &messaging.AckRequest{
		Topic: s.topic(sub), Group: sub.Group, Consumer: sub.Consumer, Incarnation: sub.ClusterIncarnation,
		Tokens: tokens, Effects: effects,
	})
	return next, normalizeError(err)
}

// ReleaseAssignment conditionally relinquishes the current lease. Stop new
// receives, close streams and join handlers before release. Pin the observed
// incarnation in sub and supply the epoch from a successful frame or Inspect.
// Unacknowledged ranges can be redelivered. Inspect after an uncertain reply.
func (s *Keyspace) ReleaseAssignment(ctx context.Context, sub Subscription, epoch uint64) error {
	if s == nil || s.client == nil || !sub.valid() || len(sub.ClusterIncarnation) == 0 || epoch == 0 {
		return invalidRequest("release requires a subscription, incarnation and positive epoch")
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	return normalizeError(s.client.backend.releaseAssignment(ctx, &messaging.ReleaseAssignmentRequest{
		Topic: s.topic(sub), Group: sub.Group, Consumer: sub.Consumer, Generation: sub.Generation,
		Incarnation: sub.ClusterIncarnation, Epoch: epoch, RoutingRevision: sub.RoutingRevision,
	}))
}

// Nack records a failed head delivery for a protected Group configured with
// max_nacks. Close the old stream and Subscribe again after backoff. Inspect
// any quarantined event before explicitly releasing its pin.
func (s *Keyspace) Nack(ctx context.Context, sub Subscription, token []byte, reason string) (*ClusterNackResponse, error) {
	if s == nil || s.client == nil || !sub.valid() {
		return nil, invalidRequest("invalid subscription")
	}
	if len(token) != 32 || !validReason(reason) {
		return nil, invalidRequest("NACK requires a 32-byte ACK token and a nonblank reason of at most 128 bytes")
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	out, err := s.client.backend.nack(ctx, &messaging.NackRequest{
		Topic: s.topic(sub), Group: sub.Group, Consumer: sub.Consumer, Incarnation: sub.ClusterIncarnation,
		Token: token, Reason: reason,
	})
	return out, normalizeError(err)
}

// Retry only an identical confirmation. A Gateway has already retried Store
// failures, so a Gateway client retries only a lost transport response.
func retryConfirmation(ctx context.Context, call func() error, retryWire bool) error {
	for attempt := 0; ; attempt++ {
		err := call()
		if err == nil || attempt >= 3 || (!retryWire && connect.IsWireError(err)) || !temporaryDelivery(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After((20 * time.Millisecond) << attempt):
		}
	}
}
