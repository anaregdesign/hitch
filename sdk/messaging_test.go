package sdk_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

type topicService struct {
	clusterv1connect.UnimplementedMessagingServiceHandler
}

func (topicService) Subscribe(_ context.Context, req *connect.Request[cluster.SubscribeRequest], stream *connect.ServerStream[cluster.SubscribeResponse]) error {
	if req.Msg.Topic.Keyspace != "shop" || req.Msg.Group != "jobs" || req.Msg.Consumer != "worker" || req.Msg.Topic.TopicId != "jobs" || req.Msg.Target.ShardId != 2 {
		return errors.New("bad subscription scope")
	}
	if req.Msg.StartOffset != nil && req.Msg.GetStartOffset() == 0 {
		return stream.Send(&cluster.SubscribeResponse{OldestOffset: 1, EndOffset: 2, OffsetExpired: true})
	}
	return stream.Send(&cluster.SubscribeResponse{OldestOffset: 1, NextOffset: 1, EndOffset: 2, Events: []*cluster.TopicEvent{{Offset: 1}}, AckToken: bytes.Repeat([]byte{1}, 32)})
}
func (topicService) Ack(_ context.Context, req *connect.Request[cluster.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	if !bytes.Equal(req.Msg.AckToken, bytes.Repeat([]byte{1}, 32)) {
		return nil, errors.New("bad token")
	}
	return connect.NewResponse(&cluster.AckResponse{NextOffset: 2}), nil
}

func TestMessagingDirectPublishAndSubscribe(t *testing.T) {
	p := newTestPKI(t)
	var calls atomic.Uint64
	store := &testStore{apply: func(req *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
		calls.Add(1)
		r := req.Request
		if len(r.Mutations) != 1 || len(r.Publications) != 1 || r.Mutations[0].GetPublishOnly() == nil || r.Keyspace != "shop" || !bytes.Equal(r.OperationId, req.Transaction.OperationId) {
			t.Error("missing source identity")
		}
		return &cluster.ApplyResponse{Result: &cluster.ApplyResponse_Response{Response: &kv.ApplyResponse{Result: &kv.ApplyResponse_Applied{Applied: &kv.Applied{}}}}}, nil
	}}
	mux := http.NewServeMux()
	mux.Handle("/", store.handler())
	mux.Handle(clusterv1connect.NewMessagingServiceHandler(topicService{}))
	seed := p.seed(t, 1, mux)
	store.route.Store(testShard(seed))
	handle, err := p.client(t, nil, seed).Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	pub := &kv.Publication{TopicId: "jobs", Key: []byte("k"), Payload: []byte("work")}
	op, err := handle.PreparePublish(t.Context(), pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Publish(t.Context(), op.OperationId, pub); err != nil {
		t.Fatal(err)
	}
	pub.Payload = []byte("different")
	if _, err := handle.Publish(t.Context(), op.OperationId, pub); err == nil || calls.Load() != 1 {
		t.Fatal("prepared ID accepted altered payload")
	}
	sub := sdk.Subscription{TopicID: "jobs", Group: "jobs", Consumer: "worker"}
	start := uint64(0)
	expired, err := handle.Subscribe(t.Context(), sub, &start, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer expired.Close()
	if d, err := expired.Receive(); !errors.Is(err, sdk.ErrOffsetExpired) || d.OldestOffset != 1 {
		t.Fatalf("expiry: %v", err)
	}
	stream, err := handle.Subscribe(t.Context(), sub, nil, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	d, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := handle.Ack(t.Context(), sub, d.AckToken); err != nil || n != 2 {
		t.Fatalf("Ack %d %v", n, err)
	}
}

type pipelinedTopic struct {
	clusterv1connect.UnimplementedMessagingServiceHandler
	acks atomic.Int32
}

func (s *pipelinedTopic) Subscribe(ctx context.Context, req *connect.Request[cluster.SubscribeRequest], stream *connect.ServerStream[cluster.SubscribeResponse]) error {
	if req.Msg.MaxInFlight != 3 || req.Msg.MaxEvents != 7 || req.Msg.MaxBytes != 2048 {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("window limits changed"))
	}
	for offset := uint64(10); offset <= 12; offset++ {
		if err := stream.Send(&cluster.SubscribeResponse{
			Events: []*cluster.TopicEvent{{Offset: offset}}, NextOffset: 10, EndOffset: 13,
			AckToken: bytes.Repeat([]byte{byte(offset)}, 32),
		}); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s *pipelinedTopic) Ack(_ context.Context, req *connect.Request[cluster.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	r := req.Msg
	attempt := s.acks.Add(1)
	if attempt <= 2 && bytes.Equal(r.AckToken, bytes.Repeat([]byte{12}, 32)) &&
		len(r.AdditionalTokens) == 1 && bytes.Equal(r.AdditionalTokens[0], bytes.Repeat([]byte{10}, 32)) {
		if attempt == 1 {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("lost ACK reply"))
		}
		return connect.NewResponse(&cluster.AckResponse{NextOffset: 11}), nil
	}
	if attempt == 3 && bytes.Equal(r.AckToken, bytes.Repeat([]byte{11}, 32)) && len(r.AdditionalTokens) == 0 {
		return connect.NewResponse(&cluster.AckResponse{NextOffset: 13}), nil
	}
	return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unexpected ACK vector or order"))
}

func TestSubscriptionPipelinesAndRetriesOneAtomicAck(t *testing.T) {
	p := newTestPKI(t)
	source, topic := &testStore{}, &pipelinedTopic{}
	mux := http.NewServeMux()
	mux.Handle("/", source.handler())
	mux.Handle(clusterv1connect.NewMessagingServiceHandler(topic))
	seed := p.seed(t, 1, mux)
	source.route.Store(testShard(seed))
	space, err := p.client(t, nil, seed).Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sub := sdk.Subscription{TopicID: "orders", Group: "jobs", Consumer: "one", MaxInFlight: 17}
	if _, err := space.Subscribe(ctx, sub, nil, 7, 2048); err == nil {
		t.Fatal("accepted too many outstanding ranges")
	}
	sub.MaxInFlight = 3
	stream, err := space.Subscribe(ctx, sub, nil, 7, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var tokens [][]byte
	for offset := uint64(10); offset <= 12; offset++ {
		d, err := stream.Receive()
		if err != nil || d.NextOffset != 10 || len(d.Events) != 1 || d.Events[0].Offset != offset {
			t.Fatalf("frame %d: %+v %v", offset, d, err)
		}
		tokens = append(tokens, d.AckToken)
	}
	for _, bad := range [][][]byte{nil, {tokens[0], nil}, {tokens[0], tokens[0]}, make([][]byte, 17)} {
		if _, err := space.AckCompleted(ctx, sub, bad); err == nil || topic.acks.Load() != 0 {
			t.Fatalf("invalid tokens dispatched: %v, %v", bad, err)
		}
	}
	if next, err := space.AckCompleted(ctx, sub, [][]byte{tokens[2], tokens[0]}); err != nil || next != 11 || topic.acks.Load() != 2 {
		t.Fatalf("ACK retry: next=%d attempts=%d err=%v", next, topic.acks.Load(), err)
	}
	if next, err := space.Ack(ctx, sub, tokens[1]); err != nil || next != 13 || topic.acks.Load() != 3 {
		t.Fatalf("closed gap: next=%d err=%v", next, err)
	}
}

type reconnectTopic struct {
	clusterv1connect.UnimplementedMessagingServiceHandler
	calls atomic.Int32
	acked atomic.Bool
}

func (s *reconnectTopic) Subscribe(ctx context.Context, in *connect.Request[cluster.SubscribeRequest], out *connect.ServerStream[cluster.SubscribeResponse]) error {
	n := s.calls.Add(1)
	if (n == 1) != (in.Msg.StartOffset != nil) {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("reused initial offset"))
	}
	if n == 1 {
		return out.Send(&cluster.SubscribeResponse{})
	}
	if s.acked.Load() {
		if err := out.Send(&cluster.SubscribeResponse{NextOffset: 1, EndOffset: 1}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
	if err := out.Send(&cluster.SubscribeResponse{Events: []*cluster.TopicEvent{{EventId: []byte("event")}}, EndOffset: 1, AckToken: bytes.Repeat([]byte{7}, 32)}); err != nil {
		return err
	}
	return connect.NewError(connect.CodeUnavailable, errors.New("leader stepped down"))
}
func (s *reconnectTopic) Ack(_ context.Context, r *connect.Request[cluster.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	if !bytes.Equal(r.Msg.AckToken, bytes.Repeat([]byte{7}, 32)) {
		return nil, connect.NewError(connect.CodeAborted, errors.New("wrong token"))
	}
	if !s.acked.Swap(true) {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("ACK reply lost"))
	}
	return connect.NewResponse(&cluster.AckResponse{NextOffset: 1}), nil
}

func TestSubscriptionResumesDurablePrefixAndInterruptsIdleReceive(t *testing.T) {
	p := newTestPKI(t)
	source, topic := &testStore{}, &reconnectTopic{}
	mux := http.NewServeMux()
	mux.Handle("/", source.handler())
	mux.Handle(clusterv1connect.NewMessagingServiceHandler(topic))
	seed := p.seed(t, 1, mux)
	source.route.Store(testShard(seed))
	c := p.client(t, nil, seed)
	space, err := c.Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	sub := sdk.Subscription{TopicID: "orders", Group: "jobs", Consumer: "one"}
	start := uint64(0)
	stream, err := space.Subscribe(ctx, sub, &start, 32, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	read := func(next uint64, count int) *sdk.Delivery {
		t.Helper()
		d, e := stream.Receive()
		if e != nil || d.NextOffset != next || len(d.Events) != count {
			t.Fatalf("delivery: %v %v", d, e)
		}
		return d
	}
	read(0, 0)
	a, b := read(0, 1), read(0, 1)
	if !bytes.Equal(a.AckToken, b.AckToken) || !bytes.Equal(a.Events[0].EventId, b.Events[0].EventId) {
		t.Fatal("changed range")
	}
	if n, e := space.Ack(ctx, sub, b.AckToken); e != nil || n != 1 {
		t.Fatalf("ACK: %d %v", n, e)
	}
	read(1, 0)
	done := make(chan error, 1)
	go func() { _, e := stream.Receive(); done <- e }()
	c.Close()
	select {
	case e := <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel Receive")
	}
}

type resetTopic struct {
	clusterv1connect.UnimplementedMessagingServiceHandler
	calls atomic.Int32
}

func (s *resetTopic) Subscribe(_ context.Context, in *connect.Request[cluster.SubscribeRequest], out *connect.ServerStream[cluster.SubscribeResponse]) error {
	switch s.calls.Add(1) {
	case 1:
		if err := out.Send(&cluster.SubscribeResponse{}); err != nil {
			return err
		}
		// Abort an established HTTP/2 stream without an end-of-stream envelope.
		panic(http.ErrAbortHandler)
	case 2:
		if in.Msg.StartOffset != nil {
			return connect.NewError(connect.CodeInvalidArgument, errors.New("reused initial position"))
		}
		return connect.NewError(connect.CodeInternal, errors.New("permanent application failure"))
	default:
		return connect.NewError(connect.CodeInvalidArgument, errors.New("retried permanent failure"))
	}
}

func TestSubscriptionRetriesPeerResetButNotApplicationError(t *testing.T) {
	p := newTestPKI(t)
	source, topic := &testStore{}, &resetTopic{}
	mux := http.NewServeMux()
	mux.Handle("/", source.handler())
	mux.Handle(clusterv1connect.NewMessagingServiceHandler(topic))
	seed := p.seed(t, 1, mux)
	source.route.Store(testShard(seed))
	space, err := p.client(t, nil, seed).Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := uint64(0)
	stream, err := space.Subscribe(ctx, sdk.Subscription{TopicID: "orders", Group: "jobs", Consumer: "one"}, &start, 32, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err := stream.Receive(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Receive(); !connect.IsWireError(err) || connect.CodeOf(err) != connect.CodeInternal || topic.calls.Load() != 2 {
		t.Fatalf("after reset: calls=%d err=%v", topic.calls.Load(), err)
	}
}

type handoffTopic struct {
	clusterv1connect.UnimplementedMessagingServiceHandler
	opens    atomic.Int32
	releases atomic.Int32
}

func (s *handoffTopic) Subscribe(_ context.Context, req *connect.Request[cluster.SubscribeRequest], stream *connect.ServerStream[cluster.SubscribeResponse]) error {
	in := req.Msg
	first := s.opens.Add(1) == 1
	if in.ExpectedAssignmentEpoch == nil || first != in.WaitForAssignment || first && *in.ExpectedAssignmentEpoch != 0 || !first && *in.ExpectedAssignmentEpoch != 1 {
		return connect.NewError(connect.CodeAborted, errors.New("wrong opening conditions"))
	}
	// End after the first frame to force an SDK reconnect.
	return stream.Send(&cluster.SubscribeResponse{AssignmentEpoch: 1})
}

func (s *handoffTopic) ReleaseAssignment(_ context.Context, req *connect.Request[cluster.ReleaseAssignmentRequest]) (*connect.Response[cluster.ReleaseAssignmentResponse], error) {
	s.releases.Add(1)
	in := req.Msg
	if in.Topic.Keyspace != "shop" || in.Topic.TopicId != "jobs" || in.Group != "jobs" || in.Consumer != "worker" || in.Generation != 0 ||
		in.Target.ShardId != 2 || len(in.Target.ClusterIncarnation) == 0 || in.Epoch != 1 {
		return nil, connect.NewError(connect.CodeAborted, errors.New("wrong assignment"))
	}
	return connect.NewResponse(&cluster.ReleaseAssignmentResponse{}), nil
}

func TestPinnedSubscriptionReconnectAndRelease(t *testing.T) {
	p := newTestPKI(t)
	service := new(handoffTopic)
	store := new(testStore)
	mux := http.NewServeMux()
	mux.Handle("/", store.handler())
	mux.Handle(clusterv1connect.NewMessagingServiceHandler(service))
	mux.Handle(clusterv1connect.NewAssignmentServiceHandler(service))
	seed := p.seed(t, 1, mux)
	store.route.Store(testShard(seed))
	handle, err := p.client(t, nil, seed).Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var epoch uint64
	sub := sdk.Subscription{TopicID: "jobs", Group: "jobs", Consumer: "worker", WaitForAssignment: true, ExpectedAssignmentEpoch: &epoch}
	stream, err := handle.Subscribe(ctx, sub, nil, 1, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	epoch = 99 // The lazy stream must own a private copy.
	var frame *sdk.Delivery
	for range 2 {
		frame, err = stream.Receive()
		if err != nil || frame.AssignmentEpoch != 1 || len(frame.Incarnation) == 0 {
			t.Fatalf("frame: %v %v", frame, err)
		}
	}
	if epoch != 99 || service.opens.Load() != 2 {
		t.Fatal("reconnect mutated caller pin or skipped open")
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if err := handle.ReleaseAssignment(ctx, sub, 1); !errors.Is(err, sdk.ErrInvalidArgument) {
		t.Fatalf("unpinned release: %v", err)
	}
	sub.ClusterIncarnation = frame.Incarnation
	if err := handle.ReleaseAssignment(ctx, sub, 0); !errors.Is(err, sdk.ErrInvalidArgument) {
		t.Fatalf("zero epoch: %v", err)
	}
	if err := handle.ReleaseAssignment(ctx, sub, frame.AssignmentEpoch); err != nil {
		t.Fatal(err)
	}
	if err := handle.ReleaseAssignment(ctx, sub, 2); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("expected fence: %v", err)
	}
	if service.releases.Load() != 2 {
		t.Fatalf("unexpected releases: %d", service.releases.Load())
	}
}
