package sdk_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

type topicService struct {
	clusterv1connect.UnimplementedMessagingServiceHandler
}

func (topicService) Subscribe(_ context.Context, req *connect.Request[cluster.SubscribeRequest]) (*connect.Response[cluster.SubscribeResponse], error) {
	if req.Msg.Topic.Keyspace != "shop" || req.Msg.Group != "jobs" || req.Msg.Consumer != "worker" || req.Msg.Topic.TopicId != "jobs" || req.Msg.Target.ShardId != 2 {
		return nil, errors.New("bad subscription scope")
	}
	return connect.NewResponse(&cluster.SubscribeResponse{OldestOffset: 1, NextOffset: 1, AckToken: bytes.Repeat([]byte{1}, 32), OffsetExpired: req.Msg.StartOffset != nil && req.Msg.GetStartOffset() == 0}), nil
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
	if d, err := handle.Subscribe(t.Context(), sub, &start, 10, 1024); !errors.Is(err, sdk.ErrOffsetExpired) || d.OldestOffset != 1 {
		t.Fatalf("expiry: %v", err)
	}
	d, err := handle.Subscribe(t.Context(), sub, nil, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := handle.Ack(t.Context(), sub, d.AckToken); err != nil || n != 2 {
		t.Fatalf("Ack %d %v", n, err)
	}
}
