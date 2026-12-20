package sdk_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

type gatewayStream struct {
	messagingv1connect.UnimplementedMessagingServiceHandler
	serve func(context.Context, *messaging.SubscribeRequest, *connect.ServerStream[sdk.Delivery]) error
}

func (g gatewayStream) Subscribe(ctx context.Context, req *connect.Request[messaging.SubscribeRequest], out *connect.ServerStream[sdk.Delivery]) error {
	return g.serve(ctx, req.Msg, out)
}

func (g gatewayStream) handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(messagingv1connect.NewMessagingServiceHandler(g))
	return mux
}

func TestGatewaySubscriptionPinsFirstIncarnationAcrossFailover(t *testing.T) {
	p := newTestPKI(t)
	pin := []byte("original")
	token := bytes.Repeat([]byte{7}, 32)
	deliver := func(out *connect.ServerStream[sdk.Delivery]) error {
		return out.Send(&sdk.Delivery{Incarnation: pin, Events: []*sdk.ClusterTopicEvent{{Offset: 7}}, AckToken: token, NextOffset: 7, EndOffset: 8})
	}
	first := p.serve(t, "gateway", "one", gatewayStream{serve: func(_ context.Context, in *messaging.SubscribeRequest, out *connect.ServerStream[sdk.Delivery]) error {
		if in.GetStartOffset() != 7 || len(in.Incarnation) != 0 {
			t.Errorf("initial subscription: %v", in)
		}
		if err := deliver(out); err != nil {
			return err
		}
		return connect.NewError(connect.CodeUnavailable, errors.New("gateway draining"))
	}}.handler())
	released := make(chan struct{}, 1)
	second := p.serve(t, "gateway", "two", gatewayStream{serve: func(ctx context.Context, in *messaging.SubscribeRequest, out *connect.ServerStream[sdk.Delivery]) error {
		defer func() { released <- struct{}{} }()
		if in.StartOffset != nil || !bytes.Equal(in.Incarnation, pin) || in.MaxInFlight != 3 || in.MaxEvents != 8 || in.MaxBytes != 4096 ||
			in.Consumer != "alpha" || in.Topic.GetKeyspace() != "shop" || in.Group != "jobs" {
			return connect.NewError(connect.CodeInvalidArgument, errors.New("changed binding on failover"))
		}
		if err := deliver(out); err != nil {
			return err
		}
		if err := out.Send(&sdk.Delivery{Incarnation: []byte("restored"), NextOffset: 8}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}}.handler())
	cfg := sdk.GatewayConfig{Endpoint: first.URL, AdditionalEndpoints: []string{second.URL},
		Credentials: sdk.Credentials{Certificate: p.mint(t, "client", "worker", x509.ExtKeyUsageClientAuth), RootCAs: p.pool}}
	client, err := sdk.NewGatewayClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	space, err := client.Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	sub := sdk.Subscription{TopicID: "orders", Group: "jobs", Consumer: "alpha", MaxInFlight: 3}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := uint64(7)
	stream, err := space.Subscribe(ctx, sub, &start, 8, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	for i := range 2 {
		d, err := stream.Receive()
		if err != nil || !bytes.Equal(d.AckToken, token) || !bytes.Equal(d.Incarnation, pin) || d.NextOffset != 7 {
			t.Fatalf("delivery %d: %v %v", i, d, err)
		}
		if i == 0 {
			d.Incarnation[0]++ // returned buffers cannot mutate the reconnect pin.
			// Keep the draining endpoint reachable. A reconnect to that
			// server would be rejected after its credentials retire.
		}
	}
	if d, err := stream.Receive(); d != nil || connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("followed cluster restore: %v %v", d, err)
	}
	select {
	case <-released:
	case <-ctx.Done():
		t.Fatal("fenced stream did not release Gateway handler")
	}
}

func TestGatewayAckRetriesIdenticalEffectsOnlyAfterLostReply(t *testing.T) {
	p := newTestPKI(t)
	sub := sdk.Subscription{TopicID: "events", Group: "workers", Consumer: "alpha", ClusterIncarnation: []byte("cluster")}
	token := bytes.Repeat([]byte{2}, 32)
	effects := applyReceipt()
	effects.Keyspace = "shop"
	expected := &messaging.AckRequest{Topic: &sdk.ClusterTopicPartition{Keyspace: "shop", TopicId: "events"}, Group: "workers",
		Consumer: "alpha", Incarnation: sub.ClusterIncarnation, Tokens: [][]byte{token}, Effects: effects}
	var attempts atomic.Int32
	handler := connect.NewUnaryHandler(messagingv1connect.MessagingServiceAckProcedure, func(ctx context.Context, q *connect.Request[messaging.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
		if !proto.Equal(q.Msg, expected) {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("altered ACK or effects"))
		}
		switch attempts.Add(1) {
		case 1:
			panic(http.ErrAbortHandler)
		case 2:
			return connect.NewResponse(&cluster.AckResponse{NextOffset: 42}), nil
		default:
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("Gateway exhausted Store retries"))
		}
	})
	first := p.serve(t, "gateway", "one", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Load() != 0 {
			t.Error("ACK did not fail over to the second Gateway")
		}
		handler.ServeHTTP(w, r)
	}))
	second := p.serve(t, "gateway", "two", handler)
	cfg := sdk.GatewayConfig{Endpoint: first.URL, AdditionalEndpoints: []string{second.URL},
		Credentials: sdk.Credentials{Certificate: p.mint(t, "client", "worker", x509.ExtKeyUsageClientAuth), RootCAs: p.pool}}
	client, err := sdk.NewGatewayClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	space, err := client.Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if next, err := space.AckWithEffects(ctx, sub, token, applyReceipt()); err != nil || next != 42 || attempts.Load() != 2 {
		t.Fatalf("lost ACK: %d %v attempts=%d", next, err, attempts.Load())
	}
	if _, err := space.AckWithEffects(ctx, sub, token, applyReceipt()); !errors.Is(err, sdk.ErrUnavailable) || attempts.Load() != 3 {
		t.Fatalf("nested retry: %v attempts=%d", err, attempts.Load())
	}
}

func TestCloseReleasesHTTP2ConnectionAcrossCredentialRotation(t *testing.T) {
	p := newTestPKI(t)
	closed := make(chan struct{}, 1)
	p.onState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			select {
			case closed <- struct{}{}:
			default:
			}
		}
	}
	server := p.serve(t, "gateway", "one", gatewayStream{serve: func(ctx context.Context, _ *messaging.SubscribeRequest, out *connect.ServerStream[sdk.Delivery]) error {
		if err := out.Send(&sdk.Delivery{Incarnation: []byte("cluster")}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}}.handler())
	creds := func() sdk.Credentials {
		return sdk.Credentials{Certificate: p.mint(t, "client", "worker", x509.ExtKeyUsageClientAuth), RootCAs: p.pool}
	}
	c, err := sdk.NewGatewayClient(sdk.GatewayConfig{Endpoint: server.URL, Credentials: creds()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	space, err := c.Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := space.Subscribe(ctx, sdk.Subscription{TopicID: "events", Group: "jobs", Consumer: "alpha"}, nil, 1, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err = stream.Receive(); err != nil {
		t.Fatal(err)
	}
	if err = c.UpdateCredentials(creds()); err != nil {
		t.Fatal(err)
	}
	c.CloseIdleConnections()
	c.Close()
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("retired transport held an HTTP/2 connection after Client.Close")
	}
}
