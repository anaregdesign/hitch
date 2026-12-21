package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/identity"
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

// The fake Store observes actual peer certificates and individual RPCs.
// A missing ownership boundary or a split ACK is visible on this hop.
type topicStore struct {
	clusterv1connect.UnimplementedMessagingServiceHandler
	released chan struct{}
	acks     atomic.Int32
	denied   atomic.Int32
}

func (s *topicStore) register(mux *http.ServeMux) {
	path, h := clusterv1connect.NewMessagingServiceHandler(s)
	out := connect.NewErrorWriter()
	mux.Handle(path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer := r.TLS.VerifiedChains[0][0].URIs[0].String()
		allowed := peer == "hitch://coordinator/app-1"
		switch r.URL.Path {
		case clusterv1connect.MessagingServiceInspectProcedure:
			allowed = allowed || peer == "hitch://operator/ops-1"
		case clusterv1connect.MessagingServiceControlProcedure:
			allowed = peer == "hitch://operator/ops-1"
		}
		if !allowed {
			s.denied.Add(1)
			_ = out.Write(w, r, connect.NewError(connect.CodePermissionDenied, errors.New("wrong principal")))
			return
		}
		h.ServeHTTP(w, r)
	}))
}

func (s *topicStore) Inspect(_ context.Context, req *connect.Request[cluster.InspectRequest]) (*connect.Response[cluster.InspectResponse], error) {
	if req.Msg.Group != "workers" || req.Msg.Topic.TopicId != "events" || req.Msg.Topic.Keyspace != "default" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("unknown group"))
	}
	return connect.NewResponse(&cluster.InspectResponse{Incarnation: req.Msg.Target.ClusterIncarnation, Generation: 2, Revision: 4, Exists: true, Partitions: 1}), nil
}

func (s *topicStore) Control(_ context.Context, req *connect.Request[cluster.ControlRequest]) (*connect.Response[cluster.ControlResponse], error) {
	in := req.Msg
	if in.Topic.TopicId != "events" || in.Group != "workers" || !bytes.Equal(in.Target.ClusterIncarnation, in.ExpectedIncarnation) || in.ExpectedRevision != 4 || in.GetOffset() != 19 || in.GetExpectedNext() != 17 || in.Action != cluster.ControlAction_CONTROL_ACTION_SEEK {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("lost conditional operation"))
	}
	return connect.NewResponse(&cluster.ControlResponse{Revision: 5, Generation: 3}), nil
}

func messageToken(n byte) []byte { return bytes.Repeat([]byte{n}, 32) }

func (s *topicStore) Subscribe(ctx context.Context, req *connect.Request[cluster.SubscribeRequest], out *connect.ServerStream[cluster.SubscribeResponse]) error {
	in := req.Msg
	if in.Generation != 2 || in.Consumer != "worker" || in.MaxInFlight != 3 || in.MaxBytes != 2048 || in.MaxEvents != 8 {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("changed stream reservation"))
	}
	if in.StartOffset != nil {
		return out.Send(&sdk.Delivery{OffsetExpired: true, NextOffset: *in.StartOffset, OldestOffset: 17, EndOffset: 20})
	}
	defer func() { s.released <- struct{}{} }()
	for i := byte(17); i < 20; i++ {
		if err := out.Send(&sdk.Delivery{NextOffset: 17, EndOffset: 20, AckToken: messageToken(i), Events: []*sdk.ClusterTopicEvent{{Offset: uint64(i)}}}); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s *topicStore) Ack(_ context.Context, req *connect.Request[cluster.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	s.acks.Add(1)
	in := req.Msg
	if bytes.Equal(in.AckToken, messageToken(17)) && len(in.AdditionalTokens) == 0 &&
		proto.Equal(in.Effects, &sdk.ApplyRequest{Keyspace: "default", Mutations: []*sdk.Mutation{sdk.PutMutation([]byte("receipt"), []byte("ok"))}}) {
		return connect.NewResponse(&cluster.AckResponse{NextOffset: 18}), nil
	}
	if bytes.Equal(in.AckToken, messageToken(19)) && len(in.AdditionalTokens) == 1 && bytes.Equal(in.AdditionalTokens[0], messageToken(18)) && in.Effects == nil {
		return connect.NewResponse(&cluster.AckResponse{NextOffset: 20}), nil
	}
	return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("changed ACK order or missing effects"))
}

func (s *topicStore) Nack(_ context.Context, req *connect.Request[cluster.NackRequest]) (*connect.Response[cluster.NackResponse], error) {
	if !bytes.Equal(req.Msg.AckToken, messageToken(20)) || req.Msg.Reason != "failed" {
		return nil, connect.NewError(connect.CodeOutOfRange, errors.New("expired"))
	}
	return connect.NewResponse(&cluster.NackResponse{NextOffset: 21, Attempts: 2, Quarantined: true}), nil
}

func TestMessagingConformance(t *testing.T) {
	store := &topicStore{released: make(chan struct{}, 2)}
	fixture := newGatewayFixture(t, store.register)
	mux := http.NewServeMux()
	path, h := sdk.NewGatewayMessagingHandler(identity.Client)
	mux.Handle(path, requirePrincipal(fixture.creds, "client", h, 2*time.Second))
	path, h = sdk.NewGatewayAdminHandler(identity.Admin)
	mux.Handle(path, requirePrincipal(fixture.creds, "operator", h, 2*time.Second))
	gw := fixture.serve(t, mux)
	gateway := sdk.GatewayConfig{Endpoint: gw.URL, Credentials: fixture.client}
	adminGateway := sdk.GatewayConfig{Endpoint: gw.URL, Credentials: fixture.operator}
	adminDirect := fixture.direct
	adminDirect.Credentials = fixture.operator
	for _, tc := range []struct {
		name  string
		data  func() (*sdk.Client, error)
		admin func() (*sdk.MessagingAdmin, error)
	}{
		{"direct", func() (*sdk.Client, error) { return sdk.NewDirectClient(fixture.direct) }, func() (*sdk.MessagingAdmin, error) { return sdk.NewDirectMessagingAdmin(adminDirect) }},
		{"gateway", func() (*sdk.Client, error) { return sdk.NewGatewayClient(gateway) }, func() (*sdk.MessagingAdmin, error) { return sdk.NewGatewayMessagingAdmin(adminGateway) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			client, err := tc.data()
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ops, err := tc.admin()
			if err != nil {
				t.Fatal(err)
			}
			defer ops.Close()
			topic := &sdk.ClusterTopicPartition{Keyspace: "default", TopicId: "events"}
			observed, err := ops.Inspect(ctx, topic, "workers")
			if err != nil {
				t.Fatal(err)
			}
			control := &sdk.ClusterControlRequest{Topic: topic, Group: "workers", ExpectedIncarnation: observed.Incarnation, ExpectedRevision: observed.Revision,
				Start: &sdk.ClusterControlRequest_Offset{Offset: 19}, ExpectedNext: proto.Uint64(17),
				Action: sdk.ClusterControlAction_CONTROL_ACTION_SEEK, Reason: "verified replay"}
			if res, err := ops.Control(ctx, control); err != nil || res.Revision != 5 {
				t.Fatalf("control: %v %v", res, err)
			}
			space, err := client.Keyspace("default")
			if err != nil {
				t.Fatal(err)
			}
			sub := sdk.Subscription{TopicID: "events", Group: "workers", Consumer: "worker", MaxInFlight: 3}
			status, err := space.Inspect(ctx, sub)
			if err != nil || !proto.Equal(observed, status) {
				t.Fatalf("inspect: %v %v", status, err)
			}
			sub.ClusterIncarnation, sub.Generation = status.Incarnation, status.Generation
			start := uint64(4)
			expired, err := space.Subscribe(ctx, sub, &start, 8, 2048)
			if err != nil {
				t.Fatal(err)
			}
			defer expired.Close()
			if d, err := expired.Receive(); !errors.Is(err, sdk.ErrOffsetExpired) || connect.CodeOf(err) != connect.CodeOutOfRange || d == nil || d.NextOffset != 4 || d.OldestOffset != 17 {
				t.Fatalf("expired: %v %v", d, err)
			}
			before := store.acks.Load()
			stream, err := space.Subscribe(ctx, sub, nil, 8, 2048)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			var tokens [][]byte
			for i := uint64(17); i < 20; i++ {
				d, err := stream.Receive()
				if err != nil || len(d.Events) != 1 || d.Events[0].Offset != i || !bytes.Equal(d.Incarnation, status.Incarnation) {
					t.Fatalf("frame: %v %v", d, err)
				}
				tokens = append(tokens, d.AckToken)
			}
			if store.acks.Load() != before {
				t.Fatal("stream advanced on delivery")
			}
			effects := &sdk.ApplyRequest{Mutations: []*sdk.Mutation{sdk.PutMutation([]byte("receipt"), []byte("ok"))}}
			if next, err := space.AckWithEffects(ctx, sub, tokens[0], effects); err != nil || next != 18 || effects.Keyspace != "" {
				t.Fatalf("effects: %d %v", next, err)
			}
			if next, err := space.AckCompleted(ctx, sub, [][]byte{tokens[2], tokens[1]}); err != nil || next != 20 || store.acks.Load() != before+2 {
				t.Fatalf("vector: %d %v", next, err)
			}
			if res, err := space.Nack(ctx, sub, messageToken(20), "failed"); err != nil || !res.Quarantined || res.Attempts != 2 {
				t.Fatalf("nack: %v %v", res, err)
			}
			var rpc *sdk.RPCError
			if _, err := space.Nack(ctx, sub, messageToken(1), "failed"); !errors.Is(err, sdk.ErrOffsetExpired) || !errors.As(err, &rpc) || rpc.Code != connect.CodeOutOfRange {
				t.Fatalf("expired nack: %v", err)
			}
			client.Close()
			select {
			case <-store.released:
			case <-ctx.Done():
				t.Fatal("client.Close left the Store stream active")
			}
		})
	}
	transport := func(t *testing.T, creds sdk.Credentials) *http.Client {
		t.Helper()
		tr := &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{creds.Certificate}, RootCAs: creds.RootCAs}}
		t.Cleanup(tr.CloseIdleConnections)
		return &http.Client{Transport: tr}
	}
	t.Run("permissions", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		topic := &sdk.ClusterTopicPartition{Keyspace: "default", TopicId: "events"}
		httpClient := transport(t, fixture.other)
		ops := adminv1connect.NewMessagingAdminServiceClient(httpClient, gw.URL)
		if _, err := ops.Inspect(ctx, connect.NewRequest(&admin.InspectRequest{Topic: topic, Group: "workers"})); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("client inspected admin endpoint: %v", err)
		}
		data := messagingv1connect.NewMessagingServiceClient(httpClient, gw.URL)
		req := connect.NewRequest(&messaging.AckRequest{Topic: topic, Group: "workers", Consumer: "worker", Tokens: [][]byte{messageToken(17)}})
		req.Header().Set("X-Hitch-Principal", "app-1")
		if _, err := data.Ack(ctx, req); connect.CodeOf(err) != connect.CodePermissionDenied || store.denied.Load() != 1 {
			t.Fatalf("forged principal: %v, denied=%d", err, store.denied.Load())
		}
		req.Msg.Tokens = append(req.Msg.Tokens, messageToken(18))
		req.Msg.Effects = &sdk.ApplyRequest{Mutations: []*sdk.Mutation{sdk.PutMutation([]byte("k"), []byte("v"))}}
		if _, err := data.Ack(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument || store.denied.Load() != 1 {
			t.Fatalf("accepted multi-token effects: %v", err)
		}
		topic.Keyspace = "private"
		if _, err := data.Inspect(ctx, connect.NewRequest(&messaging.InspectRequest{Topic: topic, Group: "workers"})); connect.CodeOf(err) != connect.CodePermissionDenied || store.denied.Load() != 1 {
			t.Fatalf("cross-keyspace inspect: %v", err)
		}
	})
	t.Run("drain", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		data := messagingv1connect.NewMessagingServiceClient(transport(t, fixture.client), gw.URL)
		req := &messaging.SubscribeRequest{Topic: &sdk.ClusterTopicPartition{Keyspace: "default", TopicId: "events"},
			Group: "workers", Consumer: "worker", Incarnation: bytes.Repeat([]byte{0x42}, 16), Generation: 2,
			MaxInFlight: 3, MaxEvents: 8, MaxBytes: 2048}
		stream, err := data.Subscribe(ctx, connect.NewRequest(req))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		for range 3 {
			if !stream.Receive() {
				t.Fatalf("premature termination: %v", stream.Err())
			}
		}
		fixture.creds.Close()
		if stream.Receive() || connect.CodeOf(stream.Err()) != connect.CodeUnavailable {
			t.Fatalf("drain should allow reconnect: %v", stream.Err())
		}
		select {
		case <-store.released:
		case <-ctx.Done():
			t.Fatal("credential retirement stranded the Store stream")
		}
	})
}

func TestSubscriptionSetUsesStreamingCredentials(t *testing.T) {
	f := newGatewayFixture(t, nil)
	path := messagingv1connect.SubscriptionSetServiceSubscribeManyProcedure
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if r.ProtoMajor != 2 {
			t.Error("expected HTTP/2")
		}
		end, ok := ctx.Deadline()
		if !ok || time.Until(end) < time.Second {
			t.Error("subscription received a unary deadline")
		}
		if _, err := identity.Client(ctx, "default"); err != nil {
			t.Error(err)
		}
		if _, err := identity.Client(ctx, "denied"); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Error("unexpected grant", err)
		}
		f.creds.Close()
		select {
		case <-ctx.Done():
			if !errors.Is(context.Cause(ctx), sdk.ErrUnavailable) {
				t.Error("unexpected retirement", context.Cause(ctx))
			}
		case <-time.After(time.Second):
			t.Error("subscription outlived credentials")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	gw := f.serve(t, requirePrincipal(f.creds, "client", handler, time.Millisecond))
	for _, tc := range []struct {
		cert tls.Certificate
		ok   bool
	}{{f.operator.Certificate, false}, {f.client.Certificate, true}} {
		tr := &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{tc.cert}, RootCAs: f.client.RootCAs}}
		t.Cleanup(tr.CloseIdleConnections)
		client := &http.Client{Transport: tr, Timeout: 3 * time.Second}
		res, err := client.Post(gw.URL+path, "application/proto", nil)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if (res.StatusCode == http.StatusNoContent) != tc.ok {
			t.Fatalf("unexpected response: %d", res.StatusCode)
		}
	}
}
