package sdk_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

type managedTopic struct {
	clusterv1connect.UnimplementedMessagingServiceHandler
	control func(*cluster.ControlRequest) error
	ack     func(*cluster.AckRequest) error
	nack    func(*cluster.NackRequest) error
	opens   atomic.Int32
}

func (m *managedTopic) Inspect(_ context.Context, r *connect.Request[cluster.InspectRequest]) (*connect.Response[cluster.InspectResponse], error) {
	if r.Msg.Topic.Keyspace != "shop" || r.Msg.Topic.TopicId != "orders" || r.Msg.Group != "jobs" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("bad Group scope"))
	}
	return connect.NewResponse(&cluster.InspectResponse{
		Incarnation: r.Msg.Target.ClusterIncarnation, Exists: true, Partitions: 5, Generation: 31, Revision: 11,
	}), nil
}

func (m *managedTopic) Control(_ context.Context, r *connect.Request[cluster.ControlRequest]) (*connect.Response[cluster.ControlResponse], error) {
	if err := m.control(r.Msg); err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.ControlResponse{Revision: r.Msg.ExpectedRevision + 1, Generation: 32}), nil
}

func (m *managedTopic) Subscribe(_ context.Context, r *connect.Request[cluster.SubscribeRequest], out *connect.ServerStream[cluster.SubscribeResponse]) error {
	n := m.opens.Add(1)
	if r.Msg.Generation != 31 || r.Msg.Consumer != "alpha" {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("changed subscription binding"))
	}
	if n == 1 {
		return out.Send(&cluster.SubscribeResponse{NextOffset: 3})
	}
	return connect.NewError(connect.CodeAborted, errors.New("reassigned"))
}

func (m *managedTopic) Ack(_ context.Context, r *connect.Request[cluster.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	if err := m.ack(r.Msg); err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.AckResponse{NextOffset: 4}), nil
}

func (m *managedTopic) Nack(_ context.Context, r *connect.Request[cluster.NackRequest]) (*connect.Response[cluster.NackResponse], error) {
	if err := m.nack(r.Msg); err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.NackResponse{NextOffset: 5, Attempts: 3, Quarantined: true}), nil
}

func managementFixture(t *testing.T, m *managedTopic) (*sdk.MessagingAdmin, *sdk.Keyspace, *testStore) {
	t.Helper()
	p, store := newTestPKI(t), &testStore{}
	mux := http.NewServeMux()
	mux.Handle("/", store.handler())
	mux.Handle(clusterv1connect.NewMessagingServiceHandler(m))
	seed := p.seed(t, 1, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		role := r.TLS.PeerCertificates[0].URIs[0].Host
		if r.URL.Path == clusterv1connect.MessagingServiceControlProcedure && role != "operator" {
			t.Error("non-operator attempted Control")
		}
		mux.ServeHTTP(w, r)
	}))
	store.route.Store(testShard(seed))
	seeds := []sdk.SeedStore{seed, p.seed(t, 2, store.handler()), p.seed(t, 3, store.handler())}
	cfg := sdk.DirectConfig{SeedStores: seeds, Credentials: p.credentials(t, "proj"), OperationTimeout: 2 * time.Second}
	if a, err := sdk.NewDirectMessagingAdmin(cfg); err == nil {
		a.Close()
		t.Fatal("accepted coordinator as operator")
	}
	cfg.Credentials.Certificate = p.mint(t, "operator", "ops", x509.ExtKeyUsageClientAuth)
	if c, err := sdk.NewDirectClient(cfg); err == nil {
		c.Close()
		t.Fatal("accepted operator as coordinator")
	}
	admin, err := sdk.NewDirectMessagingAdmin(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	space, err := p.client(t, nil, seeds...).Keyspace("shop")
	if err != nil {
		t.Fatal(err)
	}
	return admin, space, store
}

func redirect() error {
	e := connect.NewError(connect.CodeFailedPrecondition, errors.New("leader change"))
	detail, _ := connect.NewErrorDetail(&cluster.RoutingFailure{Reason: cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER})
	e.AddDetail(detail)
	return e
}

func TestControlPinsAndConditionalReplay(t *testing.T) {
	ctx := t.Context()
	var calls atomic.Int32
	m := &managedTopic{control: func(in *cluster.ControlRequest) error {
		if in.GetOffset() == 1 {
			return connect.NewError(connect.CodeOutOfRange, errors.New("lost history"))
		}
		if in.ExpectedRevision != 11 || in.GetOffset() != 5 || in.GetExpectedNext() != 3 ||
			!bytes.Equal(in.Target.GetClusterIncarnation(), in.ExpectedIncarnation) {
			t.Error("Control changed the CAS preimage")
		}
		if calls.Add(1) == 1 {
			return redirect()
		}
		return nil
	}}
	admin, _, _ := managementFixture(t, m)
	topic := &cluster.TopicPartition{Keyspace: "shop", TopicId: "orders"}
	status, err := admin.Inspect(ctx, topic, "jobs")
	if err != nil {
		t.Fatal(err)
	}
	req := &sdk.ClusterControlRequest{Topic: topic, Group: "jobs", ExpectedRevision: status.Revision, Reason: "recover",
		Action: cluster.ControlAction_CONTROL_ACTION_SEEK, Start: &sdk.ClusterControlRequest_Offset{Offset: 5}, ExpectedNext: proto.Uint64(3)}
	if _, err := admin.Control(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("missing incarnation: %v", err)
	}
	req.ExpectedIncarnation = []byte("old")
	if _, err := admin.Control(ctx, req); connect.CodeOf(err) != connect.CodeAborted || calls.Load() != 0 {
		t.Fatalf("stale incarnation: %v", err)
	}
	req.ExpectedIncarnation = status.Incarnation
	before := proto.CloneOf(req)
	if res, err := admin.Control(ctx, req); err != nil || res.Revision != 12 || calls.Load() != 2 || !proto.Equal(before, req) {
		t.Fatalf("control retry: %v %v", res, err)
	}
	req.ExpectedRevision, req.ExpectedNext, req.Start = 12, proto.Uint64(5), &sdk.ClusterControlRequest_Offset{Offset: 1}
	if _, err := admin.Control(ctx, req); !errors.Is(err, sdk.ErrOffsetExpired) || connect.CodeOf(err) != connect.CodeOutOfRange {
		t.Fatalf("expiry: %v", err)
	}
}

func TestRebalanceDeterministicPrefixAndParking(t *testing.T) {
	ctx := t.Context()
	workers := []sdk.Worker{{Principal: "proj", Consumer: "alpha"}, {Principal: "proj", Consumer: "bravo"}, {Principal: "audit", Consumer: "alpha"}}
	// Independent SHA-256 test vector includes the two workers named alpha.
	winners := []sdk.Worker{workers[2], workers[1], workers[1], workers[1], workers[0]}
	var calls atomic.Int32
	m := &managedTopic{control: func(in *cluster.ControlRequest) error {
		n := calls.Add(1)
		p := in.Topic.Partition
		a := in.Assignment
		want, revision, expected := winners[p], uint64(42), uint64(p)+4
		if n > 8 {
			want, revision, expected = sdk.Worker{}, 43, expected+1
		}
		if in.Action != cluster.ControlAction_CONTROL_ACTION_ASSIGN || in.ExpectedRevision != expected ||
			a.Principal != want.Principal || a.Consumer != want.Consumer || a.Revision != revision {
			t.Errorf("assignment %d: %v", n, in)
		}
		if n == 3 {
			return connect.NewError(connect.CodeDeadlineExceeded, errors.New("lost reply"))
		}
		return nil
	}}
	admin, _, _ := managementFixture(t, m)
	plan := sdk.RebalancePlan{Keyspace: "shop", TopicID: "orders", Group: "jobs", Reason: "worker change",
		ClusterIncarnation: []byte("sdk-cluster"), Revision: 42, ExpectedRevisions: []uint64{4, 5, 6, 7, 8}}
	for _, bad := range [][]sdk.Worker{{workers[0], workers[0]}, {{Principal: "proj", Consumer: "x\x00y"}}, make([]sdk.Worker, 257)} {
		plan.Workers = bad
		if _, err := admin.Rebalance(ctx, plan); connect.CodeOf(err) != connect.CodeInvalidArgument || calls.Load() != 0 {
			t.Fatalf("invalid roster: %v", err)
		}
	}
	plan.Workers = workers
	short := plan
	short.ExpectedRevisions = short.ExpectedRevisions[:4]
	if _, err := admin.Rebalance(ctx, short); connect.CodeOf(err) != connect.CodeInvalidArgument || calls.Load() != 0 {
		t.Fatalf("truncated vector: %v", err)
	}
	if out, err := admin.Rebalance(ctx, plan); connect.CodeOf(err) != connect.CodeDeadlineExceeded || len(out) != 2 || out[1].Revision != 6 || calls.Load() != 3 {
		t.Fatalf("partial result: %v %v", out, err)
	}
	slices.Reverse(plan.Workers)
	if out, err := admin.Rebalance(ctx, plan); err != nil || len(out) != 5 || calls.Load() != 8 {
		t.Fatalf("reordered roster: %v %v", out, err)
	}
	plan.Workers = nil
	plan.Revision++
	plan.ExpectedRevisions = []uint64{5, 6, 7, 8, 9}
	if out, err := admin.Rebalance(ctx, plan); err != nil || len(out) != 5 || calls.Load() != 13 {
		t.Fatalf("parked roster: %v %v", out, err)
	}
}

func TestManagedStreamFencesGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	m := &managedTopic{}
	_, space, _ := managementFixture(t, m)
	sub := sdk.Subscription{TopicID: "orders", Group: "jobs"}
	state, err := space.Inspect(ctx, sub)
	if err != nil {
		t.Fatal(err)
	}
	sub.Generation, sub.Consumer = state.Generation, "alpha"
	if _, err := space.Subscribe(ctx, sub, nil, 1, 4096); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("generation without incarnation: %v", err)
	}
	sub.ClusterIncarnation = state.Incarnation
	stream, err := space.Subscribe(ctx, sub, nil, 1, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	sub.ClusterIncarnation[0]++ // A pending open retains the caller's original pin.
	if d, err := stream.Receive(); err != nil || d.NextOffset != 3 {
		t.Fatalf("first frame: %v %v", d, err)
	}
	if _, err := stream.Receive(); connect.CodeOf(err) != connect.CodeAborted || m.opens.Load() != 2 {
		t.Fatalf("reassigned: %v attempts=%d", err, m.opens.Load())
	}
}

func TestAckWithEffectsAndNackPreserveDecision(t *testing.T) {
	ctx := t.Context()
	token := func(i byte) []byte { return bytes.Repeat([]byte{i}, 32) }
	var acks, nacks atomic.Int32
	want := applyReceipt()
	want.Keyspace = "shop"
	m := &managedTopic{
		ack: func(in *cluster.AckRequest) error {
			n := acks.Add(1)
			if !proto.Equal(in.Effects, want) || len(in.AdditionalTokens) != 0 || in.Consumer != "alpha" {
				t.Errorf("changed effect: %v", in)
			}
			switch in.AckToken[0] {
			case 1:
				if n == 1 {
					return redirect()
				}
				if n == 2 {
					return connect.NewError(connect.CodeUnavailable, errors.New("lost ACK response"))
				}
				return nil
			case 2:
				return connect.NewError(connect.CodeFailedPrecondition, errors.New("condition failed"))
			default:
				return connect.NewError(connect.CodeOutOfRange, errors.New("expired"))
			}
		},
		nack: func(in *cluster.NackRequest) error {
			if in.Reason != "malformed" || !bytes.Equal(in.AckToken, token(2)) || in.Consumer != "alpha" {
				t.Errorf("changed NACK: %v", in)
			}
			if nacks.Add(1) == 1 {
				return connect.NewError(connect.CodeUnavailable, errors.New("lost NACK response"))
			}
			return nil
		},
	}
	_, space, _ := managementFixture(t, m)
	sub := sdk.Subscription{TopicID: "orders", Group: "jobs", Consumer: "alpha", Generation: 31, ClusterIncarnation: []byte("sdk-cluster")}
	effects := applyReceipt()
	for _, bad := range []*kv.ApplyRequest{
		nil, {}, {Keyspace: "other", Mutations: effects.Mutations}, {Mutations: effects.Mutations, OperationId: []byte("id")},
		{Mutations: effects.Mutations, Publications: []*kv.Publication{{}}},
		{Mutations: []*kv.Mutation{{Key: []byte("k"), Operation: &kv.Mutation_PublishOnly{PublishOnly: &kv.PublishOnly{}}}}},
		{Mutations: []*kv.Mutation{{Key: []byte("k"), Operation: &kv.Mutation_PutValue{}, Publications: []*kv.Publication{{}}}}},
		{Mutations: []*kv.Mutation{effects.Mutations[0], effects.Mutations[0]}},
		{Mutations: effects.Mutations, Checks: []*kv.Check{{Key: []byte("k")}}},
	} {
		if _, err := space.AckWithEffects(ctx, sub, token(1), bad); connect.CodeOf(err) != connect.CodeInvalidArgument || acks.Load() != 0 {
			t.Fatalf("invalid effect: %v %v", bad, err)
		}
	}
	if next, err := space.AckWithEffects(ctx, sub, token(1), effects); err != nil || next != 4 || acks.Load() != 3 || effects.Keyspace != "" {
		t.Fatalf("ACK effects retry: %d %v attempts=%d", next, err, acks.Load())
	}
	if _, err := space.AckWithEffects(ctx, sub, token(2), effects); connect.CodeOf(err) != connect.CodeFailedPrecondition || acks.Load() != 4 {
		t.Fatalf("guard failure: %v attempts=%d", err, acks.Load())
	}
	if _, err := space.Nack(ctx, sub, token(2), "  "); connect.CodeOf(err) != connect.CodeInvalidArgument || nacks.Load() != 0 {
		t.Fatalf("blank reason: %v", err)
	}
	if result, err := space.Nack(ctx, sub, token(2), "malformed"); err != nil || !result.Quarantined || result.Attempts != 3 || result.NextOffset != 5 || nacks.Load() != 2 {
		t.Fatalf("NACK retry: %v %v attempts=%d", result, err, nacks.Load())
	}
	if _, err := space.AckWithEffects(ctx, sub, token(3), effects); !errors.Is(err, sdk.ErrOffsetExpired) || acks.Load() != 5 {
		t.Fatalf("expired ACK: %v attempts=%d", err, acks.Load())
	}
}

func TestAckCannotFollowRestore(t *testing.T) {
	var calls atomic.Int32
	var catalog atomic.Pointer[testStore]
	m := &managedTopic{ack: func(in *cluster.AckRequest) error {
		calls.Add(1)
		store := catalog.Load()
		restored := proto.CloneOf(store.route.Load())
		restored.Target.ClusterIncarnation = []byte("restored")
		store.route.Store(restored)
		return redirect()
	}}
	_, space, store := managementFixture(t, m)
	catalog.Store(store)
	sub := sdk.Subscription{TopicID: "orders", Group: "jobs", Consumer: "alpha"}
	if _, err := space.Ack(t.Context(), sub, bytes.Repeat([]byte{1}, 32)); connect.CodeOf(err) != connect.CodeAborted || calls.Load() != 1 {
		t.Fatalf("redirect after restore: %v attempts=%d", err, calls.Load())
	}
}
