package sdk_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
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

type testPKI struct {
	onState func(net.Conn, http.ConnState)
	ca      *x509.Certificate
	key     ed25519.PrivateKey
	pool    *x509.CertPool
	serial  int64
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	pk, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Test Hitch CA"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pk, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return &testPKI{ca: ca, key: key, pool: pool, serial: 1}
}

func (p *testPKI) mint(t *testing.T, role, name string, usage x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	p.serial++
	pk, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(p.serial), KeyUsage: x509.KeyUsageDigitalSignature,
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{usage},
		URIs:        []*url.URL{{Scheme: "hitch", Host: role, Path: "/" + name}},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, p.ca, pk, p.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func (p *testPKI) serve(t *testing.T, role, id string, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.Config.ConnState = p.onState
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: p.pool,
		Certificates: []tls.Certificate{p.mint(t, role, id, x509.ExtKeyUsageServerAuth)},
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

func (p *testPKI) credentials(t *testing.T, id string) sdk.Credentials {
	t.Helper()
	return sdk.Credentials{
		Certificate: p.mint(t, "coordinator", id, x509.ExtKeyUsageClientAuth),
		RootCAs:     p.pool,
	}
}

type testStore struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	clusterv1connect.UnimplementedStoreKVServiceHandler
	clusterv1connect.UnimplementedTransactionServiceHandler
	route    atomic.Pointer[cluster.ShardRoute]
	lookup   func([]byte) (*cluster.ShardRoute, error)
	get      func(*cluster.GetRequest) (*kv.GetResponse, error)
	batchGet func(*cluster.BatchGetRequest) (*kv.BatchGetResponse, error)
	apply    func(*cluster.ApplyRequest) (*cluster.ApplyResponse, error)
	status   func(*cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error)
}

func (s *testStore) LookupShard(_ context.Context, req *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
	if s.lookup != nil {
		route, err := s.lookup(req.Msg.GetPhysicalKey())
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(&cluster.LookupShardResponse{Route: route}), nil
	}
	if route := s.route.Load(); route != nil {
		return connect.NewResponse(&cluster.LookupShardResponse{Route: route}), nil
	}
	return nil, connect.NewError(connect.CodeUnavailable, errors.New("Catalog unavailable"))
}

func (s *testStore) Get(_ context.Context, req *connect.Request[cluster.GetRequest]) (*connect.Response[cluster.GetResponse], error) {
	result, err := s.get(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.GetResponse{Response: result}), nil
}

func (s *testStore) BatchGet(_ context.Context, req *connect.Request[cluster.BatchGetRequest]) (*connect.Response[cluster.BatchGetResponse], error) {
	if s.batchGet == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("BatchGet unavailable"))
	}
	result, err := s.batchGet(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.BatchGetResponse{Response: result}), nil
}

func (s *testStore) Apply(_ context.Context, req *connect.Request[cluster.ApplyRequest]) (*connect.Response[cluster.ApplyResponse], error) {
	response, err := s.apply(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(response), nil
}

func (s *testStore) GetPrimaryStatus(_ context.Context, req *connect.Request[cluster.GetPrimaryStatusRequest]) (*connect.Response[cluster.GetPrimaryStatusResponse], error) {
	if s.status == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("primary status unavailable"))
	}
	status, err := s.status(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.GetPrimaryStatusResponse{Status: status}), nil
}

func (s *testStore) handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(clusterv1connect.NewPlacementServiceHandler(s))
	mux.Handle(clusterv1connect.NewStoreKVServiceHandler(s))
	mux.Handle(clusterv1connect.NewTransactionServiceHandler(s))
	return mux
}

func testShard(seed sdk.SeedStore) *cluster.ShardRoute {
	return &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("sdk-cluster")},
		Range:  new(cluster.PhysicalKeyRange),
		Replicas: []*cluster.ShardReplica{
			{ReplicaId: 1, Store: &cluster.StoreEndpoint{StoreId: seed.StoreID, Origin: seed.Origin}},
		},
		LeaderReplicaId: 1,
	}
}

func (p *testPKI) seed(t *testing.T, id uint64, handler http.Handler) sdk.SeedStore {
	t.Helper()
	server := p.serve(t, "store", strconv.FormatUint(id, 10), handler)
	return sdk.SeedStore{StoreID: id, Origin: server.URL}
}

func (p *testPKI) client(t *testing.T, observe func(sdk.Event), seeds ...sdk.SeedStore) *sdk.Client {
	t.Helper()
	for len(seeds) < 3 {
		seeds = append(seeds, p.seed(t, uint64(len(seeds)+1), (&testStore{}).handler()))
	}
	client, err := sdk.NewDirectClient(sdk.DirectConfig{
		SeedStores: seeds, Credentials: p.credentials(t, "sdk-test"),
		OperationTimeout: 2 * time.Second, Observe: observe,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func applyReceipt() *kv.ApplyRequest {
	key := []byte("receipts/9")
	return &kv.ApplyRequest{
		Checks:    []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
		Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte("receipt")}}},
	}
}

func TestDirectApplyReconcilesLostResponse(t *testing.T) {
	for _, canReadDecision := range []bool{true, false} {
		t.Run(strconv.FormatBool(canReadDecision), func(t *testing.T) {
			pki := newTestPKI(t)
			var applied atomic.Pointer[cluster.TxnRef]
			var dispatches, reconciliations atomic.Int32
			result := &kv.ApplyResponse{Result: &kv.ApplyResponse_Applied{Applied: &kv.Applied{Revision: []byte("revision")}}}
			store := &testStore{
				get: func(req *cluster.GetRequest) (*kv.GetResponse, error) {
					if req.GetRequest().GetKeyspace() != "ks-42" {
						t.Errorf("Get did not bind Keyspace ks-42: %v", req)
					}
					return &kv.GetResponse{Record: &kv.Record{Key: req.GetRequest().GetKey(), Value: []byte("receipt")}}, nil
				},
				apply: func(req *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
					dispatches.Add(1)
					if txn := req.GetTransaction(); txn.GetCoordinatorId() != "sdk-test" ||
						txn.GetKeyspace() != "ks-42" || req.GetRequest().GetKeyspace() != "ks-42" ||
						txn.GetStartTs() != 0 || len(txn.GetAttemptId()) != 16 || req.GetMinAfterTs() != 0 {
						t.Errorf("unexpected direct Apply: %v", req)
					}
					applied.Store(req.GetTransaction())
					panic(http.ErrAbortHandler) // Drop the whole reply after dispatch.
				},
				status: func(req *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
					reconciliations.Add(1)
					if !proto.Equal(req.GetTransaction(), applied.Load()) {
						t.Errorf("outcome lookup changed transaction: %v", req)
					}
					if !canReadDecision {
						return nil, connect.NewError(connect.CodeUnavailable, errors.New("primary temporarily unavailable"))
					}
					return &cluster.PrimaryStatus{OnePhaseResult: result}, nil
				},
			}
			seed := pki.seed(t, 1, store.handler())
			store.route.Store(testShard(seed))
			var observedApply []sdk.Event
			client := pki.client(t, func(event sdk.Event) {
				if event.Kind == sdk.EventApply {
					observedApply = append(observedApply, event)
				}
			}, seed)
			space, err := client.Keyspace("ks-42")
			if err != nil {
				t.Fatal(err)
			}
			input := applyReceipt()
			output, err := space.Apply(t.Context(), input)
			if canReadDecision {
				if err != nil || !proto.Equal(output, result) {
					t.Fatalf("reconciled Apply = %v, %v", output, err)
				}
			} else if !errors.Is(err, sdk.ErrUnknownCommit) {
				t.Fatalf("unresolved Apply error = %v", err)
			}
			if input.Keyspace != "" || dispatches.Load() != 1 || reconciliations.Load() == 0 {
				t.Fatalf("request mutated or replayed: keyspace=%q dispatches=%d reconciliations=%d",
					input.Keyspace, dispatches.Load(), reconciliations.Load())
			}
			want := "ok"
			if !canReadDecision {
				want = "unknown_commit"
			}
			if len(observedApply) != 1 || observedApply[0].Operation != "1pc" || observedApply[0].Outcome != want {
				t.Fatalf("Apply observations = %+v, want one 1pc %s", observedApply, want)
			}
			record, err := space.Get(t.Context(), &kv.GetRequest{Key: input.Mutations[0].Key})
			if err != nil || string(record.GetRecord().GetValue()) != "receipt" {
				t.Fatalf("direct receipt = %v, %v", record, err)
			}
		})
	}
}

func TestSingleShardRetryAdviceIsNotADispatch(t *testing.T) {
	pki := newTestPKI(t)
	var calls atomic.Int32
	store := &testStore{apply: func(*cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
		calls.Add(1)
		return &cluster.ApplyResponse{Result: &cluster.ApplyResponse_Retry{Retry: new(cluster.OnePhaseRetry)}}, nil
	}}
	seed := pki.seed(t, 1, store.handler())
	store.route.Store(testShard(seed))
	var advice, restarts, repeatedRPCs int
	client := pki.client(t, func(event sdk.Event) {
		switch event.Kind {
		case sdk.EventStoreRPC:
			if event.Operation == "apply" && event.Outcome == "retry" {
				advice++
			}
		case sdk.EventTransactionRetry:
			if event.Operation != "1pc" || event.Outcome != "restart_1pc" {
				t.Errorf("unexpected transaction retry: %+v", event)
			}
			restarts++
		case sdk.EventStoreRPCRetry:
			repeatedRPCs++
		}
	}, seed)
	space, err := client.Keyspace(sdk.DefaultKeyspace)
	if err != nil {
		t.Fatal(err)
	}
	// The last advice exhausts the attempt limit. Each dispatched Apply
	// started a new transaction, none was a repeat within a routed call.
	if _, err := space.ApplySingleShard(t.Context(), applyReceipt()); err == nil {
		t.Fatal("expected the single-shard attempt limit to stop retries")
	}
	if advice < 2 || advice != int(calls.Load()) || restarts != advice-1 || repeatedRPCs != 0 {
		t.Fatalf("calls=%d advice=%d restarts=%d repeated RPCs=%d", calls.Load(), advice, restarts, repeatedRPCs)
	}
}

func TestApplyDoesNotFollowRedirect(t *testing.T) {
	pki := newTestPKI(t)
	var first, redirected atomic.Int32
	destination := pki.seed(t, 2, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	store := new(testStore)
	delegate := store.handler()
	initial := pki.seed(t, 1, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == clusterv1connect.StoreKVServiceApplyProcedure {
			first.Add(1)
			http.Redirect(w, r, destination.Origin+r.URL.Path, http.StatusTemporaryRedirect)
			return
		}
		delegate.ServeHTTP(w, r)
	}))
	store.route.Store(testShard(initial))
	client := pki.client(t, nil, initial, destination)
	space, err := client.Keyspace(sdk.DefaultKeyspace)
	if err != nil {
		t.Fatal(err)
	}
	_, err = space.Apply(t.Context(), applyReceipt())
	if !errors.Is(err, sdk.ErrUnknownCommit) || first.Load() != 1 || redirected.Load() != 0 {
		t.Fatalf("redirect replay or uncertainty mismatch: %v (%d, %d)", err, first.Load(), redirected.Load())
	}
}

func TestTypedFailureSurvivesAndKeyspaceIsChecked(t *testing.T) {
	pki := newTestPKI(t)
	detail, err := connect.NewErrorDetail(&kv.ErrorDetail{Reason: kv.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT})
	if err != nil {
		t.Fatal(err)
	}
	var dispatches atomic.Int32
	store := &testStore{apply: func(*cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
		dispatches.Add(1)
		err := connect.NewError(connect.CodeAborted, errors.New("concurrent write"))
		err.AddDetail(detail)
		err.Meta().Set("Hitch-Test-Store", "preserved")
		return nil, err
	}}
	seed := pki.seed(t, 1, store.handler())
	store.route.Store(testShard(seed))
	client := pki.client(t, nil, seed)
	var nilSpace *sdk.Keyspace
	if nilSpace.Name() != "" {
		t.Fatalf("nil Keyspace.Name() = %q, want empty", nilSpace.Name())
	}
	for _, invalid := range []string{"", "-bad", ".bad", "_bad", "/bad", "bad space", "bad:1", "bad=1", "bad,1", string([]byte{'a', 0, 'b'})} {
		if sdk.ValidKeyspace(invalid) {
			t.Fatalf("ValidKeyspace(%q) = true, want false", invalid)
		}
		var rpcErr *sdk.RPCError
		if _, err := client.Keyspace(invalid); !errors.As(err, &rpcErr) || rpcErr.Code != connect.CodeInvalidArgument || connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("invalid Keyspace %q returned %v, want *RPCError with CodeInvalidArgument", invalid, err)
		}
	}
	for _, valid := range []string{"0", "a", "A", "a-", "a.", "a_", "a/", "app/v2", sdk.DefaultKeyspace} {
		if !sdk.ValidKeyspace(valid) {
			t.Fatalf("ValidKeyspace(%q) = false, want true", valid)
		}
	}
	space, err := client.Keyspace("ks-9")
	if err != nil {
		t.Fatal(err)
	}
	if space.Name() != "ks-9" {
		t.Fatalf("space.Name() = %q, want ks-9", space.Name())
	}
	if _, err := space.Apply(t.Context(), &kv.ApplyRequest{Keyspace: "ks-16"}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("mismatched Keyspace returned %v", err)
	}
	if _, err := space.Apply(t.Context(), nil); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("nil request returned %v", err)
	}
	_, err = space.Apply(t.Context(), applyReceipt())
	var typed *sdk.RPCError
	var wire *connect.Error
	if !errors.Is(err, sdk.ErrTransactionConflict) || errors.Is(err, sdk.ErrUnknownCommit) ||
		!errors.As(err, &typed) || typed.Code != connect.CodeAborted || !errors.As(err, &wire) ||
		errors.Unwrap(err) != wire || len(wire.Details()) != 1 || wire.Meta().Get("Hitch-Test-Store") != "preserved" {
		t.Fatalf("SDK discarded the Store failure: %v", err)
	}
	if dispatches.Load() != 1 {
		t.Fatalf("got %d Store dispatches, want 1", dispatches.Load())
	}
}

func TestCatalogFailureBeforeApplyIsDefinitive(t *testing.T) {
	pki := newTestPKI(t)
	store := new(testStore)
	seed := pki.seed(t, 1, store.handler())
	client := pki.client(t, nil, seed)
	space, err := client.Keyspace("ks-9")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err = space.Apply(ctx, applyReceipt())
	if connect.CodeOf(err) != connect.CodeDeadlineExceeded && connect.CodeOf(err) != connect.CodeUnavailable || errors.Is(err, sdk.ErrUnknownCommit) {
		t.Fatalf("failed placement lookup before Apply returned %v", err)
	}
}

func TestPingChecksCatalogEvenWithCachedRoute(t *testing.T) {
	pki := newTestPKI(t)
	store := &testStore{get: func(req *cluster.GetRequest) (*kv.GetResponse, error) {
		return &kv.GetResponse{Record: &kv.Record{Key: req.GetRequest().GetKey(), Value: []byte("existing record")}}, nil
	}}
	seed := pki.seed(t, 1, store.handler())
	store.route.Store(testShard(seed))
	client := pki.client(t, nil, seed)
	space, err := client.Keyspace(sdk.DefaultKeyspace)
	if err != nil {
		t.Fatal(err)
	}
	request := &kv.GetRequest{Key: []byte("cached")}
	if _, err := space.Get(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	store.route.Store(nil)
	if err := client.Ping(t.Context()); err == nil {
		t.Fatal("Ping served a cached route while Catalog was unavailable")
	}
	result, err := space.Get(t.Context(), request)
	if err != nil || string(result.GetRecord().GetValue()) != "existing record" {
		t.Fatalf("failed Ping prevented cached Get: %v, %v", result, err)
	}
}

func TestGetUsesLeaderHintAndRefreshesStaleTarget(t *testing.T) {
	pki := newTestPKI(t)
	readViewChanged, err := connect.NewErrorDetail(&kv.ErrorDetail{Reason: kv.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED})
	if err != nil {
		t.Fatal(err)
	}
	var firstReads, secondReads atomic.Int32
	first, second := new(testStore), new(testStore)
	reject := func(reason cluster.RoutingFailureReason, route *cluster.ShardRoute) error {
		detail, err := connect.NewErrorDetail(&cluster.RoutingFailure{Reason: reason, RouteHint: route})
		if err != nil {
			return err
		}
		failure := connect.NewError(connect.CodeFailedPrecondition, errors.New(reason.String()))
		failure.AddDetail(detail)
		return failure
	}
	first.get = func(req *cluster.GetRequest) (*kv.GetResponse, error) {
		firstReads.Add(1)
		current := first.route.Load()
		if !proto.Equal(req.GetTarget(), current.Target) {
			return nil, reject(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, current)
		}
		if current.Target.RangeEpoch == 1 {
			hint := proto.CloneOf(current)
			hint.LeaderReplicaId = 3
			return nil, reject(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER, hint)
		}
		return &kv.GetResponse{Record: &kv.Record{Key: req.GetRequest().GetKey(), Value: []byte("new owner")}}, nil
	}
	second.get = func(req *cluster.GetRequest) (*kv.GetResponse, error) {
		secondReads.Add(1)
		current := first.route.Load()
		if !proto.Equal(req.GetTarget(), current.Target) {
			return nil, reject(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, current)
		}
		failure := connect.NewError(connect.CodeAborted, errors.New("read view changed"))
		failure.AddDetail(readViewChanged)
		return nil, failure
	}
	a, b := pki.seed(t, 1, first.handler()), pki.seed(t, 2, second.handler())
	learner := pki.seed(t, 3, (&testStore{get: func(*cluster.GetRequest) (*kv.GetResponse, error) {
		return nil, connect.NewError(connect.CodeInternal, errors.New("read dispatched to learner"))
	}}).handler())
	initial := testShard(a)
	initial.Replicas[0].ReplicaId, initial.LeaderReplicaId = 2, 2
	initial.Replicas = append(initial.Replicas, &cluster.ShardReplica{
		ReplicaId: 3, Store: &cluster.StoreEndpoint{StoreId: b.StoreID, Origin: b.Origin},
	}, &cluster.ShardReplica{
		ReplicaId: 1, Store: &cluster.StoreEndpoint{StoreId: learner.StoreID, Origin: learner.Origin}, Learner: true,
	})
	first.route.Store(initial)
	refreshes := 0
	var repeated []string
	client := pki.client(t, func(event sdk.Event) {
		if event.Kind == sdk.EventRouteRefresh {
			refreshes++
		}
		if event.Kind == sdk.EventStoreRPCRetry {
			repeated = append(repeated, event.Operation+"/"+event.Outcome)
		}
	}, a, b, learner)
	space, err := client.Keyspace(sdk.DefaultKeyspace)
	if err != nil {
		t.Fatal(err)
	}
	request := &kv.GetRequest{Key: []byte("routed")}
	_, err = space.Get(t.Context(), request)
	if !errors.Is(err, sdk.ErrReadViewChanged) ||
		firstReads.Load() != 1 || secondReads.Load() != 1 || refreshes != 1 {
		t.Fatalf("read after leader rejection = %v (replica reads %d/%d, refreshes %d)",
			err, firstReads.Load(), secondReads.Load(), refreshes)
	}
	fresh := proto.CloneOf(initial)
	fresh.Target.RangeEpoch++
	first.route.Store(fresh)
	got, err := space.Get(t.Context(), request)
	if err != nil || string(got.GetRecord().GetValue()) != "new owner" ||
		firstReads.Load() != 2 || secondReads.Load() != 2 || refreshes != 2 {
		t.Fatalf("read after stale target = %v, %v (replica reads %d/%d, refreshes %d)",
			got, err, firstReads.Load(), secondReads.Load(), refreshes)
	}
	if !slices.Equal(repeated, []string{"get/read_view_changed", "get/ok"}) {
		t.Fatalf("Store RPC retries after NotLeader and stale target = %v", repeated)
	}
}

func TestReadContextErrorsRemainTyped(t *testing.T) {
	space, err := newTestPKI(t).client(t, nil).Keyspace(sdk.DefaultKeyspace)
	if err != nil {
		t.Fatal(err)
	}
	expired, finish := context.WithTimeout(t.Context(), 0)
	defer finish()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		ctx  context.Context
		code connect.Code
	}{
		{expired, connect.CodeDeadlineExceeded},
		{canceled, connect.CodeCanceled},
	} {
		_, err := space.Get(test.ctx, &kv.GetRequest{Key: []byte("timed")})
		var typed *sdk.RPCError
		if !errors.Is(err, test.ctx.Err()) || !errors.As(err, &typed) ||
			typed.Code != test.code || connect.CodeOf(err) != test.code {
			t.Errorf("Get with %v = %v, want SDK and Connect code %s wrapping the context error", test.ctx.Err(), err, test.code)
		}
	}
}

func TestBatchGetCannotReturnUnvalidatedResultsWhenCoordinatorUnavailable(t *testing.T) {
	pki := newTestPKI(t)
	var store *testStore
	var seed sdk.SeedStore
	split := []byte("ks-7\x00m")
	store = &testStore{
		lookup: func(pos []byte) (*cluster.ShardRoute, error) {
			left := testShard(seed)
			left.Range.End = split
			if string(pos) < string(split) {
				return left, nil
			}
			right := testShard(seed)
			right.Target.ShardId = 3
			right.Range.Start = split
			return right, nil
		},
		batchGet: func(req *cluster.BatchGetRequest) (*kv.BatchGetResponse, error) {
			results := make([]*kv.BatchGetResult, len(req.GetRequest().GetKeys()))
			for i, k := range req.GetRequest().GetKeys() {
				if string(k) == "missing" {
					results[i] = &kv.BatchGetResult{}
					continue
				}
				results[i] = &kv.BatchGetResult{
					Record: &kv.Record{
						Key:      append([]byte(nil), k...),
						Value:    append([]byte("val:"), k...),
						Revision: []byte("rev"),
					},
				}
			}
			return &kv.BatchGetResponse{Results: results, ReadView: []byte("rv")}, nil
		},
	}
	seed = pki.seed(t, 1, store.handler())
	client := pki.client(t, nil, seed)
	space, err := client.Keyspace("ks-7")
	if err != nil {
		t.Fatal(err)
	}
	// The fixture implements per-shard reads but has no timestamp service
	// for validating a consistent cross-shard result.
	response, err := space.BatchGet(t.Context(), &kv.BatchGetRequest{Keys: [][]byte{[]byte("a"), []byte("z")}})
	if response != nil || connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("cross-shard BatchGet returned %v", err)
	}
	gotResults, err := space.BatchGetKeys(t.Context(), [][]byte{[]byte("z"), []byte("a"), []byte("missing"), []byte("z")})
	if err != nil || len(gotResults) != 4 {
		t.Fatalf("BatchGetKeys across shards = len(%d), err=%v", len(gotResults), err)
	}
	if string(gotResults[0].GetRecord().GetValue()) != "val:z" ||
		string(gotResults[1].GetRecord().GetValue()) != "val:a" ||
		gotResults[2].GetRecord() != nil ||
		string(gotResults[3].GetRecord().GetValue()) != "val:z" {
		t.Fatalf("unexpected BatchGetKeys ordering/values: %+v", gotResults)
	}
	gotResults[0].Record.Value[0] = 'X'
	if string(gotResults[3].GetRecord().GetValue()) != "val:z" {
		t.Fatalf("duplicate input key results aliased backing Record slice: %q", gotResults[3].GetRecord().GetValue())
	}
	_, err = space.ApplySingleShard(t.Context(), &kv.ApplyRequest{
		Mutations: []*kv.Mutation{sdk.PutMutation([]byte("a"), []byte("1")), sdk.DeleteMutation([]byte("z"))},
	})
	if !errors.Is(err, sdk.ErrCrossShard) || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("cross-shard ApplySingleShard returned %v", err)
	}
	if _, err := space.ApplyMutations(t.Context(), []*kv.Mutation{
		sdk.PutMutation([]byte("dup"), []byte("1")),
		sdk.PutMutation([]byte("dup"), []byte("2")),
	}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("duplicate key ApplyMutations returned %v", err)
	}
}

func TestCatalogFailoverChecksStoreIdentityAndRotatesCredentials(t *testing.T) {
	pki := newTestPKI(t)
	var wrongIdentityRequests atomic.Int32
	wrong := pki.serve(t, "store", "10", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wrongIdentityRequests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	store := new(testStore)
	delegate := store.handler()
	var serial atomic.Int64
	seed := pki.seed(t, 2, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serial.Store(r.TLS.PeerCertificates[0].SerialNumber.Int64())
		delegate.ServeHTTP(w, r)
	}))
	store.route.Store(testShard(seed))
	var repeated []string
	client := pki.client(t, func(event sdk.Event) {
		if event.Kind == sdk.EventStoreRPCRetry {
			repeated = append(repeated, event.Operation+"/"+event.Outcome)
		}
	}, sdk.SeedStore{StoreID: 1, Origin: wrong.URL}, seed)
	if err := client.Ping(t.Context()); err != nil || wrongIdentityRequests.Load() != 0 || serial.Load() == 0 {
		t.Fatalf("Catalog failover did not enforce exact Store mTLS identity: %v (%d, %d)",
			err, wrongIdentityRequests.Load(), serial.Load())
	}
	if err := client.UpdateCredentials(pki.credentials(t, "another-identity")); err == nil {
		t.Fatal("rotation unexpectedly changed coordinator identity")
	}
	serverOnly := sdk.Credentials{
		Certificate: pki.mint(t, "coordinator", "sdk-test", x509.ExtKeyUsageServerAuth),
		RootCAs:     pki.pool,
	}
	oldSerial := serial.Load()
	if err := client.UpdateCredentials(serverOnly); err == nil {
		t.Fatal("rotation unexpectedly accepted a server-only certificate")
	}
	if err := client.Ping(t.Context()); err != nil || serial.Load() != oldSerial {
		t.Fatalf("failed rotation changed the active certificate: %v (%d)", err, serial.Load())
	}
	rotated := pki.credentials(t, "sdk-test")
	leaf, err := x509.ParseCertificate(rotated.Certificate.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := client.UpdateCredentials(rotated); err != nil {
		t.Fatal(err)
	}
	if err := client.Ping(t.Context()); err != nil || serial.Load() != leaf.SerialNumber.Int64() {
		t.Fatalf("Catalog request used previous certificate after rotation: %v (%d)", err, serial.Load())
	}
	if !slices.Equal(repeated, []string{"lookup_shard/ok"}) {
		t.Fatalf("seed failover dispatches = %v", repeated)
	}
}
