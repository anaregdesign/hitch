package sdk_test

import (
	"bytes"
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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
)

type testPKI struct {
	ca     *x509.Certificate
	key    ed25519.PrivateKey
	pool   *x509.CertPool
	serial int64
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

func (p *testPKI) serve(t *testing.T, role string, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: p.pool,
		Certificates: []tls.Certificate{p.mint(t, role, "test", x509.ExtKeyUsageServerAuth)},
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

func (p *testPKI) client(t *testing.T, origins ...string) *sdk.Client {
	t.Helper()
	client, err := sdk.NewClient(sdk.Config{
		Origins: origins, Certificate: p.mint(t, "client", "sdk-test", x509.ExtKeyUsageClientAuth),
		RootCAs: p.pool, AttemptTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

type testService struct {
	kvv1connect.UnimplementedKVServiceHandler
	get      func(*kv.GetRequest) (*kv.GetResponse, error)
	batchGet func(*kv.BatchGetRequest) (*kv.BatchGetResponse, error)
	apply    func(*kv.ApplyRequest) (*kv.ApplyResponse, error)
}

func (s testService) Get(_ context.Context, req *connect.Request[kv.GetRequest]) (*connect.Response[kv.GetResponse], error) {
	response, err := s.get(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(response), nil
}

func (s testService) BatchGet(_ context.Context, req *connect.Request[kv.BatchGetRequest]) (*connect.Response[kv.BatchGetResponse], error) {
	response, err := s.batchGet(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(response), nil
}

func (s testService) Apply(_ context.Context, req *connect.Request[kv.ApplyRequest]) (*connect.Response[kv.ApplyResponse], error) {
	response, err := s.apply(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(response), nil
}

func (s testService) handler() http.Handler {
	_, handler := kvv1connect.NewKVServiceHandler(s)
	return handler
}

func TestLostApplyIsOneDispatchAndReadsFailOver(t *testing.T) {
	pki := newTestPKI(t)
	var primaryApplies, backupApplies, backupReads atomic.Int32
	var committed atomic.Bool
	get := func(req *kv.GetRequest) (*kv.GetResponse, error) {
		if req.KeyspaceId != 42 {
			t.Errorf("wire Keyspace is %d, want 42", req.KeyspaceId)
		}
		response := &kv.GetResponse{}
		if committed.Load() {
			response.Record = &kv.Record{Key: req.Key, Value: []byte("receipt")}
		}
		return response, nil
	}
	primary := pki.serve(t, "gateway", testService{
		get: get,
		apply: func(req *kv.ApplyRequest) (*kv.ApplyResponse, error) {
			primaryApplies.Add(1)
			if req.KeyspaceId != 42 || req.Mutations[0].GetPutValue() == nil {
				t.Errorf("unexpected Apply on wire: %v", req)
			}
			committed.Store(true)
			panic(http.ErrAbortHandler) // Drop the whole response after dispatch.
		},
	}.handler())
	backup := pki.serve(t, "gateway", testService{
		get: func(req *kv.GetRequest) (*kv.GetResponse, error) {
			backupReads.Add(1)
			return get(req)
		},
		apply: func(*kv.ApplyRequest) (*kv.ApplyResponse, error) {
			backupApplies.Add(1)
			return nil, connect.NewError(connect.CodeInternal, errors.New("unexpected Apply replay"))
		},
	}.handler())
	client := pki.client(t, primary.URL, backup.URL)
	space, err := client.Keyspace(42)
	if err != nil {
		t.Fatal(err)
	}
	receipt := []byte("receipts/9")
	before, err := space.Get(t.Context(), &kv.GetRequest{Key: receipt})
	if err != nil || before.GetRecord() != nil {
		t.Fatalf("initial read returned %v (%v)", before, err)
	}
	apply := &kv.ApplyRequest{
		Checks:    []*kv.Check{{Key: receipt, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
		Mutations: []*kv.Mutation{{Key: receipt, Operation: &kv.Mutation_PutValue{PutValue: []byte("receipt")}}},
	}
	if _, err := space.Apply(t.Context(), apply); !errors.Is(err, sdk.ErrUnknownCommit) {
		t.Fatalf("lost Apply response should leave an unknown outcome: %v", err)
	}
	if apply.KeyspaceId != 0 || primaryApplies.Load() != 1 || backupApplies.Load() != 0 {
		t.Fatalf("Apply request mutated or replayed: id=%d primary=%d backup=%d", apply.KeyspaceId, primaryApplies.Load(), backupApplies.Load())
	}
	primary.Close()
	after, err := space.Get(t.Context(), &kv.GetRequest{Key: receipt})
	if err != nil || !bytes.Equal(after.GetRecord().GetValue(), []byte("receipt")) || backupReads.Load() != 1 {
		t.Fatalf("did not read the committed receipt at the backup Gateway: %v (%v)", after, err)
	}
}

func TestApplyDoesNotFollowRedirect(t *testing.T) {
	pki := newTestPKI(t)
	var redirected, first atomic.Int32
	destination := pki.serve(t, "gateway", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	initial := pki.serve(t, "gateway", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first.Add(1)
		http.Redirect(w, r, destination.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	client := pki.client(t, initial.URL, destination.URL)
	space, err := client.Keyspace(1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = space.Apply(t.Context(), &kv.ApplyRequest{})
	if !errors.Is(err, sdk.ErrUnknownCommit) || first.Load() != 1 || redirected.Load() != 0 {
		t.Fatalf("redirect dispatched more than once or did not preserve uncertainty: %v (%d, %d)", err, first.Load(), redirected.Load())
	}
}

func TestTypedFailureSurvivesAndKeyspaceIsChecked(t *testing.T) {
	pki := newTestPKI(t)
	detail, err := connect.NewErrorDetail(&kv.ErrorDetail{Reason: kv.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT})
	if err != nil {
		t.Fatal(err)
	}
	var dispatches atomic.Int32
	server := pki.serve(t, "gateway", testService{
		apply: func(*kv.ApplyRequest) (*kv.ApplyResponse, error) {
			dispatches.Add(1)
			err := connect.NewError(connect.CodeAborted, errors.New("concurrent write"))
			err.AddDetail(detail)
			return nil, err
		},
	}.handler())
	client := pki.client(t, server.URL)
	if _, err := client.Keyspace(0); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("zero Keyspace returned %v", err)
	}
	space, err := client.Keyspace(9)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := space.Apply(t.Context(), &kv.ApplyRequest{KeyspaceId: 16}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("mismatched Keyspace returned %v", err)
	}
	if _, err := space.Apply(t.Context(), nil); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("nil request returned %v", err)
	}
	_, err = space.Apply(t.Context(), &kv.ApplyRequest{})
	var typed *sdk.RPCError
	var wire *connect.Error
	if !errors.Is(err, sdk.ErrTransactionConflict) || errors.Is(err, sdk.ErrUnknownCommit) ||
		!errors.As(err, &typed) || typed.Code != connect.CodeAborted || !errors.As(err, &wire) || len(wire.Details()) != 1 {
		t.Fatalf("SDK discarded the public Connect failure: %v", err)
	}
	if dispatches.Load() != 1 {
		t.Fatalf("got %d public dispatches, want 1", dispatches.Load())
	}
}

func TestReadFailoverRejectsCertificateFromWrongRole(t *testing.T) {
	pki := newTestPKI(t)
	var wrongRoleRequests atomic.Int32
	untrusted := pki.serve(t, "store", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wrongRoleRequests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	wanted := []byte("read via the Gateway")
	valid := pki.serve(t, "gateway", testService{
		get: func(req *kv.GetRequest) (*kv.GetResponse, error) {
			return &kv.GetResponse{Record: &kv.Record{Key: req.Key, Value: wanted}}, nil
		},
	}.handler())
	client := pki.client(t, untrusted.URL, valid.URL)
	space, err := client.Keyspace(7)
	if err != nil {
		t.Fatal(err)
	}
	response, err := space.Get(t.Context(), &kv.GetRequest{Key: []byte("key")})
	if err != nil || !bytes.Equal(response.GetRecord().GetValue(), wanted) || wrongRoleRequests.Load() != 0 {
		t.Fatalf("Gateway role verification or failover failed: %v (%v)", response, err)
	}
}

func TestBatchGetDoesNotFailOverOnCrossShardError(t *testing.T) {
	pki := newTestPKI(t)
	crossShard, err := connect.NewErrorDetail(&kv.ErrorDetail{Reason: kv.ErrorReason_ERROR_REASON_CROSS_SHARD})
	if err != nil {
		t.Fatal(err)
	}
	first := pki.serve(t, "gateway", testService{
		batchGet: func(req *kv.BatchGetRequest) (*kv.BatchGetResponse, error) {
			if req.KeyspaceId != 7 || len(req.Keys) != 2 {
				t.Errorf("unexpected BatchGet on wire: %v", req)
			}
			err := connect.NewError(connect.CodeFailedPrecondition, errors.New("cross-shard read batch"))
			err.AddDetail(crossShard)
			return nil, err
		},
	}.handler())
	var backupRequests atomic.Int32
	second := pki.serve(t, "gateway", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupRequests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	client := pki.client(t, first.URL, second.URL)
	space, err := client.Keyspace(7)
	if err != nil {
		t.Fatal(err)
	}
	_, err = space.BatchGet(t.Context(), &kv.BatchGetRequest{Keys: [][]byte{[]byte("a"), []byte("z")}})
	if !errors.Is(err, sdk.ErrCrossShard) || connect.CodeOf(err) != connect.CodeFailedPrecondition ||
		backupRequests.Load() != 0 {
		t.Fatalf("BatchGet retried an authoritative cross-shard response: %v (%d)", err, backupRequests.Load())
	}
}
