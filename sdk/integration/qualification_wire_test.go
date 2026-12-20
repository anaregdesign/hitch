package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

type storeDispatch struct {
	Store     uint64 `json:"store"`
	Procedure string `json:"procedure"`
	Caller    string `json:"caller"`
	Serial    string `json:"serial"`
	Start     uint64 `json:"start_ts"`
	Forwarded bool   `json:"forwarded"`
	Outcome   string `json:"outcome,omitempty"`
	ReplyLost bool   `json:"reply_lost,omitempty"`

	ref *cluster.TxnRef
}

// A 1PC attempt uses a random ID and a zero timestamp. The timestamp
// alone identifies only the 2PC path. Never collapse distinct attempts.
type attemptKey struct {
	coordinator string
	start       uint64
	attempt     string
}

func (d storeDispatch) identity() attemptKey {
	return attemptKey{d.ref.CoordinatorId, d.ref.StartTs, string(d.ref.AttemptId)}
}

type wireCut struct {
	key       []byte
	procedure string
	before    bool
	hold      chan struct{}
	reached   chan storeDispatch
}

// The loopback bridge gives host processes access to the Compose Stores.
// Only advertised origins change; ranges, incarnation and decisions come from
// the Stores. Each hop authenticates with the fixture's original identities.
type qualificationWire struct {
	origins map[uint64]string
	mu      sync.Mutex
	events  []*storeDispatch
	cut     *wireCut
}

func backendOrigin(id uint64) string { return fmt.Sprintf("https://127.0.0.1:%d", 18440+id) }

func (f *releaseFixture) startWire() *qualificationWire {
	t := f.t
	t.Helper()
	wire := &qualificationWire{origins: make(map[uint64]string, 4)}
	dir := filepath.Dir(f.env)
	clients := make(map[string]*http.Transport)
	for _, file := range []string{"coordinator", "coordinator-1", "coordinator-2"} {
		cert := loadCertificate(t, filepath.Join(dir, file))
		transport := newFixtureTransport(f.roots, cert)
		clients[string(cert.Leaf.Raw)] = transport
		t.Cleanup(transport.CloseIdleConnections)
	}
	for id := uint64(1); id <= 4; id++ {
		destination := &url.URL{Scheme: "https", Host: fmt.Sprintf("127.0.0.1:%d", 18440+id)}
		mux := http.NewServeMux()
		mux.Handle("/", &httputil.ReverseProxy{Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(destination)
		}, Transport: fixtureRelay{}})
		attachWire(wire, mux, id, func() string { return backendOrigin(id) })
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			uri := r.TLS.PeerCertificates[0].URIs
			if len(uri) != 1 || clients[string(r.TLS.PeerCertificates[0].Raw)] == nil {
				http.Error(w, "qualification bridge requires a fixture coordinator", http.StatusForbidden)
				return
			}
			caller := uri[0].String()
			ctx := context.WithValue(r.Context(), fixturePeerKey{}, wirePeer{caller: caller, transport: clients[string(r.TLS.PeerCertificates[0].Raw)], serial: r.TLS.PeerCertificates[0].SerialNumber.String()})
			mux.ServeHTTP(w, r.WithContext(ctx))
		}))
		server.EnableHTTP2 = true
		server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert,
			ClientCAs: f.roots, Certificates: []tls.Certificate{loadCertificate(t, filepath.Join(dir, fmt.Sprintf("store-%d", id)))}}
		server.StartTLS()
		t.Cleanup(server.Close)
		wire.origins[id] = server.URL
	}
	return wire
}

type fixtureRelay struct{}

func (r fixtureRelay) RoundTrip(req *http.Request) (*http.Response, error) {
	return wireHTTP(req.Context()).Transport.RoundTrip(req)
}

type fixturePeerKey struct{}

func attachWire(w *qualificationWire, mux *http.ServeMux, id uint64, origin func() string) {
	lookup := clusterv1connect.PlacementServiceLookupShardProcedure
	wireRPC(mux, lookup, func(ctx context.Context, req *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
		client := clusterv1connect.NewPlacementServiceClient(wireHTTP(ctx), origin())
		reply, err := client.LookupShard(ctx, req)
		if err == nil {
			w.rewriteRoute(reply.Msg.Route)
		}
		return reply, err
	})
	apply := clusterv1connect.StoreKVServiceApplyProcedure
	wireRPC(mux, apply, func(ctx context.Context, req *connect.Request[cluster.ApplyRequest]) (*connect.Response[cluster.ApplyResponse], error) {
		client := clusterv1connect.NewStoreKVServiceClient(wireHTTP(ctx), origin())
		return traceRPC(ctx, w, id, apply, req.Msg.Transaction, req, client.Apply, func(r *cluster.ApplyResponse) string {
			switch {
			case r.GetResponse().GetApplied() != nil:
				return "applied"
			case r.GetResponse().GetConditionFailed() != nil:
				return "condition_failed"
			case r.GetRetry() != nil:
				return "retry"
			default:
				return "invalid"
			}
		})
	})
	prewrite := clusterv1connect.TransactionServicePrewriteProcedure
	wireRPC(mux, prewrite, func(ctx context.Context, req *connect.Request[cluster.PrewriteRequest]) (*connect.Response[cluster.PrewriteResponse], error) {
		client := clusterv1connect.NewTransactionServiceClient(wireHTTP(ctx), origin())
		procedure := prewrite + "/secondary"
		if req.Msg.Primary != nil {
			procedure = prewrite + "/primary"
		}
		return traceRPC(ctx, w, id, procedure, req.Msg.Transaction, req, client.Prewrite, func(r *cluster.PrewriteResponse) string {
			if r.GetPrepared() != nil {
				return "prepared"
			}
			return "condition_failed"
		})
	})
	finish := clusterv1connect.TransactionServiceFinishPrimaryProcedure
	wireRPC(mux, finish, func(ctx context.Context, req *connect.Request[cluster.FinishPrimaryRequest]) (*connect.Response[cluster.FinishPrimaryResponse], error) {
		client := clusterv1connect.NewTransactionServiceClient(wireHTTP(ctx), origin())
		procedure := finish + "/rollback"
		if req.Msg.GetCommit() != nil {
			procedure = finish + "/commit"
		}
		return traceRPC(ctx, w, id, procedure, req.Msg.Transaction, req, client.FinishPrimary,
			func(r *cluster.FinishPrimaryResponse) string { return primaryOutcome(r.GetStatus()) })
	})
	status := clusterv1connect.TransactionServiceGetPrimaryStatusProcedure
	wireRPC(mux, status, func(ctx context.Context, req *connect.Request[cluster.GetPrimaryStatusRequest]) (*connect.Response[cluster.GetPrimaryStatusResponse], error) {
		client := clusterv1connect.NewTransactionServiceClient(wireHTTP(ctx), origin())
		return traceRPC(ctx, w, id, status, req.Msg.Transaction, req, client.GetPrimaryStatus,
			func(r *cluster.GetPrimaryStatusResponse) string { return primaryOutcome(r.GetStatus()) })
	})
}

func wireHTTP(ctx context.Context) *http.Client {
	return &http.Client{Transport: fixtureRelayTransport{ctx.Value(fixturePeerKey{}).(wirePeer).transport}}
}

type fixtureRelayTransport struct{ *http.Transport }

func (t fixtureRelayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req.GetBody = nil
	return t.Transport.RoundTrip(req)
}

type wirePeer struct {
	caller    string
	serial    string
	transport *http.Transport
}

func wireRPC[Req, Resp any](mux *http.ServeMux, procedure string,
	call func(context.Context, *connect.Request[Req]) (*connect.Response[Resp], error),
) {
	handler := connect.NewUnaryHandler(procedure, call, connect.WithReadMaxBytes(8<<20))
	mux.Handle(procedure, handler)
}

func traceRPC[Req, Resp any](ctx context.Context, wire *qualificationWire, id uint64, procedure string, ref *cluster.TxnRef,
	req *connect.Request[Req], forward func(context.Context, *connect.Request[Req]) (*connect.Response[Resp], error),
	outcome func(*Resp) string,
) (*connect.Response[Resp], error) {
	if ref == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("missing fixture transaction reference"))
	}
	peer := ctx.Value(fixturePeerKey{}).(wirePeer)
	dispatch := &storeDispatch{Store: id, Procedure: procedure, Caller: peer.caller, Serial: peer.serial,
		Start: ref.StartTs, ref: proto.CloneOf(ref)}
	wire.mu.Lock()
	cut := wire.cut
	if cut != nil && (cut.procedure != procedure || !bytes.Equal(cut.key, ref.PrimaryKey)) {
		cut = nil
	}
	if cut != nil && cut.before {
		wire.cut = nil
	}
	dispatch.Forwarded = cut == nil || !cut.before
	wire.events = append(wire.events, dispatch)
	wire.mu.Unlock()
	if !dispatch.Forwarded {
		loseReply(ctx, wire, dispatch, cut, "not_forwarded")
	}
	response, err := forward(ctx, connect.NewRequest(req.Msg))
	if err != nil {
		wire.mu.Lock()
		dispatch.Outcome = connect.CodeOf(err).String()
		var connection *net.OpError
		switch {
		case errors.As(err, &connection) && connection.Op == "dial":
			dispatch.Outcome = "no_connection"
		case routingDetail(err) != nil:
			dispatch.Outcome = "route_rejected"
		}
		wire.mu.Unlock()
		return nil, wire.rewriteHint(err)
	}
	result := outcome(response.Msg)
	wire.mu.Lock()
	dispatch.Outcome = result
	cutHere := cut != nil && wire.cut == cut && (result == "applied" || result == "prepared" || result == "committed")
	if cutHere {
		wire.cut = nil
	}
	wire.mu.Unlock()
	if cutHere {
		loseReply(ctx, wire, dispatch, cut, result)
	}
	return connect.NewResponse(response.Msg), nil
}

func loseReply(ctx context.Context, w *qualificationWire, event *storeDispatch, cut *wireCut, outcome string) {
	w.mu.Lock()
	event.Outcome, event.ReplyLost = outcome, true
	cut.reached <- *event
	w.mu.Unlock()
	if cut.hold != nil {
		select {
		case <-ctx.Done():
		case <-cut.hold:
		}
	}
	panic(http.ErrAbortHandler)
}

func (w *qualificationWire) arm(t *testing.T, key []byte, procedure string, before, hold bool) *wireCut {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cut != nil {
		t.Fatal("wire fault already armed")
	}
	cut := &wireCut{key: key, procedure: procedure, before: before, reached: make(chan storeDispatch, 1)}
	if hold {
		cut.hold = make(chan struct{})
		t.Cleanup(func() { close(cut.hold) })
	}
	w.cut = cut
	return cut
}

func (w *qualificationWire) forKey(key []byte) []storeDispatch {
	w.mu.Lock()
	defer w.mu.Unlock()
	var events []storeDispatch
	for _, event := range w.events {
		if bytes.Equal(event.ref.PrimaryKey, key) {
			events = append(events, *event)
		}
	}
	return events
}

func (w *qualificationWire) rewriteRoute(route *cluster.ShardRoute) {
	for _, replica := range route.GetReplicas() {
		if origin := w.origins[replica.GetStore().GetStoreId()]; origin != "" {
			replica.Store.Origin = origin
		}
	}
}

func (w *qualificationWire) rewriteHint(err error) error {
	hint := routingDetail(err)
	if hint == nil || hint.RouteHint == nil {
		return err
	}
	w.rewriteRoute(hint.RouteHint)
	replacement, detailErr := connect.NewErrorDetail(hint)
	if detailErr != nil {
		return detailErr
	}
	updated := connect.NewError(connect.CodeOf(err), errors.New(err.Error()))
	updated.AddDetail(replacement)
	return updated
}

func routingDetail(err error) *cluster.RoutingFailure {
	var wire *connect.Error
	if errors.As(err, &wire) {
		for _, detail := range wire.Details() {
			value, decodeErr := detail.Value()
			if hint, ok := value.(*cluster.RoutingFailure); decodeErr == nil && ok {
				return hint
			}
		}
	}
	return nil
}

func (w *qualificationWire) seeds() []sdk.SeedStore {
	return []sdk.SeedStore{
		{StoreID: 1, Origin: w.origins[1]},
		{StoreID: 2, Origin: w.origins[2]},
		{StoreID: 3, Origin: w.origins[3]},
	}
}

func (w *qualificationWire) seedEnv() string {
	var entries []string
	for _, seed := range w.seeds() {
		entries = append(entries, fmt.Sprintf("%d=%s", seed.StoreID, seed.Origin))
	}
	return strings.Join(entries, ",")
}

func primaryOutcome(s *cluster.PrimaryStatus) string {
	switch {
	case s.GetOnePhaseResult().GetApplied() != nil, s.GetCommitted() != nil:
		return "committed"
	case s.GetOnePhaseResult().GetConditionFailed() != nil:
		return "condition_failed"
	case s.GetRolledBack() != nil:
		return "rolled_back"
	case s.GetPending() != nil:
		return "pending"
	default:
		return "unknown"
	}
}

func decisionRevision(ref *cluster.TxnRef, status *cluster.PrimaryStatus) string {
	if commit := status.GetCommitted(); commit != nil {
		return fmt.Sprintf("%x%016x", ref.ClusterIncarnation, commit.CommitTs)
	}
	return hex.EncodeToString(status.GetOnePhaseResult().GetApplied().GetRevision())
}
