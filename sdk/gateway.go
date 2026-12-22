package sdk

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"google.golang.org/protobuf/proto"
)

// GatewayConfig accepts public HTTPS origins, including load balancers.
// Additional endpoints must have the same trust and authorization policy.
type GatewayConfig struct {
	Endpoint            string
	AdditionalEndpoints []string
	Credentials         Credentials
	OperationTimeout    time.Duration
}

// NewGatewayClient prepares a lazy mTLS client without Store discovery.
func NewGatewayClient(cfg GatewayConfig) (*Client, error) {
	b, err := newGatewayBackend(cfg, "client")
	if err != nil {
		return nil, err
	}
	return newClient(b, b.timeout), nil
}

type gatewayBackend struct {
	service           kvv1connect.KVServiceClient
	messages          messagingv1connect.MessagingServiceClient
	assignments       messagingv1connect.AssignmentServiceClient
	assignmentBatches messagingv1connect.AssignmentBatchServiceClient
	assignmentWatches messagingv1connect.AssignmentWatchServiceClient
	topics            messagingv1connect.TopicMetadataServiceClient
	sets              messagingv1connect.SubscriptionSetServiceClient
	admin             adminv1connect.MessagingAdminServiceClient
	topicAdmin        adminv1connect.TopicAdminServiceClient
	rawGet            *connect.Client[GetRequest, kv.RawBufferSlot]
	rawBatch          *connect.Client[BatchGetRequest, kv.RawBufferSlot]
	rawScan           *connect.Client[ScanRequest, kv.RawBufferSlot]
	transport         gatewayTransport
	timeout           time.Duration
}

type gatewayTransport struct {
	connections connectionSet
	role, id    string
	hosts       []string
	current     atomic.Pointer[http.Transport]
	preferred   atomic.Uint64
}

func newGatewayBackend(cfg GatewayConfig, role string) (*gatewayBackend, error) {
	if cfg.OperationTimeout < 0 {
		return nil, errors.New("operation timeout must be nonnegative")
	}
	if cfg.OperationTimeout == 0 {
		cfg.OperationTimeout = defaultOperationTimeout
	}
	b := &gatewayBackend{timeout: cfg.OperationTimeout}
	for _, origin := range append([]string{cfg.Endpoint}, cfg.AdditionalEndpoints...) {
		u, err := url.Parse(origin)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/") {
			return nil, errors.New("Gateway endpoint must be an HTTPS origin")
		}
		b.transport.hosts = append(b.transport.hosts, u.Host)
	}
	cred, err := prepareCredentials(cfg.Credentials, role, &b.transport.connections)
	if err != nil {
		return nil, err
	}
	b.transport.role, b.transport.id = role, cred.id
	b.transport.current.Store(cred.gatewayTransport())
	client := &http.Client{Transport: &b.transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	origin := strings.TrimSuffix(cfg.Endpoint, "/")
	opts := []connect.ClientOption{connect.WithCodec(kv.PooledProtoCodec{}), connect.WithReadMaxBytes(kv.MaxMessageBytes + 1024), connect.WithSendMaxBytes(kv.MaxMessageBytes + 1024)}
	if role == "operator" {
		b.admin = adminv1connect.NewMessagingAdminServiceClient(client, origin, opts...)
		b.topicAdmin = adminv1connect.NewTopicAdminServiceClient(client, origin, opts...)
	} else {
		b.service = kvv1connect.NewKVServiceClient(client, origin, opts...)
		b.messages = messagingv1connect.NewMessagingServiceClient(client, origin, opts...)
		b.assignments = messagingv1connect.NewAssignmentServiceClient(client, origin, opts...)
		b.assignmentBatches = messagingv1connect.NewAssignmentBatchServiceClient(client, origin, append(opts, connect.WithReadMaxBytes(8<<20))...)
		b.assignmentWatches = messagingv1connect.NewAssignmentWatchServiceClient(client, origin, opts...)
		b.topics = messagingv1connect.NewTopicMetadataServiceClient(client, origin, opts...)
		b.sets = messagingv1connect.NewSubscriptionSetServiceClient(client, origin, opts...)
		b.rawGet = connect.NewClient[GetRequest, kv.RawBufferSlot](client, origin+kvv1connect.KVServiceGetProcedure, opts...)
		b.rawBatch = connect.NewClient[BatchGetRequest, kv.RawBufferSlot](client, origin+kvv1connect.KVServiceBatchGetProcedure, opts...)
		b.rawScan = connect.NewClient[ScanRequest, kv.RawBufferSlot](client, origin+kvv1connect.KVServiceScanProcedure, opts...)
	}
	return b, nil
}

func (c *storeCredentials) gatewayTransport() *http.Transport {
	return c.newTransport(&tls.Config{MinVersion: tls.VersionTLS13, RootCAs: c.roots, Certificates: []tls.Certificate{c.certificate}, VerifyConnection: func(s tls.ConnectionState) error {
		if len(s.VerifiedChains) > 0 && len(s.VerifiedChains[0]) > 0 {
			if _, ok := hitchIdentity(s.VerifiedChains[0][0], "gateway"); ok {
				return nil
			}
		}
		return errors.New("expected a verified Gateway certificate")
	}})
}

func (t *gatewayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr := t.current.Load()
	if tr == nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errors.New("Hitch client is closed")
	}
	first := t.preferred.Load()
	// Retry only reads with a replayable body against a different configured
	// origin. A failed write changes the next destination only.
	attempts := 1
	switch req.URL.Path {
	case kvv1connect.KVServiceGetProcedure, kvv1connect.KVServiceBatchGetProcedure, kvv1connect.KVServiceScanProcedure, kvv1connect.KVServiceLookupApplyProcedure, kvv1connect.KVServiceReadSnapshotProcedure, kvv1connect.KVServicePingProcedure:
		if req.GetBody != nil {
			attempts = len(t.hosts)
		}
	}
	for i := 0; ; i++ {
		idx := first + uint64(i)
		r := req.Clone(req.Context())
		r.URL.Host = t.hosts[idx%uint64(len(t.hosts))]
		r.Host = r.URL.Host
		r.GetBody = nil
		r.Header.Del("Idempotency-Key")
		r.Header.Del("X-Idempotency-Key")
		if i > 0 {
			var err error
			r.Body, err = req.GetBody()
			if err != nil {
				return nil, err
			}
		}
		resp, err := tr.RoundTrip(r)
		if err == nil && resp.StatusCode < 500 || req.Context().Err() != nil {
			return resp, err
		}
		t.preferred.CompareAndSwap(idx, idx+1)
		if i+1 >= attempts {
			return resp, err
		}
		if resp != nil {
			_ = resp.Body.Close()
		}
	}
}

func (b *gatewayBackend) UpdateCredentials(cfg Credentials) error {
	t := &b.transport
	c, err := prepareCredentials(cfg, t.role, &t.connections)
	if err != nil {
		return err
	}
	if c.id != t.id {
		return errors.New("replacement credentials must retain the principal")
	}
	next := c.gatewayTransport()
	for {
		old := t.current.Load()
		if old == nil {
			return errors.New("Hitch client is closed")
		}
		if t.current.CompareAndSwap(old, next) {
			old.CloseIdleConnections()
			return nil
		}
	}
}

func (b *gatewayBackend) CloseIdleConnections() {
	if tr := b.transport.current.Load(); tr != nil {
		tr.CloseIdleConnections()
	}
}

func (b *gatewayBackend) Close() {
	if tr := b.transport.current.Swap(nil); tr != nil {
		tr.CloseIdleConnections()
		b.transport.connections.close()
	}
}

func unary[Q, R any](ctx context.Context, q *Q, call func(context.Context, *connect.Request[Q]) (*connect.Response[R], error)) (*R, error) {
	r, err := call(ctx, connect.NewRequest(q))
	if err != nil {
		return nil, err
	}
	return r.Msg, nil
}

func (b *gatewayBackend) Ping(ctx context.Context) error {
	_, err := unary(ctx, &pb.PingRequest{}, b.service.Ping)
	return err
}

func rawCall[Q any](ctx context.Context, q *Q, c *connect.Client[Q, kv.RawBufferSlot]) (*kv.RawBuffer, error) {
	r, err := unary(ctx, q, c.CallUnary)
	if err != nil {
		return nil, err
	}
	if r.Buf == nil {
		return kv.AcquireRawBuffer(0), nil
	}
	return r.Buf, nil
}

func (b *gatewayBackend) Get(ctx context.Context, q *GetRequest) (*GetResponse, error) {
	return unary(ctx, q, b.service.Get)
}

func (b *gatewayBackend) GetRaw(ctx context.Context, q *GetRequest) (*kv.RawBuffer, error) {
	return rawCall(ctx, q, b.rawGet)
}

func (b *gatewayBackend) BatchGet(ctx context.Context, q *BatchGetRequest) (*BatchGetResponse, error) {
	return unary(ctx, q, b.service.BatchGet)
}

func (b *gatewayBackend) BatchGetRaw(ctx context.Context, q *BatchGetRequest) (*kv.RawBuffer, error) {
	return rawCall(ctx, q, b.rawBatch)
}

func (b *gatewayBackend) Scan(ctx context.Context, q *ScanRequest) (*ScanResponse, error) {
	return unary(ctx, q, b.service.Scan)
}

func (b *gatewayBackend) ScanRaw(ctx context.Context, q *ScanRequest) (*kv.RawBuffer, error) {
	return rawCall(ctx, q, b.rawScan)
}

func (b *gatewayBackend) PrepareApply(ctx context.Context, q *ApplyRequest) (*ApplyRequest, error) {
	r, err := unary(ctx, &pb.PrepareApplyRequest{Request: q}, b.service.PrepareApply)
	if err != nil {
		return nil, err
	}
	if len(r.OperationId) == 0 {
		return nil, connect.NewError(connect.CodeInternal, errors.New("missing operation ID"))
	}
	out := proto.CloneOf(q)
	out.OperationId = r.OperationId
	return out, nil
}

func (b *gatewayBackend) LookupApply(ctx context.Context, q *ApplyRequest) (*ApplyResponse, error) {
	r, err := unary(ctx, &pb.LookupApplyRequest{Request: q}, b.service.LookupApply)
	if err != nil {
		return nil, err
	}
	return checkedOutcome(r.Outcome, nil, false)
}

func (b *gatewayBackend) Apply(ctx context.Context, q *ApplyRequest) (*ApplyResponse, error) {
	r, err := unary(ctx, q, b.service.Apply)
	return checkedOutcome(r, err, true)
}

func (b *gatewayBackend) ApplySingleShard(ctx context.Context, q *ApplyRequest) (*ApplyResponse, error) {
	r, err := unary(ctx, &pb.ApplySingleShardRequest{Request: q}, b.service.ApplySingleShard)
	return checkedOutcome(r.GetOutcome(), err, true)
}

func checkedOutcome(r *ApplyResponse, err error, dispatched bool) (*ApplyResponse, error) {
	if err == nil {
		if r.GetApplied() != nil || r.GetConditionFailed() != nil {
			return r, nil
		}
		err = connect.NewError(connect.CodeInternal, errors.New("missing Apply result"))
	}
	if dispatched && !connect.IsWireError(err) {
		return nil, &RPCError{Code: connect.CodeOf(err), Reason: ErrorReason_ERROR_REASON_UNKNOWN_COMMIT, cause: err}
	}
	return nil, err
}
