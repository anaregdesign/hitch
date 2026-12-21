package sdk

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	internal "github.com/anaregdesign/hitch/sdk/internal/kv"
	"google.golang.org/protobuf/proto"
)

const minCompressResponseBytes = 1 << 20

type kvService struct {
	authorize  func(context.Context, string) (*Client, error)
	signingKey func(context.Context) []byte
}

// NewGatewayKVHandler exposes the SDK data plane through Connect. authorize
// must select a Direct client from verified transport identity and enforce
// Keyspace grants. The empty name is used only for liveness.
func NewGatewayKVHandler(authorize func(context.Context, string) (*Client, error), signingKey func(context.Context) []byte, opts ...connect.HandlerOption) (string, http.Handler) {
	service := kvService{authorize, signingKey}
	baseOpts := make([]connect.HandlerOption, 0, len(opts)+2)
	baseOpts = append(baseOpts,
		connect.WithCodec(internal.PooledProtoCodec{}),
		connect.WithCompressMinBytes(minCompressResponseBytes),
	)
	baseOpts = append(baseOpts, opts...)

	methods := kv.File_hitch_kv_v1_kv_proto.Services().ByName("KVService").Methods()
	path, fallback := kvv1connect.NewKVServiceHandler(service, baseOpts...)
	rawGet := connect.NewUnaryHandler(
		kvv1connect.KVServiceGetProcedure,
		service.GetRaw,
		connect.WithSchema(methods.ByName("Get")),
		connect.WithHandlerOptions(baseOpts...),
	)
	rawBatchGet := connect.NewUnaryHandler(
		kvv1connect.KVServiceBatchGetProcedure,
		service.BatchGetRaw,
		connect.WithSchema(methods.ByName("BatchGet")),
		connect.WithHandlerOptions(baseOpts...),
	)
	rawScan := connect.NewUnaryHandler(
		kvv1connect.KVServiceScanProcedure,
		service.ScanRaw,
		connect.WithSchema(methods.ByName("Scan")),
		connect.WithHandlerOptions(baseOpts...),
	)
	return path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isBinaryProtoPost(r) {
			switch r.URL.Path {
			case kvv1connect.KVServiceGetProcedure:
				rawGet.ServeHTTP(w, r)
				return
			case kvv1connect.KVServiceBatchGetProcedure:
				rawBatchGet.ServeHTTP(w, r)
				return
			case kvv1connect.KVServiceScanProcedure:
				rawScan.ServeHTTP(w, r)
				return
			}
		}
		fallback.ServeHTTP(w, r)
	})
}

func isBinaryProtoPost(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	mediaType := r.Header.Get("Content-Type")
	if semi := strings.IndexByte(mediaType, ';'); semi >= 0 {
		mediaType = mediaType[:semi]
	}
	mediaType = strings.TrimSpace(mediaType)
	switch {
	case strings.EqualFold(mediaType, "application/proto"),
		strings.EqualFold(mediaType, "application/connect+proto"),
		strings.EqualFold(mediaType, "application/grpc"),
		strings.EqualFold(mediaType, "application/grpc+proto"),
		strings.EqualFold(mediaType, "application/grpc-web"),
		strings.EqualFold(mediaType, "application/grpc-web+proto"):
		return true
	default:
		return false
	}
}

func (s kvService) Get(ctx context.Context, req *connect.Request[kv.GetRequest]) (*connect.Response[kv.GetResponse], error) {
	return forward(ctx, s, req.Msg.GetKeyspace(), req.Msg, (*Keyspace).Get)
}

func (s kvService) GetRaw(ctx context.Context, req *connect.Request[kv.GetRequest]) (*connect.Response[RawResponse], error) {
	return forward(ctx, s, req.Msg.GetKeyspace(), req.Msg, (*Keyspace).GetRaw)
}

func batchContext(ctx context.Context, req *connect.Request[kv.BatchGetRequest]) context.Context {
	if req.Header().Get(singleShardBatchHeader) == "1" && len(req.Msg.GetReadView()) == 0 {
		return internal.WithSingleShardBatch(ctx)
	}
	return ctx
}

func (s kvService) BatchGet(ctx context.Context, req *connect.Request[kv.BatchGetRequest]) (*connect.Response[kv.BatchGetResponse], error) {
	return forward(batchContext(ctx, req), s, req.Msg.GetKeyspace(), req.Msg, (*Keyspace).BatchGet)
}

func (s kvService) BatchGetRaw(ctx context.Context, req *connect.Request[kv.BatchGetRequest]) (*connect.Response[RawResponse], error) {
	return forward(batchContext(ctx, req), s, req.Msg.GetKeyspace(), req.Msg, (*Keyspace).BatchGetRaw)
}

func (s kvService) Scan(ctx context.Context, req *connect.Request[kv.ScanRequest]) (*connect.Response[kv.ScanResponse], error) {
	return forward(ctx, s, req.Msg.GetKeyspace(), req.Msg, (*Keyspace).Scan)
}

func (s kvService) ScanRaw(ctx context.Context, req *connect.Request[kv.ScanRequest]) (*connect.Response[RawResponse], error) {
	return forward(ctx, s, req.Msg.GetKeyspace(), req.Msg, (*Keyspace).ScanRaw)
}

func (s kvService) direct(ctx context.Context, name string) (*Client, *directBackend, error) {
	c, err := s.authorize(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	b, ok := c.backend.(*directBackend)
	if !ok || len(s.signingKey(ctx)) != 32 {
		return nil, nil, connect.NewError(connect.CodeInternal, errors.New("invalid Gateway configuration"))
	}
	return c, b, nil
}

func (s kvService) Ping(ctx context.Context, _ *connect.Request[kv.PingRequest]) (*connect.Response[kv.PingResponse], error) {
	c, _, err := s.direct(ctx, "")
	if err != nil {
		return nil, err
	}
	if err = c.Ping(ctx); err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(&kv.PingResponse{}), nil
}

func forward[Req, Resp any](ctx context.Context, s kvService, name string, req *Req,
	call func(*Keyspace, context.Context, *Req) (*Resp, error),
) (*connect.Response[Resp], error) {
	client, _, err := s.direct(ctx, name)
	if err != nil {
		return nil, err
	}
	space, err := client.Keyspace(name)
	if err != nil {
		return nil, wireError(err)
	}
	result, err := call(space, ctx, req)
	if err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(result), nil
}

func wireError(err error) error {
	if errors.Is(err, ErrSnapshotExpired) {
		return connectError(&internal.Failure{Code: internal.CodeFailedPrecondition, Reason: ErrorReason_ERROR_REASON_SNAPSHOT_EXPIRED, Cause: ErrSnapshotExpired})
	}
	if errors.Is(err, ErrInvalidCursor) {
		return connectError(&internal.Failure{Code: internal.CodeInvalidArgument, Reason: ErrorReason_ERROR_REASON_INVALID_CURSOR, Cause: ErrInvalidCursor})
	}

	var wire *connect.Error
	if errors.As(err, &wire) {
		return wire
	}
	return err
}

// Store operation IDs include coordinator-selected timestamps. A client
// must not mint those, even when it knows its own coordinator name. Bind
// the opaque public token to the authenticated subject and its purpose.
func (s kvService) tag(ctx context.Context, b *directBackend, domain string, payload []byte) []byte {
	mac := hmac.New(sha256.New, s.signingKey(ctx))
	mac.Write([]byte("hitch/" + domain + "/" + b.coordinatorID + "\x00"))
	mac.Write(payload)
	return mac.Sum(nil)
}

func (s kvService) verify(ctx context.Context, b *directBackend, domain string, token []byte) ([]byte, error) {
	n := len(token) - sha256.Size
	if n <= 0 || n > 512 || !hmac.Equal(s.tag(ctx, b, domain, token[:n]), token[n:]) {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("token is not authorized for this principal"))
	}
	return token[:n], nil
}

func (s kvService) PrepareApply(ctx context.Context, q *connect.Request[kv.PrepareApplyRequest]) (*connect.Response[kv.PrepareApplyResponse], error) {
	in := q.Msg.Request
	c, b, err := s.direct(ctx, in.GetKeyspace())
	if err != nil {
		return nil, err
	}
	space, err := c.Keyspace(in.GetKeyspace())
	if err != nil {
		return nil, wireError(err)
	}
	r, err := space.PrepareApply(ctx, in)
	if err != nil {
		return nil, wireError(err)
	}
	id := append(r.OperationId, s.tag(ctx, b, "apply", r.OperationId)...)
	return connect.NewResponse(&kv.PrepareApplyResponse{OperationId: id}), nil
}

func (s kvService) operation(ctx context.Context, in *ApplyRequest, call func(*Keyspace, context.Context, *ApplyRequest) (*ApplyResponse, error)) (*ApplyResponse, error) {
	c, b, err := s.direct(ctx, in.GetKeyspace())
	if err != nil {
		return nil, err
	}
	space, err := c.Keyspace(in.GetKeyspace())
	if err != nil {
		return nil, wireError(err)
	}
	if len(in.OperationId) != 0 {
		id, err := s.verify(ctx, b, "apply", in.OperationId)
		if err != nil {
			return nil, err
		}
		if len(id) != contract.OperationBytes {
			return nil, wireError(invalidRequest("invalid operation ID"))
		}
		in = bindApplyRequest(in, in.Keyspace)
		in.OperationId = id
	}
	result, err := call(space, ctx, in)
	if err != nil {
		return nil, wireError(err)
	}
	return result, nil
}

func (s kvService) Apply(ctx context.Context, q *connect.Request[kv.ApplyRequest]) (*connect.Response[kv.ApplyResponse], error) {
	r, err := s.operation(ctx, q.Msg, (*Keyspace).Apply)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(r), nil
}

func (s kvService) ApplySingleShard(ctx context.Context, q *connect.Request[kv.ApplySingleShardRequest]) (*connect.Response[kv.ApplySingleShardResponse], error) {
	r, err := s.operation(ctx, q.Msg.Request, (*Keyspace).ApplySingleShard)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&kv.ApplySingleShardResponse{Outcome: r}), nil
}

func (s kvService) LookupApply(ctx context.Context, q *connect.Request[kv.LookupApplyRequest]) (*connect.Response[kv.LookupApplyResponse], error) {
	r, err := s.operation(ctx, q.Msg.Request, (*Keyspace).LookupApply)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&kv.LookupApplyResponse{Outcome: r}), nil
}

func (s kvService) OpenSnapshot(ctx context.Context, q *connect.Request[kv.OpenSnapshotRequest]) (*connect.Response[kv.OpenSnapshotResponse], error) {
	name := q.Msg.Keyspace
	_, b, err := s.direct(ctx, name)
	if err != nil {
		return nil, err
	}
	if !ValidKeyspace(name) || q.Msg.TtlMs == 0 || q.Msg.TtlMs > 60000 {
		return nil, wireError(invalidRequest("expected a Keyspace and TTL of 1..60000 milliseconds"))
	}
	reader, remaining, err := b.openSnapshot(ctx, name, time.Duration(q.Msg.TtlMs)*time.Millisecond)
	if err != nil {
		return nil, wireError(err)
	}
	defer reader.Close()
	lease := reader.(*directSnapshot).lease
	data, err := proto.Marshal(lease)
	if err != nil {
		return nil, err
	}
	token := append(data, s.tag(ctx, b, "snapshot", data)...)
	return connect.NewResponse(&kv.OpenSnapshotResponse{Token: token, RemainingMs: uint64(remaining.Milliseconds())}), nil
}

func (s kvService) resume(ctx context.Context, name string, token []byte) (*Snapshot, error) {
	c, b, err := s.direct(ctx, name)
	if err != nil {
		return nil, err
	}
	data, err := s.verify(ctx, b, "snapshot", token)
	if err != nil {
		return nil, err
	}
	var lease cluster.SnapshotLease
	if proto.Unmarshal(data, &lease) != nil || lease.Keyspace != name {
		return nil, wireError(invalidRequest("invalid snapshot scope"))
	}
	space, err := c.Keyspace(name)
	if err != nil {
		return nil, wireError(err)
	}
	// Store checks the replicated owner, timestamp and lease on every read.
	// Deriving the cursor key makes continuations portable between replicas.
	reader := &directSnapshot{b.router.SnapshotReader(&lease), b.router, &lease}
	return &Snapshot{space: space, reader: reader, deadline: time.UnixMilli(int64(lease.ExpiresUnixMs)), cursorKey: [32]byte(s.tag(ctx, b, "cursor", data))}, nil
}

func (s kvService) CloseSnapshot(ctx context.Context, q *connect.Request[kv.CloseSnapshotRequest]) (*connect.Response[kv.CloseSnapshotResponse], error) {
	snap, err := s.resume(ctx, q.Msg.Keyspace, q.Msg.Token)
	if err != nil {
		return nil, err
	}
	if err := snap.Close(ctx); err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(&kv.CloseSnapshotResponse{}), nil
}

func (s kvService) ReadSnapshot(ctx context.Context, q *connect.Request[kv.ReadSnapshotRequest]) (*connect.Response[kv.ReadSnapshotResponse], error) {
	var name string
	switch x := q.Msg.Operation.(type) {
	case *kv.ReadSnapshotRequest_Get:
		name = x.Get.GetKeyspace()
	case *kv.ReadSnapshotRequest_BatchGet:
		name = x.BatchGet.GetKeyspace()
	case *kv.ReadSnapshotRequest_Scan:
		name = x.Scan.GetKeyspace()
	default:
		return nil, wireError(invalidRequest("missing snapshot read"))
	}
	snap, err := s.resume(ctx, name, q.Msg.Token)
	if err != nil {
		return nil, err
	}
	defer snap.reader.Close()
	var out kv.ReadSnapshotResponse
	switch x := q.Msg.Operation.(type) {
	case *kv.ReadSnapshotRequest_Get:
		var r *GetResponse
		r, err = snap.Get(ctx, x.Get)
		out.Result = &kv.ReadSnapshotResponse_Get{Get: r}
	case *kv.ReadSnapshotRequest_BatchGet:
		var r *BatchGetResponse
		r, err = snap.BatchGet(ctx, x.BatchGet)
		out.Result = &kv.ReadSnapshotResponse_BatchGet{BatchGet: r}
	case *kv.ReadSnapshotRequest_Scan:
		var r *ScanResponse
		r, err = snap.Scan(ctx, x.Scan)
		out.Result = &kv.ReadSnapshotResponse_Scan{Scan: r}
	}
	if err != nil {
		return nil, wireError(err)
	}
	return connect.NewResponse(&out), nil
}
