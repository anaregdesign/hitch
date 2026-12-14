package main

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/identity"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
)

const minCompressResponseBytes = 1 << 20

type kvService struct {
	credentials *identity.Credentials
}

func newKVServiceHandler(service kvService, opts ...connect.HandlerOption) (string, http.Handler) {
	baseOpts := make([]connect.HandlerOption, 0, len(opts)+2)
	baseOpts = append(baseOpts,
		connect.WithCodec(sdk.PooledProtoCodec()),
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
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspace(), req.Msg, (*sdk.Keyspace).Get)
}

func (s kvService) GetRaw(ctx context.Context, req *connect.Request[kv.GetRequest]) (*connect.Response[sdk.RawResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspace(), req.Msg, (*sdk.Keyspace).GetRaw)
}

func (s kvService) BatchGet(ctx context.Context, req *connect.Request[kv.BatchGetRequest]) (*connect.Response[kv.BatchGetResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspace(), req.Msg, (*sdk.Keyspace).BatchGet)
}

func (s kvService) BatchGetRaw(ctx context.Context, req *connect.Request[kv.BatchGetRequest]) (*connect.Response[sdk.RawResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspace(), req.Msg, (*sdk.Keyspace).BatchGetRaw)
}

func (s kvService) Scan(ctx context.Context, req *connect.Request[kv.ScanRequest]) (*connect.Response[kv.ScanResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspace(), req.Msg, (*sdk.Keyspace).Scan)
}

func (s kvService) ScanRaw(ctx context.Context, req *connect.Request[kv.ScanRequest]) (*connect.Response[sdk.RawResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspace(), req.Msg, (*sdk.Keyspace).ScanRaw)
}

func (s kvService) Apply(ctx context.Context, req *connect.Request[kv.ApplyRequest]) (*connect.Response[kv.ApplyResponse], error) {
	// A Store coordinator authenticates its own operation IDs. Never let
	// unrelated Gateway clients claim its identity or choose internal timestamps.
	if len(req.Msg.GetPublications()) > 0 {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("explicit publications require the direct SDK"))
	}
	for _, mutation := range req.Msg.GetMutations() {
		if mutation.GetPublishOnly() != nil {
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New("explicit publications require the direct SDK"))
		}
	}
	if len(req.Msg.GetOperationId()) > 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("prepared operations require the direct SDK"))
	}
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspace(), req.Msg, (*sdk.Keyspace).Apply)
}

func forward[Req, Resp any](ctx context.Context, client *sdk.Client, name string, req *Req,
	call func(*sdk.Keyspace, context.Context, *Req) (*Resp, error),
) (*connect.Response[Resp], error) {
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
	var wire *connect.Error
	if errors.As(err, &wire) {
		return wire
	}
	return err
}
