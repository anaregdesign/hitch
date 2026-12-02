package main

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/identity"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

type kvService struct {
	credentials *identity.Credentials
}

func (s kvService) Get(ctx context.Context, req *connect.Request[kv.GetRequest]) (*connect.Response[kv.GetResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspaceId(), req.Msg, (*sdk.Keyspace).Get)
}

func (s kvService) BatchGet(ctx context.Context, req *connect.Request[kv.BatchGetRequest]) (*connect.Response[kv.BatchGetResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspaceId(), req.Msg, (*sdk.Keyspace).BatchGet)
}

func (s kvService) Scan(ctx context.Context, req *connect.Request[kv.ScanRequest]) (*connect.Response[kv.ScanResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspaceId(), req.Msg, (*sdk.Keyspace).Scan)
}

func (s kvService) Apply(ctx context.Context, req *connect.Request[kv.ApplyRequest]) (*connect.Response[kv.ApplyResponse], error) {
	return forward(ctx, s.credentials.Client(), req.Msg.GetKeyspaceId(), req.Msg, (*sdk.Keyspace).Apply)
}

func forward[Req, Resp any](ctx context.Context, client *sdk.Client, id uint32, req *Req,
	call func(*sdk.Keyspace, context.Context, *Req) (*Resp, error),
) (*connect.Response[Resp], error) {
	space, err := client.Keyspace(id)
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
