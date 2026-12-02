package sdk

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Keyspace is a handle to a logical namespace. It can be shared concurrently.
// Requests may leave KeyspaceId unset or specify the same ID as the handle.
type Keyspace struct {
	client *Client
	id     uint32
}

type keyspaceRequest interface {
	proto.Message
	GetKeyspaceId() uint32
}

func execute[Req keyspaceRequest, Resp any](ctx context.Context, space *Keyspace, request Req,
	bind func(Req, uint32), call func(*kv.Coordinator, context.Context, Req) (*Resp, error),
) (*Resp, error) {
	if space == nil || space.client == nil {
		return nil, invalidRequest("a configured Keyspace handle is required")
	}
	ctx, cancel := context.WithTimeout(ctx, space.client.operationTimeout)
	defer cancel()
	if !request.ProtoReflect().IsValid() {
		return nil, invalidRequest("request is required")
	}
	id := request.GetKeyspaceId()
	if id != 0 && id != space.id {
		return nil, invalidRequest("request Keyspace ID differs from the bound Keyspace")
	}
	if id == 0 {
		size := proto.Size(request) + protowire.SizeTag(1) + protowire.SizeVarint(uint64(space.id))
		if size > kv.MaxMessageBytes {
			return nil, publicError(connect.NewError(connect.CodeResourceExhausted, errors.New("request exceeds the 4 MiB limit")))
		}
		request = proto.CloneOf(request)
		bind(request, space.id)
	}
	response, err := call(space.client.coordinator, ctx, request)
	if err != nil {
		return nil, publicError(err)
	}
	return response, nil
}

// Get reads one key. An absent response record denotes a missing key.
func (s *Keyspace) Get(ctx context.Context, request *pb.GetRequest) (*pb.GetResponse, error) {
	return execute(ctx, s, request, func(r *pb.GetRequest, id uint32) { r.KeyspaceId = id }, (*kv.Coordinator).Get)
}

// BatchGet reads a logical batch from one shard and preserves the request order.
func (s *Keyspace) BatchGet(ctx context.Context, request *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	return execute(ctx, s, request, func(r *pb.BatchGetRequest, id uint32) { r.KeyspaceId = id }, (*kv.Coordinator).BatchGet)
}

// Scan reads one page. Use the response's continuation with the original
// range to continue, including when a page has no records.
func (s *Keyspace) Scan(ctx context.Context, request *pb.ScanRequest) (*pb.ScanResponse, error) {
	return execute(ctx, s, request, func(r *pb.ScanRequest, id uint32) { r.KeyspaceId = id }, (*kv.Coordinator).Scan)
}

// Apply coordinates one conditional mutation batch. A failed condition is a
// result, and an uncertain outcome matches ErrUnknownCommit.
func (s *Keyspace) Apply(ctx context.Context, request *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	return execute(ctx, s, request, func(r *pb.ApplyRequest, id uint32) { r.KeyspaceId = id }, (*kv.Coordinator).Apply)
}
