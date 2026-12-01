package sdk

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Keyspace is a handle to a logical namespace. It can be shared concurrently.
// Requests may leave KeyspaceId unset or specify the same ID as the handle.
type Keyspace struct {
	client *Client
	id     uint32
}

type namespacedRequest interface {
	proto.Message
	GetKeyspaceId() uint32
}

func withKeyspace[T namespacedRequest](space *Keyspace, request T, bind func(T, uint32)) (T, error) {
	var zero T
	if space == nil || space.client == nil {
		return zero, invalidRequest("a configured Keyspace handle is required")
	}
	if !request.ProtoReflect().IsValid() {
		return zero, invalidRequest("request is required")
	}
	id := request.GetKeyspaceId()
	if id != 0 && id != space.id {
		return zero, invalidRequest("request Keyspace ID differs from the bound Keyspace")
	}
	size := proto.Size(request)
	if id == 0 {
		size += protowire.SizeTag(1) + protowire.SizeVarint(uint64(space.id))
	}
	if size > messageLimit {
		return zero, publicError(connect.NewError(connect.CodeResourceExhausted, errors.New("request exceeds the 4 MiB limit")))
	}
	request = proto.CloneOf(request)
	bind(request, space.id)
	return request, nil
}

// Get reads one key. An absent response record denotes a missing key.
func (s *Keyspace) Get(ctx context.Context, request *kv.GetRequest) (*kv.GetResponse, error) {
	request, err := withKeyspace(s, request, func(r *kv.GetRequest, id uint32) { r.KeyspaceId = id })
	if err != nil {
		return nil, err
	}
	return read(s.client, ctx, request, kvv1connect.KVServiceClient.Get)
}

// BatchGet reads a logical batch from one shard and preserves the request order.
func (s *Keyspace) BatchGet(ctx context.Context, request *kv.BatchGetRequest) (*kv.BatchGetResponse, error) {
	request, err := withKeyspace(s, request, func(r *kv.BatchGetRequest, id uint32) { r.KeyspaceId = id })
	if err != nil {
		return nil, err
	}
	return read(s.client, ctx, request, kvv1connect.KVServiceClient.BatchGet)
}

// Scan reads one page. Use the response's continuation with the original
// range to continue, including when a page has no records.
func (s *Keyspace) Scan(ctx context.Context, request *kv.ScanRequest) (*kv.ScanResponse, error) {
	request, err := withKeyspace(s, request, func(r *kv.ScanRequest, id uint32) { r.KeyspaceId = id })
	if err != nil {
		return nil, err
	}
	return read(s.client, ctx, request, kvv1connect.KVServiceClient.Scan)
}

// Apply submits one conditional mutation batch. The SDK dispatches it once.
// A failed condition is a result, and an uncertain outcome matches ErrUnknownCommit.
func (s *Keyspace) Apply(ctx context.Context, request *kv.ApplyRequest) (*kv.ApplyResponse, error) {
	request, err := withKeyspace(s, request, func(r *kv.ApplyRequest, id uint32) { r.KeyspaceId = id })
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	client := s.client
	attempt, cancel := context.WithTimeout(ctx, client.attemptTimeout)
	defer cancel()
	endpoint := client.endpoints[client.preferred.Load()]
	response, err := endpoint.Apply(attempt, connect.NewRequest(request))
	if err != nil {
		return nil, applyError(err)
	}
	if response.Msg.GetApplied() == nil {
		failed := response.Msg.GetConditionFailed()
		if failed == nil || uint64(failed.CheckIndex) >= uint64(len(request.Checks)) {
			return nil, applyError(connect.NewError(connect.CodeDataLoss, errors.New("invalid Apply result")))
		}
	}
	return response.Msg, nil
}

func read[Req, Resp any](client *Client, ctx context.Context, request *Req,
	invoke func(kvv1connect.KVServiceClient, context.Context, *connect.Request[Req]) (*connect.Response[Resp], error),
) (*Resp, error) {
	first := int(client.preferred.Load())
	var last error
	for offset := range len(client.endpoints) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		index := (first + offset) % len(client.endpoints)
		attempt, cancel := context.WithTimeout(ctx, client.attemptTimeout)
		response, err := invoke(client.endpoints[index], attempt, connect.NewRequest(request))
		cancel()
		if err == nil {
			client.preferred.Store(uint64(index))
			return response.Msg, nil
		}
		last = err
		switch connect.CodeOf(err) {
		case connect.CodeUnavailable, connect.CodeDeadlineExceeded:
			continue
		case connect.CodeUnknown:
			if !connect.IsWireError(err) {
				continue
			}
		}
		break
	}
	return nil, publicError(last)
}
