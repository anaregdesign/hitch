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

// PooledProtoCodec returns a binary Protobuf Connect codec backed by 64 KiB+
// buffer growth and zero-copy RawResponse marshaling.
func PooledProtoCodec() connect.Codec {
	return kv.PooledProtoCodec{}
}

// RawResponse wraps a pooled buffer holding an encoded hitch.kv.v1 response.
// Call Release when finished reading Bytes to return the buffer to the pool.
type RawResponse struct {
	buf *kv.RawBuffer
}

// Bytes returns the serialized Protobuf response payload.
func (r *RawResponse) Bytes() []byte {
	if r == nil {
		return nil
	}
	return r.buf.Bytes()
}

// RawWireBytes implements kv.RawWireSource for zero-copy Connect marshaling.
func (r *RawResponse) RawWireBytes() []byte {
	return r.Bytes()
}

// ReleaseAfterMarshal releases the underlying pooled buffer once marshaled.
func (r *RawResponse) ReleaseAfterMarshal() {
	r.Release()
}

// Release returns the underlying buffer to the SDK pool. Release is idempotent.
func (r *RawResponse) Release() {
	if r == nil || r.buf == nil {
		return
	}
	r.buf.Release()
}

func executeShallow[Req keyspaceRequest, Resp any](ctx context.Context, space *Keyspace, request Req,
	shallowBind func(Req, uint32) Req, call func(*kv.Coordinator, context.Context, Req) (*Resp, error),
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
		request = shallowBind(request, space.id)
	}
	response, err := call(space.client.coordinator, ctx, request)
	if err != nil {
		return nil, publicError(err)
	}
	return response, nil
}

func bindGetRequest(r *pb.GetRequest, id uint32) *pb.GetRequest {
	return &pb.GetRequest{KeyspaceId: id, Key: r.Key, ReadView: r.ReadView}
}

func bindBatchGetRequest(r *pb.BatchGetRequest, id uint32) *pb.BatchGetRequest {
	return &pb.BatchGetRequest{KeyspaceId: id, Keys: r.Keys, ReadView: r.ReadView}
}

func bindScanRequest(r *pb.ScanRequest, id uint32) *pb.ScanRequest {
	return &pb.ScanRequest{
		KeyspaceId: id,
		Range:      r.Range,
		Limit:      r.Limit,
		PageToken:  r.PageToken,
		ReadView:   r.ReadView,
	}
}

// Get reads one key. An absent response record denotes a missing key.
func (s *Keyspace) Get(ctx context.Context, request *pb.GetRequest) (*pb.GetResponse, error) {
	return executeShallow(ctx, s, request, bindGetRequest, (*kv.Coordinator).Get)
}

// GetRaw reads one key and returns its serialized hitch.kv.v1.GetResponse bytes
// in a pooled RawResponse without decoding inner Record fields.
func (s *Keyspace) GetRaw(ctx context.Context, request *pb.GetRequest) (*RawResponse, error) {
	buf, err := executeShallow(ctx, s, request, bindGetRequest, (*kv.Coordinator).GetRaw)
	if err != nil {
		return nil, err
	}
	return &RawResponse{buf: buf}, nil
}

// BatchGet reads a logical batch from one shard and preserves the request order.
func (s *Keyspace) BatchGet(ctx context.Context, request *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	return executeShallow(ctx, s, request, bindBatchGetRequest, (*kv.Coordinator).BatchGet)
}

// BatchGetRaw reads a logical batch from one shard and returns its serialized
// hitch.kv.v1.BatchGetResponse bytes in a pooled RawResponse.
func (s *Keyspace) BatchGetRaw(ctx context.Context, request *pb.BatchGetRequest) (*RawResponse, error) {
	buf, err := executeShallow(ctx, s, request, bindBatchGetRequest, (*kv.Coordinator).BatchGetRaw)
	if err != nil {
		return nil, err
	}
	return &RawResponse{buf: buf}, nil
}

// Scan reads one page. Use the response's continuation with the original
// range to continue, including when a page has no records.
func (s *Keyspace) Scan(ctx context.Context, request *pb.ScanRequest) (*pb.ScanResponse, error) {
	return executeShallow(ctx, s, request, bindScanRequest, (*kv.Coordinator).Scan)
}

// ScanRaw reads one page and returns its serialized hitch.kv.v1.ScanResponse
// bytes in a pooled RawResponse without re-encoding Record entries.
func (s *Keyspace) ScanRaw(ctx context.Context, request *pb.ScanRequest) (*RawResponse, error) {
	buf, err := executeShallow(ctx, s, request, bindScanRequest, (*kv.Coordinator).ScanRaw)
	if err != nil {
		return nil, err
	}
	return &RawResponse{buf: buf}, nil
}

// Apply coordinates one conditional mutation batch. A failed condition is a
// result, and an uncertain outcome matches ErrUnknownCommit.
func (s *Keyspace) Apply(ctx context.Context, request *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	return execute(ctx, s, request, func(r *pb.ApplyRequest, id uint32) { r.KeyspaceId = id }, (*kv.Coordinator).Apply)
}

// ApplySingleShard coordinates one conditional mutation batch (1..128 checks
// and mutations) strictly via 1PC on a single shard. If the keys span more than
// one current shard, it returns ErrCrossShard without starting 2PC.
func (s *Keyspace) ApplySingleShard(ctx context.Context, request *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	return execute(ctx, s, request, func(r *pb.ApplyRequest, id uint32) { r.KeyspaceId = id }, (*kv.Coordinator).ApplySingleShard)
}

// MutationBatchResult records the outcome of one single-shard 1PC batch from
// ApplyMutations. Batches commit independently across shards.
type MutationBatchResult struct {
	Mutations []*pb.Mutation
	Applied   *pb.Applied
	Err       error
}

// ApplyMutations validates mutations up front, partitions them by current shard
// route into bounded (<= 128 operations and <= 4 MiB) single-shard 1PC batches,
// and executes them concurrently across shards without triggering 2PC. When any
// batch fails, both the per-batch outcomes and the combined error are returned.
func (s *Keyspace) ApplyMutations(ctx context.Context, mutations []*pb.Mutation) ([]MutationBatchResult, error) {
	if s == nil || s.client == nil {
		return nil, invalidRequest("a configured Keyspace handle is required")
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	batches, err := s.client.coordinator.ApplyMutations(ctx, s.id, mutations)
	if err != nil {
		return nil, publicError(err)
	}
	results := make([]MutationBatchResult, len(batches))
	var errs []error
	for i, batch := range batches {
		results[i] = MutationBatchResult{
			Mutations: batch.Mutations,
			Applied:   batch.Applied,
		}
		if batch.Err != nil {
			wrapped := publicError(batch.Err)
			results[i].Err = wrapped
			errs = append(errs, wrapped)
		}
	}
	switch len(errs) {
	case 0:
		return results, nil
	case 1:
		return results, errs[0]
	default:
		return results, errors.Join(errs...)
	}
}

// PutMutation builds a value write mutation for Apply, ApplySingleShard, or ApplyMutations.
func PutMutation(key, value []byte) *pb.Mutation {
	return &pb.Mutation{Key: key, Operation: &pb.Mutation_PutValue{PutValue: value}}
}

// DeleteMutation builds a key deletion mutation for Apply, ApplySingleShard, or ApplyMutations.
func DeleteMutation(key []byte) *pb.Mutation {
	return &pb.Mutation{Key: key, Operation: &pb.Mutation_Delete{Delete: new(pb.Delete)}}
}
