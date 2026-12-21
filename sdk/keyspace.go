package sdk

import (
	"context"
	"crypto/sha256"
	"errors"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Keyspace is a handle to a logical namespace. It can be shared concurrently.
// Requests may leave Keyspace unset or specify the same name as the handle.
type Keyspace struct {
	client *Client
	name   string
}

// Name returns the bound Keyspace identifier, or "" when s is nil.
func (s *Keyspace) Name() string {
	if s == nil {
		return ""
	}
	return s.name
}

type keyspaceRequest interface {
	comparable
	proto.Message
	GetKeyspace() string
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
	r.buf = nil
}

func execute[Req keyspaceRequest, Resp any](ctx context.Context, space *Keyspace, request Req,
	shallowBind func(Req, string) Req, call func(backend, context.Context, Req) (*Resp, error),
) (*Resp, error) {
	if space == nil || space.client == nil {
		return nil, invalidRequest("a configured Keyspace handle is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, publicError(err)
	}
	ctx, cancel := context.WithTimeout(ctx, space.client.operationTimeout)
	defer cancel()
	request, err := boundRequest(space, request, shallowBind)
	if err != nil {
		return nil, err
	}
	response, err := call(space.client.backend, ctx, request)
	if err != nil {
		return nil, publicError(err)
	}
	return response, nil
}

func boundRequest[Req keyspaceRequest](space *Keyspace, request Req, shallowBind func(Req, string) Req) (Req, error) {
	var zero Req
	if request == zero {
		return zero, invalidRequest("request is required")
	}
	name := request.GetKeyspace()
	if name != "" && name != space.name {
		return zero, invalidRequest("request Keyspace differs from the bound Keyspace")
	}
	// Check both Apply wire shapes before handing a Gateway write to
	// Connect. A local send-limit error must never become an unknown
	// commit. Even with the single-shard wrapper this fits the RPC cap.
	apply, isApply := any(request).(*ApplyRequest)
	_, viaGateway := space.client.backend.(*gatewayBackend)
	if name == "" || (isApply && viaGateway) {
		size := proto.Size(request)
		if name == "" {
			size += protowire.SizeTag(1) + protowire.SizeBytes(len(space.name))
		}
		if isApply && viaGateway && len(apply.OperationId) == contract.OperationBytes+sha256.Size {
			// Both ID lengths use a single length byte. The Gateway verifies
			// the tag and rechecks the logical request before dispatch.
			size -= sha256.Size
		}
		if size > kv.MaxMessageBytes {
			return zero, publicError(connect.NewError(connect.CodeResourceExhausted, errors.New("request exceeds the 4 MiB limit")))
		}
	}
	if name == "" {
		request = shallowBind(request, space.name)
	}
	return request, nil
}

func bindApplyRequest(r *ApplyRequest, name string) *ApplyRequest {
	return &ApplyRequest{Keyspace: name, Checks: r.Checks, Mutations: r.Mutations, Publications: r.Publications, OperationId: r.OperationId}
}

func bindGetRequest(r *GetRequest, name string) *GetRequest {
	return &GetRequest{Keyspace: name, Key: r.Key, ReadView: r.ReadView}
}

func bindBatchGetRequest(r *BatchGetRequest, name string) *BatchGetRequest {
	return &BatchGetRequest{Keyspace: name, Keys: r.Keys, ReadView: r.ReadView}
}

func bindScanRequest(r *ScanRequest, name string) *ScanRequest {
	return &ScanRequest{
		Keyspace:  name,
		Range:     r.Range,
		Limit:     r.Limit,
		PageToken: r.PageToken,
		ReadView:  r.ReadView,
	}
}

// Get reads one key. An absent response record denotes a missing key.
func (s *Keyspace) Get(ctx context.Context, request *GetRequest) (*GetResponse, error) {
	return execute(ctx, s, request, bindGetRequest, backend.Get)
}

// GetRaw reads one key and returns its serialized hitch.kv.v1.GetResponse bytes
// in a pooled RawResponse without decoding inner Record fields.
func (s *Keyspace) GetRaw(ctx context.Context, request *GetRequest) (*RawResponse, error) {
	buf, err := execute(ctx, s, request, bindGetRequest, backend.GetRaw)
	if err != nil {
		return nil, err
	}
	return &RawResponse{buf: buf}, nil
}

// BatchGet reads a logical batch at a common serialization point and preserves the request order.
func (s *Keyspace) BatchGet(ctx context.Context, request *BatchGetRequest) (*BatchGetResponse, error) {
	return execute(ctx, s, request, bindBatchGetRequest, backend.BatchGet)
}

// BatchGetRaw reads a consistent logical batch and returns its serialized
// hitch.kv.v1.BatchGetResponse bytes in a pooled RawResponse.
func (s *Keyspace) BatchGetRaw(ctx context.Context, request *BatchGetRequest) (*RawResponse, error) {
	buf, err := execute(ctx, s, request, bindBatchGetRequest, backend.BatchGetRaw)
	if err != nil {
		return nil, err
	}
	return &RawResponse{buf: buf}, nil
}

// BatchGetKeys reads an arbitrary slice of keys across one or more shards in
// the bound Keyspace without requiring a single-shard ReadView. Unique keys are
// partitioned by current ShardRoute into bounded (<= 128 keys and <= 4 MiB)
// single-shard BatchGet calls with up to 8 concurrent workers and automatic
// re-partitioning on concurrent shard splits. Results are returned in the exact
// order and length of keys, with duplicate input keys receiving independent
// Record clones.
func (s *Keyspace) BatchGetKeys(ctx context.Context, keys [][]byte) ([]*BatchGetResult, error) {
	if s == nil || s.client == nil {
		return nil, invalidRequest("a configured Keyspace handle is required")
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	results, err := s.client.backend.BatchGetKeys(ctx, s.name, keys)
	if err != nil {
		return nil, publicError(err)
	}
	return results, nil
}

// Scan reads one page. Use the response's continuation with the original
// range to continue, including when a page has no records.
func (s *Keyspace) Scan(ctx context.Context, request *ScanRequest) (*ScanResponse, error) {
	return execute(ctx, s, request, bindScanRequest, backend.Scan)
}

// ScanRaw reads one page and returns its serialized hitch.kv.v1.ScanResponse
// bytes in a pooled RawResponse without re-encoding Record entries.
func (s *Keyspace) ScanRaw(ctx context.Context, request *ScanRequest) (*RawResponse, error) {
	buf, err := execute(ctx, s, request, bindScanRequest, backend.ScanRaw)
	if err != nil {
		return nil, err
	}
	return &RawResponse{buf: buf}, nil
}

// Apply coordinates one conditional mutation batch. A failed condition is a
// result, and an uncertain outcome matches ErrUnknownCommit.
func (s *Keyspace) Apply(ctx context.Context, request *ApplyRequest) (*ApplyResponse, error) {
	return execute(ctx, s, request, bindApplyRequest, backend.Apply)
}

// ApplySingleShard coordinates one conditional mutation batch (1..128 checks
// and mutations) strictly via 1PC on a single shard. If the keys span more than
// one current shard, it returns ErrCrossShard without starting 2PC.
func (s *Keyspace) ApplySingleShard(ctx context.Context, request *ApplyRequest) (*ApplyResponse, error) {
	return execute(ctx, s, request, bindApplyRequest, backend.ApplySingleShard)
}

// MutationBatchResult records the outcome of one single-shard 1PC batch from
// ApplyMutations. Batches commit independently across shards.
type MutationBatchResult struct {
	Mutations []*Mutation
	Applied   *Applied
	Err       error
}

// ApplyMutations validates mutations up front, partitions them by current shard
// route into bounded (<= 128 operations and <= 4 MiB) single-shard 1PC batches,
// and executes them concurrently across shards without triggering 2PC. When any
// batch fails, both the per-batch outcomes and the combined error are returned.
func (s *Keyspace) ApplyMutations(ctx context.Context, mutations []*Mutation) ([]MutationBatchResult, error) {
	if s == nil || s.client == nil {
		return nil, invalidRequest("a configured Keyspace handle is required")
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	batches, err := s.client.backend.ApplyMutations(ctx, s.name, mutations)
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
func PutMutation(key, value []byte) *Mutation {
	return &Mutation{Key: key, Operation: &Mutation_PutValue{PutValue: value}}
}

// DeleteMutation builds a key deletion mutation for Apply, ApplySingleShard, or ApplyMutations.
func DeleteMutation(key []byte) *Mutation {
	return &Mutation{Key: key, Operation: &Mutation_Delete{Delete: new(Delete)}}
}

// CheckRevision builds a Check precondition requiring key to match revision.
func CheckRevision(key, revision []byte) *Check {
	return &Check{Key: key, Condition: &Check_Revision{Revision: revision}}
}

// CheckAbsent builds a Check precondition requiring key to be absent.
func CheckAbsent(key []byte) *Check {
	return &Check{Key: key, Condition: &Check_Existence{Existence: Existence_EXISTENCE_ABSENT}}
}

// CheckPresent builds a Check precondition requiring key to be present.
func CheckPresent(key []byte) *Check {
	return &Check{Key: key, Condition: &Check_Existence{Existence: Existence_EXISTENCE_PRESENT}}
}
