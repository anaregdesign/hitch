package sdk

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// A successful BatchGet still has one read point. An older Gateway can
// ignore this hint and validate the entire chunk without changing the result
// contract. Neither side sends routes to the caller.
const singleShardBatchHeader = "Hitch-Single-Shard"

// Use bounded batches of sorted keys, bisecting on a shard or size rejection.
// Deduplicate before dispatch so duplicates observe the same revision.
func (b *gatewayBackend) BatchGetKeys(ctx context.Context, name string, keys [][]byte) ([]*BatchGetResult, error) {
	if len(keys) == 0 {
		return nil, invalidRequest("expected at least one key")
	}
	index := make(map[string]int, len(keys))
	unique := make([][]byte, 0, len(keys))
	for _, k := range keys {
		if len(k) == 0 || len(k) > maxReadSetKeyBytes {
			return nil, invalidRequest("invalid logical key")
		}
		if _, ok := index[string(k)]; !ok {
			unique = append(unique, k)
			index[string(k)] = 0
		}
	}
	slices.SortFunc(unique, bytes.Compare)
	var parts [][][]byte
	for part := range slices.Chunk(unique, 128) {
		parts = append(parts, part)
	}
	chunks := runBulk(ctx, parts, func(ctx context.Context, part [][]byte) (*BatchGetResponse, error) {
		return b.batchKeys(ctx, name, part)
	})
	results := make([]*BatchGetResult, 0, len(unique))
	for _, chunk := range chunks {
		if chunk.Err != nil {
			return nil, chunk.Err
		}
		results = append(results, chunk.Response.Results...)
	}
	for i, key := range unique {
		index[string(key)] = i
	}
	out := make([]*BatchGetResult, len(keys))
	for i, key := range keys {
		j := index[string(key)]
		if j < 0 {
			out[i] = proto.CloneOf(results[^j])
		} else {
			out[i] = results[j]
			index[string(key)] = ^j
		}
	}
	return out, nil
}

func (b *gatewayBackend) batchKeys(ctx context.Context, name string, keys [][]byte) (*BatchGetResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	request := connect.NewRequest(&BatchGetRequest{Keyspace: name, Keys: keys})
	request.Header().Set(singleShardBatchHeader, "1")
	reply, err := b.service.BatchGet(ctx, request)
	if err == nil {
		if len(reply.Msg.Results) != len(keys) {
			return nil, errors.New("incomplete batch response")
		}
		return reply.Msg, nil
	}
	failure := publicError(err)
	crossShard := failure.Code == connect.CodeFailedPrecondition && errors.Is(failure, ErrCrossShard)
	if len(keys) < 2 || (!crossShard && !errors.Is(failure, ErrResourceExhausted)) {
		return nil, err
	}
	mid := (len(keys) + 1) / 2
	a, err := b.batchKeys(ctx, name, keys[:mid])
	if err != nil {
		return nil, err
	}
	z, err := b.batchKeys(ctx, name, keys[mid:])
	if err != nil {
		return nil, err
	}
	return &BatchGetResponse{Results: append(a.Results, z.Results...)}, nil
}

func (b *gatewayBackend) ApplyMutations(ctx context.Context, name string, mutations []*Mutation) ([]kv.MutationBatch, error) {
	sorted, err := kv.SortedMutations(name, mutations)
	if err != nil {
		return nil, err
	}
	var batches [][]*Mutation
	base := protowire.SizeTag(1) + protowire.SizeBytes(len(name))
	start, size := 0, base
	for i, m := range sorted {
		n := protowire.SizeTag(3) + protowire.SizeBytes(proto.Size(m))
		if i-start >= 128 || size+n > kv.MaxMessageBytes {
			batches = append(batches, sorted[start:i])
			start, size = i, base
		}
		size += n
	}
	batches = append(batches, sorted[start:])
	parts := runBulk(ctx, batches, func(ctx context.Context, batch []*Mutation) (*[]kv.MutationBatch, error) {
		groups := b.applyBatch(ctx, name, batch)
		return &groups, nil
	})
	var out []kv.MutationBatch
	for i, part := range parts {
		if part.Err != nil {
			out = append(out, kv.MutationBatch{Mutations: batches[i], Err: part.Err})
		} else {
			out = append(out, (*part.Response)...)
		}
	}
	return out, nil
}

func (b *gatewayBackend) applyBatch(ctx context.Context, name string, ms []*Mutation) []kv.MutationBatch {
	r, err := b.ApplySingleShard(ctx, &ApplyRequest{Keyspace: name, Mutations: ms})
	// Only a certified pre-dispatch cross-shard rejection permits repartition.
	if err = normalizeError(err); len(ms) > 1 && !errors.Is(err, ErrUnknownCommit) && errors.Is(err, ErrCrossShard) {
		mid := len(ms) / 2
		return append(b.applyBatch(ctx, name, ms[:mid]), b.applyBatch(ctx, name, ms[mid:])...)
	}
	return []kv.MutationBatch{{Mutations: ms, Applied: r.GetApplied(), Err: err}}
}
