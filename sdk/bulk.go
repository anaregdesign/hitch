package sdk

import (
	"context"
	"sync"
	"sync/atomic"

	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

// BulkResult is one independent result at the corresponding input position.
// A successful Get may be a miss. A successful Apply may report a failed check.
type BulkResult[T any] struct {
	Response *T
	Err      error
}

// BulkGet runs independent reads. Keys need not share a snapshot.
func (s *Keyspace) BulkGet(ctx context.Context, keys [][]byte) []BulkResult[pb.GetResponse] {
	return runBulk(ctx, keys, func(ctx context.Context, key []byte) (*pb.GetResponse, error) {
		return s.Get(ctx, &pb.GetRequest{Key: key})
	})
}

// BulkApply runs independent atomic requests in unspecified order. Do not
// submit dependent writes together. Save each prepared request before using
// this method if the caller must reconcile an uncertain result.
func (s *Keyspace) BulkApply(ctx context.Context, in []*pb.ApplyRequest) []BulkResult[pb.ApplyResponse] {
	return runBulk(ctx, in, s.Apply)
}

func runBulk[I, O any](ctx context.Context, in []I, call func(context.Context, I) (*O, error)) []BulkResult[O] {
	out := make([]BulkResult[O], len(in))
	var cursor atomic.Uint64
	var workers sync.WaitGroup
	for range min(8, len(in)) {
		workers.Go(func() {
			for {
				i := cursor.Add(1) - 1
				if i >= uint64(len(in)) {
					return
				}
				if err := ctx.Err(); err != nil {
					out[i].Err = err
					continue
				}
				out[i].Response, out[i].Err = call(ctx, in[i])
			}
		})
	}
	workers.Wait()
	return out
}
