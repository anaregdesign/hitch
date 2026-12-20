package sdk

import (
	"context"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
)

// BulkResult is one independent result at the corresponding input position.
// A successful Get may be a miss. A successful Apply may report a failed check.
type BulkResult[T any] struct {
	Response *T
	Err      error
}

// BulkGet runs independent reads. Keys need not share a snapshot.
func (s *Keyspace) BulkGet(ctx context.Context, keys [][]byte) []BulkResult[GetResponse] {
	return runBulk(ctx, keys, func(ctx context.Context, key []byte) (*GetResponse, error) {
		return s.Get(ctx, &GetRequest{Key: key})
	})
}

// BulkApply runs independent atomic requests in unspecified order. Do not
// submit dependent writes together. Save each prepared request before using
// this method if the caller must reconcile an uncertain result.
func (s *Keyspace) BulkApply(ctx context.Context, in []*ApplyRequest) []BulkResult[ApplyResponse] {
	return runBulk(ctx, in, s.Apply)
}

func runBulk[I, O any](ctx context.Context, in []I, call func(context.Context, I) (*O, error)) []BulkResult[O] {
	out := make([]BulkResult[O], len(in))
	kv.Parallel(len(in), func(i int) {
		if err := ctx.Err(); err != nil {
			out[i].Err = err
			return
		}
		out[i].Response, out[i].Err = call(ctx, in[i])
	})
	return out
}
