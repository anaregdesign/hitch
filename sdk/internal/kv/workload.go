package kv

import "context"

type workloadAttemptKey struct{}

func withWorkloadAttempt(ctx context.Context, retry bool) context.Context {
	return context.WithValue(ctx, workloadAttemptKey{}, retry)
}

// WorkloadAttempt returns advisory attribution for this Store dispatch, if set.
func WorkloadAttempt(ctx context.Context) (retry, ok bool) {
	retry, ok = ctx.Value(workloadAttemptKey{}).(bool)
	return retry, ok
}

type storeRPCRetryKey struct{}

// StoreRPCSeries tracks dispatches for one routed call. Each shard, phase and
// new transaction attempt gets its own series. Unlike WorkloadAttempt, a
// redirect counts here and no retry state is propagated on the wire.
type StoreRPCSeries struct {
	dispatched int
}

// Next marks a repeated dispatch only after route and client acquisition.
func (s *StoreRPCSeries) Next(ctx context.Context) context.Context {
	s.dispatched++
	if s.dispatched == 1 {
		return ctx
	}
	return context.WithValue(ctx, storeRPCRetryKey{}, true)
}

// StoreRPCRetry is local to the SDK transport observer.
func StoreRPCRetry(ctx context.Context) bool {
	retry, _ := ctx.Value(storeRPCRetryKey{}).(bool)
	return retry
}
