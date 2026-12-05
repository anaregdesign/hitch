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
