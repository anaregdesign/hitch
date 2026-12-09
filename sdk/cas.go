package sdk

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"time"

	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

const (
	defaultCASMaxAttempts    = 16
	defaultCASInitialBackoff = 2 * time.Millisecond
	defaultCASMaxBackoff     = 50 * time.Millisecond
)

// CASOptions configures optimistic compare-and-swap retries on [Keyspace.RetryCAS].
type CASOptions struct {
	// MaxAttempts bounds total CAS attempts, including the initial attempt 0.
	// Zero defaults to 16.
	MaxAttempts int
	// InitialBackoff sets the exponential backoff ceiling for the first retry.
	// Zero defaults to 2ms (clamped to MaxBackoff when MaxBackoff is smaller).
	InitialBackoff time.Duration
	// MaxBackoff caps the exponential retry backoff ceiling.
	// Zero defaults to 50ms.
	MaxBackoff time.Duration
	// SingleShard executes each attempt via ApplySingleShard instead of Apply.
	SingleShard bool
}

// RetryCAS runs an opt-in optimistic compare-and-swap loop over [Keyspace.Apply]
// (or [Keyspace.ApplySingleShard] when opts.SingleShard is true).
//
// On each attempt (0 .. MaxAttempts-1), build inspects current state (for example
// via Get or BatchGet) and constructs a conditional [*pb.ApplyRequest]:
//   - If build returns a non-nil error, RetryCAS stops and returns that error immediately.
//   - If build returns (nil, nil), RetryCAS treats the operation as already satisfied
//     and returns (nil, nil) without calling Apply.
//   - If Apply succeeds with Applied, RetryCAS returns (resp, nil).
//   - If Apply returns ConditionFailed, RetryCAS backs off with exponential delay
//     and jitter within ctx and retries until MaxAttempts is exhausted, returning
//     both the final ConditionFailed [*pb.ApplyResponse] and an error matching
//     [ErrCASMaxAttemptsExceeded].
func (s *Keyspace) RetryCAS(
	ctx context.Context,
	opts CASOptions,
	build func(ctx context.Context, attempt int) (*pb.ApplyRequest, error),
) (*pb.ApplyResponse, error) {
	if s == nil || s.client == nil {
		return nil, invalidRequest("a configured Keyspace handle is required")
	}
	if build == nil {
		return nil, invalidRequest("a CAS request builder function is required")
	}
	if opts.MaxAttempts < 0 || opts.InitialBackoff < 0 || opts.MaxBackoff < 0 {
		return nil, invalidRequest("CASOptions values must be non-negative")
	}
	if opts.InitialBackoff > 0 && opts.MaxBackoff > 0 && opts.InitialBackoff > opts.MaxBackoff {
		return nil, invalidRequest("CASOptions.InitialBackoff must not exceed MaxBackoff")
	}

	maxAttempts := opts.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = defaultCASMaxAttempts
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff == 0 {
		maxBackoff = defaultCASMaxBackoff
	}
	initialBackoff := opts.InitialBackoff
	if initialBackoff == 0 {
		initialBackoff = min(defaultCASInitialBackoff, maxBackoff)
	}

	apply := s.Apply
	if opts.SingleShard {
		apply = s.ApplySingleShard
	}

	var lastResp *pb.ApplyResponse
	for attempt := range maxAttempts {
		if err := ctx.Err(); err != nil {
			return lastResp, err
		}
		request, err := build(ctx, attempt)
		if err != nil {
			return nil, err
		}
		if request == nil {
			return nil, nil
		}
		resp, err := apply(ctx, request)
		if err != nil {
			return nil, err
		}
		if resp.GetApplied() != nil {
			return resp, nil
		}
		lastResp = resp
		failed := resp.GetConditionFailed()
		if failed == nil {
			return resp, nil
		}
		if attempt+1 >= maxAttempts {
			return resp, fmt.Errorf("%w after %d attempts (check_index=%d)",
				ErrCASMaxAttemptsExceeded, maxAttempts, failed.GetCheckIndex())
		}
		delay := casJitteredBackoff(attempt, initialBackoff, maxBackoff)
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return resp, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return lastResp, fmt.Errorf("%w after %d attempts", ErrCASMaxAttemptsExceeded, maxAttempts)
}

func casJitteredBackoff(retryIndex int, initial, maximum time.Duration) time.Duration {
	if initial <= 0 || maximum <= 0 {
		return 0
	}
	ceiling := initial
	for range min(retryIndex, 30) {
		if ceiling >= maximum/2 {
			ceiling = maximum
			break
		}
		ceiling *= 2
	}
	ceiling = min(ceiling, maximum)
	half := ceiling / 2
	span := ceiling - half
	if span <= 0 {
		return ceiling
	}
	var buf [2]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return half + time.Duration(binary.LittleEndian.Uint16(buf[:]))*span/65536
	}
	return half + span/2
}
