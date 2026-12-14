package kv

import (
	"context"
	"errors"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

type Code uint8

const (
	CodeUnknown Code = iota
	CodeInvalidArgument
	CodeResourceExhausted
	CodeAborted
	CodeFailedPrecondition
	CodeInternal
	CodeUnavailable
	CodeDeadlineExceeded
	CodeCanceled
	CodePermissionDenied
)

// Failure carries the error information used by KV operations. The adapter
// retains the original cause so public callers can still inspect its details.
type Failure struct {
	Code    Code
	Reason  pb.ErrorReason
	Routing *cluster.RoutingFailure
	// StoreReplied distinguishes Store rejections from local failures with
	// the same code, which do not establish a definitive Apply outcome.
	StoreReplied bool
	Cause        error
}

func (e *Failure) Error() string { return e.Cause.Error() }
func (e *Failure) Unwrap() error { return e.Cause }

func status(code Code, message string) error {
	return &Failure{Code: code, Cause: errors.New(message)}
}

func detail(code Code, reason pb.ErrorReason, message string) error {
	return &Failure{Code: code, Reason: reason, Cause: errors.New(message)}
}

func failureOf(err error) *Failure {
	var failure *Failure
	errors.As(err, &failure)
	return failure
}

func routeFailure(err error) *cluster.RoutingFailure {
	if failure := failureOf(err); failure != nil {
		return failure.Routing
	}
	return nil
}

func unavailable(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		code := CodeCanceled
		if errors.Is(err, context.DeadlineExceeded) {
			code = CodeDeadlineExceeded
		}
		return &Failure{Code: code, Cause: err}
	}
	return status(CodeUnavailable, "no Store could serve the requested shard")
}
