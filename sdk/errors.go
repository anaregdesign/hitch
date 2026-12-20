package sdk

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
)

var (
	ErrPermissionDenied  = errors.New("permission denied")
	ErrUnavailable       = errors.New("service unavailable")
	ErrResourceExhausted = errors.New("resource exhausted")
	ErrInvalidArgument   = errors.New("invalid argument")
	ErrUnauthenticated   = errors.New("unauthenticated")

	ErrOperationExpired       = errors.New("operation ID expired")
	ErrUnknownCommit          = errors.New("Apply may have committed")
	ErrReadViewChanged        = errors.New("read view changed")
	ErrCrossShard             = errors.New("the keys span more than one shard")
	ErrInvalidCursor          = errors.New("invalid scan cursor")
	ErrTransactionConflict    = errors.New("transaction conflict")
	ErrCASMaxAttemptsExceeded = errors.New("CAS retry limit exceeded")
)

// RPCError retains the Connect error and its public Hitch reason. Use
// errors.Is with the named SDK errors or errors.As for the original
// [connect.Error] and its details.
type RPCError struct {
	Code   connect.Code
	Reason ErrorReason
	cause  error
}

func (e *RPCError) Error() string {
	if e.Reason == ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
		return fmt.Sprintf("%v: %v", ErrUnknownCommit, e.cause)
	}
	return e.cause.Error()
}

func (e *RPCError) Unwrap() error {
	return e.cause
}

func (e *RPCError) Is(target error) bool {
	switch e.Code {
	case connect.CodeDeadlineExceeded:
		if target == context.DeadlineExceeded {
			return true
		}
	case connect.CodeCanceled:
		if target == context.Canceled {
			return true
		}
	case connect.CodePermissionDenied:
		if target == ErrPermissionDenied {
			return true
		}
	case connect.CodeUnauthenticated:
		if target == ErrUnauthenticated {
			return true
		}
	case connect.CodeInvalidArgument:
		if target == ErrInvalidArgument {
			return true
		}
	case connect.CodeResourceExhausted:
		if target == ErrResourceExhausted {
			return true
		}
	case connect.CodeUnavailable:
		if target == ErrUnavailable {
			return true
		}
	case connect.CodeOutOfRange:
		if target == ErrOffsetExpired {
			return true
		}
	}
	switch e.Reason {
	case ErrorReason_ERROR_REASON_SNAPSHOT_EXPIRED:
		return target == ErrSnapshotExpired
	case ErrorReason_ERROR_REASON_OPERATION_EXPIRED:
		return target == ErrOperationExpired
	case ErrorReason_ERROR_REASON_UNKNOWN_COMMIT:
		return target == ErrUnknownCommit
	case ErrorReason_ERROR_REASON_READ_VIEW_CHANGED:
		return target == ErrReadViewChanged
	case ErrorReason_ERROR_REASON_CROSS_SHARD:
		return target == ErrCrossShard
	case ErrorReason_ERROR_REASON_INVALID_CURSOR:
		return target == ErrInvalidCursor
	case ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT:
		return target == ErrTransactionConflict
	default:
		return false
	}
}

func normalizeError(err error) error {
	if err == nil {
		return nil
	}
	return publicError(err)
}

func publicError(err error) *RPCError {
	if already, ok := err.(*RPCError); ok {
		return already
	}
	err = connectError(err)
	if connect.CodeOf(err) == connect.CodeUnknown {
		switch {
		case errors.Is(err, context.Canceled):
			err = connect.NewError(connect.CodeCanceled, err)
		case errors.Is(err, context.DeadlineExceeded):
			err = connect.NewError(connect.CodeDeadlineExceeded, err)
		}
	}
	result := &RPCError{Code: connect.CodeOf(err), cause: err}
	var remote *connect.Error
	if errors.As(err, &remote) {
		for _, detail := range remote.Details() {
			value, err := detail.Value()
			if reason, ok := value.(*ErrorDetail); err == nil && ok {
				result.Reason = reason.Reason
				if result.Reason == ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
					break
				}
			}
		}
	}
	return result
}

func connectError(err error) error {
	var failure *kv.Failure
	if !errors.As(err, &failure) {
		return err
	}
	var wire *connect.Error
	if errors.As(failure.Cause, &wire) {
		return failure.Cause
	}
	wire = connect.NewError(connectCode(failure.Code), failure.Cause)
	if failure.Reason != ErrorReason_ERROR_REASON_UNSPECIFIED {
		detail, err := connect.NewErrorDetail(&ErrorDetail{Reason: failure.Reason})
		if err != nil {
			return connect.NewError(connect.CodeInternal, fmt.Errorf("encode Hitch error detail: %w", err))
		}
		wire.AddDetail(detail)
	}
	return wire
}

func connectCode(code kv.Code) connect.Code {
	switch code {
	case kv.CodePermissionDenied:
		return connect.CodePermissionDenied
	case kv.CodeInvalidArgument:
		return connect.CodeInvalidArgument
	case kv.CodeResourceExhausted:
		return connect.CodeResourceExhausted
	case kv.CodeAborted:
		return connect.CodeAborted
	case kv.CodeFailedPrecondition:
		return connect.CodeFailedPrecondition
	case kv.CodeInternal:
		return connect.CodeInternal
	case kv.CodeUnavailable:
		return connect.CodeUnavailable
	case kv.CodeDeadlineExceeded:
		return connect.CodeDeadlineExceeded
	case kv.CodeCanceled:
		return connect.CodeCanceled
	default:
		return connect.CodeUnknown
	}
}

func invalidRequest(message string) error {
	return publicError(connect.NewError(connect.CodeInvalidArgument, errors.New(message)))
}
