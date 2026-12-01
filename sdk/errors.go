package sdk

import (
	"errors"
	"fmt"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

var (
	ErrUnknownCommit       = errors.New("Apply may have committed")
	ErrReadViewChanged     = errors.New("read view changed")
	ErrCrossShard          = errors.New("the keys span more than one shard")
	ErrInvalidCursor       = errors.New("invalid scan cursor")
	ErrTransactionConflict = errors.New("transaction conflict")
)

// RPCError retains the Connect error and its public Hitch reason. Use
// errors.Is with the named SDK errors or errors.As for the original
// [connect.Error] and its details.
type RPCError struct {
	Code   connect.Code
	Reason kv.ErrorReason
	cause  error
}

func (e *RPCError) Error() string {
	if e.Reason == kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
		return fmt.Sprintf("%v: %v", ErrUnknownCommit, e.cause)
	}
	return e.cause.Error()
}

func (e *RPCError) Unwrap() error {
	return e.cause
}

func (e *RPCError) Is(target error) bool {
	switch e.Reason {
	case kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT:
		return target == ErrUnknownCommit
	case kv.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED:
		return target == ErrReadViewChanged
	case kv.ErrorReason_ERROR_REASON_CROSS_SHARD:
		return target == ErrCrossShard
	case kv.ErrorReason_ERROR_REASON_INVALID_CURSOR:
		return target == ErrInvalidCursor
	case kv.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT:
		return target == ErrTransactionConflict
	default:
		return false
	}
}

func publicError(err error) *RPCError {
	result := &RPCError{Code: connect.CodeOf(err), cause: err}
	var remote *connect.Error
	if errors.As(err, &remote) {
		for _, detail := range remote.Details() {
			value, err := detail.Value()
			if reason, ok := value.(*kv.ErrorDetail); err == nil && ok {
				result.Reason = reason.Reason
				if result.Reason == kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
					break
				}
			}
		}
	}
	return result
}

func invalidRequest(message string) error {
	return publicError(connect.NewError(connect.CodeInvalidArgument, errors.New(message)))
}

func applyError(err error) error {
	result := publicError(err)
	if result.Reason == kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
		return result
	}
	if connect.IsWireError(err) {
		switch result.Code {
		case connect.CodeInvalidArgument, connect.CodePermissionDenied, connect.CodeUnauthenticated,
			connect.CodeResourceExhausted, connect.CodeAborted, connect.CodeUnimplemented:
			return result
		}
	}
	result.Reason = kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT
	return result
}
