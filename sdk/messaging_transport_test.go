package sdk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"connectrpc.com/connect"
)

func TestDeliveryTransportFailures(t *testing.T) {
	reset := &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
	cancel := errors.New("stream error: stream ID 7; CANCEL; received from peer")
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{connect.NewError(connect.CodeInternal, fmt.Errorf("incomplete envelope: %w", reset)), true},
		{connect.NewError(connect.CodeUnknown, fmt.Errorf("read enveloped message: %w", reset)), true},
		{connect.NewError(connect.CodeCanceled, cancel), true},
		{connect.NewError(connect.CodeInternal, io.ErrUnexpectedEOF), true},
		{connect.NewError(connect.CodeInternal, errors.New("invalid envelope")), false},
		{connect.NewError(connect.CodeCanceled, context.Canceled), false},
		{connect.NewWireError(connect.CodeCanceled, cancel), false},
		{connect.NewWireError(connect.CodeAborted, reset), false},
		{connect.NewWireError(connect.CodePermissionDenied, io.EOF), false},
	} {
		if got := temporaryDelivery(tc.err); got != tc.retry {
			t.Errorf("temporaryDelivery(%v) = %v, want %v", tc.err, got, tc.retry)
		}
	}
}
