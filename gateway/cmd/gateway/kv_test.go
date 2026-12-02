package main

import (
	"errors"
	"fmt"
	"testing"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestWireErrorPreservesOutcomeDetail(t *testing.T) {
	status := connect.NewError(connect.CodeUnavailable, errors.New("Apply outcome is unknown"))
	detail, err := connect.NewErrorDetail(&kv.ErrorDetail{Reason: kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT})
	if err != nil {
		t.Fatal(err)
	}
	status.AddDetail(detail)
	if got := wireError(fmt.Errorf("SDK: %w", status)); got != status {
		t.Fatalf("wire error = %v, want %v with its unknown commit detail", got, status)
	}
}
