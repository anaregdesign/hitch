package sdk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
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

type subscriptionRecorder struct{ *httptest.ResponseRecorder }

func (subscriptionRecorder) SetReadDeadline(time.Time) error { return nil }

func TestSubscriptionAdmissionRetainsAckCapacity(t *testing.T) {
	ready := make(chan struct{}, maxSubscriptions)
	release := make(chan struct{})
	var active sync.WaitGroup
	var unblock sync.Once
	drain := func() { unblock.Do(func() { close(release) }); active.Wait() }
	defer drain()
	h := limitSubscriptions(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == messagingv1connect.MessagingServiceSubscribeProcedure {
			ready <- struct{}{}
			<-release
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	invoke := func(path string) int {
		r := httptest.NewRequest(http.MethodPost, path, nil)
		r.Header.Set("Content-Type", "application/connect+proto")
		w := subscriptionRecorder{httptest.NewRecorder()}
		h.ServeHTTP(w, r)
		if w.Code != http.StatusNoContent && !bytes.Contains(w.Body.Bytes(), []byte("resource_exhausted")) {
			t.Errorf("unexpected admission failure: HTTP %d %q", w.Code, w.Body.String())
		}
		return w.Code
	}
	for range maxSubscriptions {
		active.Go(func() { invoke(messagingv1connect.MessagingServiceSubscribeProcedure) })
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for range maxSubscriptions {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal("streams never admitted")
		}
	}
	// Bound this check even if a future regression queues excess streams.
	excess := make(chan int, 1)
	active.Go(func() { excess <- invoke(messagingv1connect.MessagingServiceSubscribeProcedure) })
	select {
	case code := <-excess:
		if code == http.StatusNoContent {
			t.Fatal("overflow admitted")
		}
	case <-ctx.Done():
		t.Fatal("overflow queued indefinitely")
	}
	if code := invoke(messagingv1connect.MessagingServiceAckProcedure); code != http.StatusNoContent {
		t.Fatalf("ACK blocked by streams: %d", code)
	}
	drain()
	if code := invoke(messagingv1connect.MessagingServiceSubscribeProcedure); code != http.StatusNoContent {
		t.Fatalf("slots were not released: %d", code)
	}
}
