package health

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func status(ctx context.Context, p *Server, path string) int {
	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
	return w.Code
}

func TestDeadlineCoalescingCacheExpiryAndDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		ctx := t.Context()
		stuck := make(chan struct{})
		p := New(Config{Check: func(ctx context.Context) bool {
			if calls.Add(1) == 1 {
				// Even a check that completes late cannot overlap its successor.
				<-stuck
			}
			return true
		}})
		first, cancel := context.WithCancel(ctx)
		disconnected := make(chan int, 1)
		go func() { disconnected <- status(first, p, "/readyz") }()
		synctest.Wait()
		if calls.Load() != 1 || status(ctx, p, "/livez") != 204 {
			t.Fatal("a blocked readiness check must not delay liveness")
		}
		replies := make(chan int, 8)
		for range cap(replies) {
			go func() { replies <- status(ctx, p, "/readyz") }()
		}
		synctest.Wait()
		cancel()
		synctest.Wait()
		if <-disconnected != 503 || len(replies) != 0 || calls.Load() != 1 {
			t.Fatal("disconnect interrupted another request or duplicated the check")
		}
		time.Sleep(2 * time.Second)
		for range cap(replies) {
			if got := <-replies; got != 503 {
				t.Fatalf("deadline returned %d", got)
			}
		}
		if status(ctx, p, "/readyz") != 503 || calls.Load() != 1 {
			t.Fatal("check restarted while the previous call was still running")
		}
		close(stuck)
		synctest.Wait()
		time.Sleep(time.Second - time.Nanosecond)
		if status(ctx, p, "/readyz") != 503 || calls.Load() != 1 {
			t.Fatal("late success accepted or negative cache expired early")
		}
		time.Sleep(time.Nanosecond)
		if status(ctx, p, "/readyz") != 204 || status(ctx, p, "/readyz") != 204 || calls.Load() != 2 {
			t.Fatal("cache did not refresh once at the exact expiry boundary")
		}
		p.Drain()
		if status(ctx, p, "/readyz") != 503 || status(ctx, p, "/livez") != 204 || calls.Load() != 2 {
			t.Fatal("drain ignored a cached success or affected liveness")
		}
	})
}

func TestAdmissionClosesDuringCheck(t *testing.T) {
	var active atomic.Bool
	active.Store(true)
	p := New(Config{Active: active.Load, Check: func(context.Context) bool {
		active.Store(false)
		return true
	}})
	if status(t.Context(), p, "/readyz") != 503 {
		t.Fatal("readiness accepted a result after local admission closed")
	}
}
