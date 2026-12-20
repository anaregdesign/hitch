package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"sync"
	"time"
)

const (
	catalogStartupRetry = 250 * time.Millisecond
	catalogCheckEvery   = 2 * time.Second
	catalogCheckTimeout = 2 * time.Second
)

// Readiness is demand driven. Concurrent probes share a bounded Catalog
// lookup and its result. No timer, goroutine or RPC runs between probes.
type readiness struct {
	ctx       context.Context
	check     func(context.Context) error
	mu        sync.Mutex
	listening bool
	ready     bool
	next      time.Time
}

func (r *readiness) start() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listening, r.ready = true, true
	r.next = time.Now().Add(catalogCheckEvery)
}

func (r *readiness) healthy() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.listening || r.ctx.Err() != nil {
		return false
	}
	if !time.Now().Before(r.next) {
		r.ready = boundedCatalogCheck(r.ctx, r.check) == nil
		r.next = time.Now().Add(catalogCheckEvery)
	}
	return r.ready && r.ctx.Err() == nil
}

func (r *readiness) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	switch {
	case req.URL.Path != "/readyz":
		w.WriteHeader(http.StatusNotFound)
	case req.Method != http.MethodGet:
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
	case !r.healthy():
		w.WriteHeader(http.StatusServiceUnavailable)
	default:
		w.WriteHeader(http.StatusOK)
	}
}

func boundedCatalogCheck(ctx context.Context, checkCatalog func(context.Context) error) error {
	query, cancel := context.WithTimeout(ctx, catalogCheckTimeout)
	defer cancel()
	return checkCatalog(query)
}

func awaitCatalog(ctx context.Context, checkCatalog func(context.Context) error) error {
	backoff := catalogStartupRetry
	for {
		if err := boundedCatalogCheck(ctx, checkCatalog); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(backoff/2 + rand.N(backoff/2)):
			backoff = min(backoff*2, catalogCheckEvery)
		}
	}
}

func serveGateway(parent context.Context, public *http.Server, bindPublic func() (net.Listener, error),
	probeListener net.Listener, checkCatalog func(context.Context) error,
) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	probe := &readiness{ctx: ctx, check: checkCatalog}
	if probeListener != nil {
		defer probeListener.Close()
		server := &http.Server{
			Handler: probe, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second,
			WriteTimeout: catalogCheckTimeout + time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4 << 10,
		}
		defer server.Close()
		go func() {
			if err := server.Serve(probeListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				cancel(fmt.Errorf("serve Gateway readiness: %w", err))
			}
		}()
	}
	if err := awaitCatalog(ctx, checkCatalog); err != nil {
		return gatewayStopError(err)
	}
	if ctx.Err() != nil {
		return gatewayStopError(context.Cause(ctx))
	}
	publicListener, err := bindPublic()
	if err != nil {
		return fmt.Errorf("listen for Gateway RPCs: %w", err)
	}
	defer publicListener.Close()
	go func() {
		if err := public.ServeTLS(publicListener, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cancel(fmt.Errorf("serve Gateway RPCs: %w", err))
		}
	}()
	if probeListener != nil {
		probe.start()
	}
	<-ctx.Done()
	shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if err := public.Shutdown(shutdown); err != nil {
		return errors.Join(gatewayStopError(context.Cause(ctx)), fmt.Errorf("graceful shutdown: %w", err), public.Close())
	}
	return gatewayStopError(context.Cause(ctx))
}

func gatewayStopError(cause error) error {
	if errors.Is(cause, context.Canceled) {
		return nil
	}
	return cause
}
