package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

const (
	catalogStartupRetry = 250 * time.Millisecond
	catalogCheckEvery   = 2 * time.Second
	catalogCheckTimeout = 2 * time.Second
)

type readiness struct {
	ctx   context.Context
	ready atomic.Bool
}

func (r *readiness) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	switch {
	case req.URL.Path != "/readyz":
		w.WriteHeader(http.StatusNotFound)
	case req.Method != http.MethodGet:
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
	case r.ctx.Err() != nil || !r.ready.Load():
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
	ticker := time.NewTicker(catalogStartupRetry)
	defer ticker.Stop()
	for {
		if err := boundedCatalogCheck(ctx, checkCatalog); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func (r *readiness) monitor(checkCatalog func(context.Context) error) {
	ticker := time.NewTicker(catalogCheckEvery)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			r.ready.Store(boundedCatalogCheck(r.ctx, checkCatalog) == nil)
		}
	}
}

func serveGateway(parent context.Context, public *http.Server, bindPublic func() (net.Listener, error),
	probeListener net.Listener, checkCatalog func(context.Context) error,
) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	probe := &readiness{ctx: ctx}
	if probeListener != nil {
		defer probeListener.Close()
		server := &http.Server{
			Handler: probe, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second,
			WriteTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4 << 10,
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
		probe.ready.Store(true)
		monitored := make(chan struct{})
		go func() {
			defer close(monitored)
			probe.monitor(checkCatalog)
		}()
		defer func() { <-monitored }()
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
