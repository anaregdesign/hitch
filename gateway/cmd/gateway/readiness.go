package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/hitch/gateway/internal/health"
)

const (
	catalogStartupRetry      = 250 * time.Millisecond
	catalogStartupMaxBackoff = 2 * time.Second
	catalogCheckTimeout      = 2 * time.Second
)

func gatewayHealth(ctx context.Context, listening *atomic.Bool, checkCatalog func(context.Context) error) *health.Server {
	return health.New(health.Config{
		Active:  func() bool { return ctx.Err() == nil && listening.Load() },
		Check:   func(ctx context.Context) bool { return checkCatalog(ctx) == nil },
		Timeout: catalogCheckTimeout,
	})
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
			backoff = min(backoff*2, catalogStartupMaxBackoff)
		}
	}
}

func serveGateway(parent context.Context, public *http.Server, bindPublic func() (net.Listener, error),
	probeListener net.Listener, checkCatalog func(context.Context) error,
) (err error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	var listening atomic.Bool
	probe := gatewayHealth(ctx, &listening, checkCatalog)
	if probeListener != nil {
		defer func() {
			stopCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			err = errors.Join(err, probe.Shutdown(stopCtx))
		}()
		go func() {
			if err := probe.Serve(probeListener); err != nil {
				cancel(fmt.Errorf("serve Gateway health: %w", err))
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
	listening.Store(true)
	<-ctx.Done()
	probe.Drain()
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
