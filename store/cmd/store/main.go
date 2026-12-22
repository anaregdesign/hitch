package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/health"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/node"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("Store stopped", "error", err)
		os.Exit(1)
	}
}

func storeHealth(ctx context.Context, serving *atomic.Pointer[node.Node]) *health.Server {
	return health.New(health.Config{Active: func() bool {
		n := serving.Load()
		return n != nil && ctx.Err() == nil && n.AcceptingRPCs()
	}})
}

func run(parent context.Context) (err error) {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	credentials, err := identity.Load(cfg.TLS, identity.Store(cfg.StoreID))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	var serving atomic.Pointer[node.Node]
	probe := storeHealth(ctx, &serving)
	if cfg.HealthAddr != "" {
		ln, listenErr := net.Listen("tcp", cfg.HealthAddr)
		if listenErr != nil {
			return fmt.Errorf("listen for Store health: %w", listenErr)
		}
		slog.Info("Store health listening", "store_id", cfg.StoreID, "address", ln.Addr())
		defer func() {
			stopCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			err = errors.Join(err, probe.Shutdown(stopCtx))
		}()
		go func() {
			if err := probe.Serve(ln); err != nil {
				cancel(fmt.Errorf("serve Store health: %w", err))
			}
		}()
	}

	instance, err := node.OpenContext(ctx, cfg, credentials)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, instance.Close()) }()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           instance.Handler(),
		TLSConfig:         credentials.ServerTLS(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams:          1024,
			MaxReadFrameSize:              64 << 10,
			MaxReceiveBufferPerConnection: 3 << 20,
			MaxReceiveBufferPerStream:     1 << 20,
		},
	}
	result := make(chan error, 1)
	go func() { result <- server.ServeTLS(listener, "", "") }()
	// Publish only once recovery and the RPC bind both succeeded.
	serving.Store(instance)
	defer probe.Drain()
	slog.Info("Store listening", "store_id", cfg.StoreID, "address", listener.Addr())
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		probe.Drain()
		instance.BeginShutdown()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(fmt.Errorf("graceful shutdown: %w", err), server.Close())
		}
		if cause := context.Cause(ctx); !errors.Is(cause, context.Canceled) {
			return cause
		}
		return nil
	}
}
