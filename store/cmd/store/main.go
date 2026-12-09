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
	"syscall"
	"time"

	"github.com/anaregdesign/hitch/store/internal/config"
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

func run(ctx context.Context) (err error) {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	credentials, err := identity.Load(cfg.TLS, identity.Store(cfg.StoreID))
	if err != nil {
		return err
	}
	instance, err := node.OpenContext(ctx, cfg, credentials)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, instance.Close()) }()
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
	slog.Info("Store listening", "store_id", cfg.StoreID, "address", listener.Addr())
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		instance.BeginShutdown()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(fmt.Errorf("graceful shutdown: %w", err), server.Close())
		}
		return nil
	}
}
