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

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/config"
	"github.com/anaregdesign/hitch/gateway/internal/identity"
	"github.com/anaregdesign/hitch/gateway/internal/metrics"
	"github.com/anaregdesign/hitch/sdk"
)

const maxPublicMessageBytes = 4 << 20

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("Gateway stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	seedStores := make([]sdk.SeedStore, 0, len(cfg.SeedStores))
	for _, seedStore := range cfg.SeedStores {
		seedStores = append(seedStores, sdk.SeedStore(seedStore))
	}
	observability := metrics.New()
	prewriteLimit := cfg.ParallelSecondaryPrewriteLimit
	if prewriteLimit <= 1 {
		prewriteLimit = 1
	}
	credentials, err := identity.Load(cfg.TLS, cfg.GatewayID, sdk.Config{
		SeedStores:                      seedStores,
		OperationTimeout:                cfg.RequestTimeout,
		Observe:                         observability.Observe,
		ParallelSecondaryPrewriteLimit:  prewriteLimit,
		CachedPrimaryFinishRoute:        cfg.CachedPrimaryFinishRoute,
		DisableCachedPrimaryFinishRoute: !cfg.CachedPrimaryFinishRoute,
	})
	if err != nil {
		return err
	}
	defer credentials.Close()

	path, service := newKVServiceHandler(kvService{credentials},
		connect.WithReadMaxBytes(maxPublicMessageBytes),
		connect.WithSendMaxBytes(maxPublicMessageBytes),
		connect.WithInterceptors(observability.Interceptor()),
	)
	mux := http.NewServeMux()
	mux.Handle(path, requireClient(service, cfg.RequestTimeout))
	mux.Handle(credentialAdminHandler(cfg.GatewayID, credentials))
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if !identity.IsOperator(r.TLS) {
			http.Error(w, "authenticated Hitch operator required", http.StatusForbidden)
			return
		}
		observability.ServeHTTP(w, r)
	})
	server := &http.Server{
		Handler:           mux,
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
	var probeListener net.Listener
	if cfg.ReadinessAddr != "" {
		probeListener, err = net.Listen("tcp", cfg.ReadinessAddr)
		if err != nil {
			return fmt.Errorf("listen for Gateway readiness: %w", err)
		}
		slog.Info("Gateway readiness listening", "gateway_id", cfg.GatewayID, "address", probeListener.Addr())
	}
	bindPublic := func() (net.Listener, error) {
		listener, err := net.Listen("tcp", cfg.ListenAddr)
		if err == nil {
			slog.Info("Gateway listening", "gateway_id", cfg.GatewayID, "address", listener.Addr())
		}
		return listener, err
	}
	slog.Info("Gateway checking catalog availability", "gateway_id", cfg.GatewayID)
	return serveGateway(ctx, server, bindPublic, probeListener, func(ctx context.Context) error {
		return credentials.Client().Ping(ctx)
	})
}

func requireClient(next http.Handler, timeout time.Duration) http.Handler {
	errorWriter := connect.NewErrorWriter()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !identity.IsClient(r.TLS) {
			_ = errorWriter.Write(w, r, connect.NewError(connect.CodePermissionDenied,
				errors.New("public KV operations require the Hitch client role")))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
