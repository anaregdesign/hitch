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
	"github.com/anaregdesign/hitch/gateway/internal/kv"
	"github.com/anaregdesign/hitch/gateway/internal/metrics"
	"github.com/anaregdesign/hitch/gateway/internal/routing"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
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
	credentials, err := identity.Load(cfg.TLS, cfg.GatewayID)
	if err != nil {
		return err
	}
	seeds := make([]*cluster.StoreEndpoint, 0, len(cfg.Seeds))
	for _, seed := range cfg.Seeds {
		seeds = append(seeds, &cluster.StoreEndpoint{StoreId: seed.StoreID, Origin: seed.Origin})
	}
	router, err := routing.New(seeds, credentials.StoreClient)
	if err != nil {
		return err
	}
	defer router.Close()

	slog.Info("Gateway discovering catalog", "gateway_id", cfg.GatewayID)
	if err := awaitCatalog(ctx, router); err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}

	handler := kv.New(router, cfg.GatewayID)
	observability := metrics.New(router.RouteRefreshes)
	handler.SetApplyObserver(observability.ObserveApply)
	path, service := kvv1connect.NewKVServiceHandler(handler,
		connect.WithReadMaxBytes(maxPublicMessageBytes),
		connect.WithSendMaxBytes(maxPublicMessageBytes),
		connect.WithInterceptors(observability.Interceptor()),
	)
	mux := http.NewServeMux()
	mux.Handle(path, requireClient(service, cfg.RequestTimeout))
	mux.Handle(credentialAdminHandler(cfg.GatewayID, credentials, router.DrainIdleConnections))
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if !identity.IsOperator(r.TLS) {
			http.Error(w, "authenticated Hitch operator required", http.StatusForbidden)
			return
		}
		observability.ServeHTTP(w, r)
	})
	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           mux,
		TLSConfig:         credentials.ServerTLS(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
	}
	result := make(chan error, 1)
	go func() { result <- server.ServeTLS(listener, "", "") }()
	slog.Info("Gateway listening", "gateway_id", cfg.GatewayID, "address", listener.Addr())
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(fmt.Errorf("graceful shutdown: %w", err), server.Close())
		}
		return nil
	}
}

func awaitCatalog(ctx context.Context, router *routing.Router) error {
	const retry = 250 * time.Millisecond
	ticker := time.NewTicker(retry)
	defer ticker.Stop()
	for {
		query, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := router.Lookup(query, []byte{0, 0, 0, 1})
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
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
