package main

import (
	"context"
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
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
	"github.com/anaregdesign/hitch/sdk"
)

// RPC envelopes can add a signed operation, lease or event metadata.
// The SDK separately enforces the 4 MiB limit on logical requests.
const maxPublicMessageBytes = 4<<20 + 1024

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
	subscriptions, err := sdk.NewGatewaySubscriptions(os.LookupEnv)
	if err != nil {
		return err
	}
	observability := metrics.New()
	prewriteLimit := cfg.ParallelSecondaryPrewriteLimit
	if prewriteLimit <= 1 {
		prewriteLimit = 1
	}
	credentials, err := identity.Load(cfg.TLS, cfg.GatewayID, sdk.DirectConfig{
		SeedStores:                      seedStores,
		OperationTimeout:                cfg.RequestTimeout,
		Observe:                         observability.Observe,
		ParallelSecondaryPrewriteLimit:  prewriteLimit,
		DisableCachedPrimaryFinishRoute: !cfg.CachedPrimaryFinishRoute,
	})
	if err != nil {
		return err
	}
	defer credentials.Close()

	opts := []connect.HandlerOption{
		connect.WithReadMaxBytes(maxPublicMessageBytes),
		connect.WithSendMaxBytes(maxPublicMessageBytes),
		connect.WithInterceptors(observability),
	}
	mux := http.NewServeMux()
	path, service := sdk.NewGatewayKVHandler(identity.Client, identity.SigningKey, opts...)
	mux.Handle(path, requirePrincipal(credentials, "client", service, cfg.RequestTimeout))
	path, service = sdk.NewGatewayMessagingHandler(identity.Client, opts...)
	mux.Handle(path, requirePrincipal(credentials, "client", subscriptions.Wrap(service), cfg.RequestTimeout))
	path, service = sdk.NewGatewaySubscriptionSetHandler(identity.Client, opts...)
	mux.Handle(path, requirePrincipal(credentials, "client", subscriptions.Wrap(service), cfg.RequestTimeout))
	path, service = sdk.NewGatewayAssignmentBatchHandler(identity.Client, append(opts, connect.WithSendMaxBytes(8<<20), connect.WithReadMaxBytes(256<<10))...)
	mux.Handle(path, requirePrincipal(credentials, "client", service, cfg.RequestTimeout))
	path, service = sdk.NewGatewayTopicMetadataHandler(identity.Client, opts...)
	mux.Handle(path, requirePrincipal(credentials, "client", service, cfg.RequestTimeout))
	path, service = sdk.NewGatewayTopicAdminHandler(identity.Admin, opts...)
	mux.Handle(path, requirePrincipal(credentials, "operator", service, cfg.RequestTimeout))
	path, service = sdk.NewGatewayAssignmentHandler(identity.Client, opts...)
	mux.Handle(path, requirePrincipal(credentials, "client", service, cfg.RequestTimeout))
	path, service = sdk.NewGatewayAssignmentWatchHandler(identity.Client, opts...)
	mux.Handle(path, requirePrincipal(credentials, "client", subscriptions.Wrap(service), cfg.RequestTimeout))
	path, service = sdk.NewGatewayAdminHandler(identity.Admin, opts...)
	mux.Handle(path, requirePrincipal(credentials, "operator", service, cfg.RequestTimeout))
	mux.Handle(credentialAdminHandler(cfg.GatewayID, credentials))
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if !credentials.IsOperator(r.TLS) {
			http.Error(w, "authenticated Hitch operator required", http.StatusForbidden)
			return
		}
		observability.ServeHTTP(w, r)
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			subscriptions.WriteMetrics(w)
		}
	})
	server := &http.Server{
		Handler:           mux,
		TLSConfig:         credentials.ServerTLS(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       cfg.RequestTimeout,
		IdleTimeout:       time.Minute,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams:          1024,
			MaxReadFrameSize:              64 << 10,
			MaxReceiveBufferPerConnection: 3 << 20,
			MaxReceiveBufferPerStream:     1 << 20,
		},
	}
	server.RegisterOnShutdown(credentials.Close)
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
	return serveGateway(ctx, server, bindPublic, probeListener, credentials.Ping)
}

func requirePrincipal(credentials *identity.Credentials, role string, next http.Handler, timeout time.Duration) http.Handler {
	errorWriter := connect.NewErrorWriter()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The SDK bounds the opening read and each downstream write.
		// Both subscriptions remain pinned to this credential generation.
		stream := r.URL.Path == messagingv1connect.MessagingServiceSubscribeProcedure ||
			r.URL.Path == messagingv1connect.SubscriptionSetServiceSubscribeManyProcedure || r.URL.Path == messagingv1connect.AssignmentWatchServiceWatchAssignmentsProcedure
		ctx, release, err := credentials.Authenticate(r.Context(), r.TLS, role, stream)
		if err != nil {
			_ = errorWriter.Write(w, r, err)
			return
		}
		defer release()
		if !stream {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
			deadline, _ := ctx.Deadline()
			controller := http.NewResponseController(w)
			if err := controller.SetWriteDeadline(deadline); err == nil {
				defer controller.SetWriteDeadline(time.Time{})
			}
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
