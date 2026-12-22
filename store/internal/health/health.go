// Package health serves anonymous liveness and readiness on a private listener.
package health

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// Config supplies the local admission predicate. An omitted predicate succeeds.
type Config struct {
	Active func() bool
}

// Server serves only local process status. A Store never probes its peers.
type Server struct {
	active   func() bool
	draining atomic.Bool
	http     *http.Server
}

func New(cfg Config) *Server {
	s := &Server{active: cfg.Active}
	s.http = &http.Server{
		Handler: s, DisableGeneralOptionsHandler: true,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second,
		WriteTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4096,
	}
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	path := r.URL.EscapedPath()
	switch {
	case path != "/readyz" && path != "/livez":
		w.WriteHeader(http.StatusNotFound)
	case r.Method != http.MethodGet && r.Method != http.MethodHead:
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
	case path == "/readyz" && !s.ready(r.Context()):
		w.WriteHeader(http.StatusServiceUnavailable)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) ready(ctx context.Context) bool {
	return ctx.Err() == nil && (s.active == nil || s.active()) && !s.draining.Load()
}

// Serve takes ownership of ln. Shutdown returns Serve cleanly.
func (s *Server) Serve(ln net.Listener) error {
	err := s.http.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Drain permanently withdraws readiness while keeping liveness available.
func (s *Server) Drain() { s.draining.Store(true) }

func (s *Server) Shutdown(ctx context.Context) error {
	s.Drain()
	return s.http.Shutdown(ctx)
}
