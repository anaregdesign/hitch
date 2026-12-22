// Package health serves anonymous liveness and readiness on a private listener.
package health

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// Config predicates must be concurrency-safe. Omitted predicates succeed.
type Config struct {
	Active  func() bool                // Local admission gate, checked even on cache hits.
	Check   func(context.Context) bool // Must respect cancellation and the deadline.
	Timeout time.Duration              // Defaults to two seconds.
}

type result struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	ok     bool
	until  time.Time
}

// Server owns one HTTP listener and at most one outstanding check.
type Server struct {
	cfg      Config
	http     *http.Server
	mu       sync.Mutex
	draining bool
	last     *result
}

// New builds a Server without opening a listener.
func New(cfg Config) *Server {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 2 * time.Second
	}
	s := &Server{cfg: cfg}
	s.http = &http.Server{
		Handler: s, DisableGeneralOptionsHandler: true,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second,
		WriteTimeout: cfg.Timeout + time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4096,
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

func passes(f func() bool) bool { return f == nil || f() }

func (s *Server) ready(ctx context.Context) bool {
	if !passes(s.cfg.Active) || ctx.Err() != nil {
		return false
	}
	r, allowed := s.acquire()
	if !allowed {
		return false
	}
	if r != nil {
		select {
		case <-ctx.Done():
			return false
		case <-r.ctx.Done():
			// Completion also releases the timer. Only published results count.
			select {
			case <-r.done:
			default:
				return false
			}
		case <-r.done:
		}
		if !r.ok {
			return false
		}
	}
	if !passes(s.cfg.Active) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.draining
}

func (s *Server) acquire() (*result, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining || s.cfg.Check == nil {
		return nil, !s.draining
	}
	if r := s.last; r != nil {
		select {
		case <-r.done:
			if time.Now().Before(r.until) {
				return r, true
			}
		default:
			return r, true
		}
	}
	// A single request's cancellation must not interrupt other waiters.
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeout)
	r := &result{ctx: ctx, cancel: cancel, done: make(chan struct{})}
	s.last = r
	go func() {
		defer cancel()
		ok := s.cfg.Check(ctx)
		deadline, _ := ctx.Deadline()
		now := time.Now()
		r.ok = ok && ctx.Err() == nil && now.Before(deadline)
		r.until = now.Add(time.Second)
		close(r.done)
	}()
	return r, true
}

// Serve takes ownership of ln. Shutdown returns Serve cleanly.
func (s *Server) Serve(ln net.Listener) error {
	err := s.http.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Drain irreversibly closes readiness admission and cancels any shared check.
func (s *Server) Drain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.draining = true
	if s.last != nil {
		s.last.cancel()
	}
}

// Shutdown drains and waits for both HTTP handlers and the check to stop.
func (s *Server) Shutdown(ctx context.Context) error {
	s.Drain()
	err := s.http.Shutdown(ctx)
	s.mu.Lock()
	r := s.last
	s.mu.Unlock()
	if r != nil {
		select {
		case <-r.done:
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
	return err
}
