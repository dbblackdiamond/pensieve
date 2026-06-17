// Package rest hosts Pensieve's REST/HTTP surface. In Phase 0 it exposes only
// liveness/readiness probes; the gRPC-gateway-backed API lands in later phases.
// It is a driving (inbound) adapter.
package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

const shutdownTimeout = 5 * time.Second

// Server wraps an http.Server exposing health endpoints (and, when configured, the
// JSON memory API) with graceful shutdown.
type Server struct {
	addr   string
	srv    *http.Server
	memory *memoryapi.Service
}

// Option configures the REST server.
type Option func(*Server)

// WithMemory registers the JSON memory API (/v1/ingest, /v1/replay, ...). Without
// it the server serves only health probes.
func WithMemory(svc *memoryapi.Service) Option {
	return func(s *Server) { s.memory = svc }
}

// New builds a REST server bound to addr with /healthz and /readyz registered,
// plus any handlers supplied via options.
func New(addr string, opts ...Option) *Server {
	s := &Server{addr: addr}
	for _, o := range opts {
		o(s)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", health)
	mux.HandleFunc("/readyz", health)
	if s.memory != nil {
		s.registerMemory(mux)
	}
	s.srv = &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

// Serve listens and serves until ctx is cancelled (graceful shutdown) or the
// server fails.
func (s *Server) Serve(ctx context.Context) error {
	logging.Logger().Info("rest server listening", "addr", s.addr)

	errc := make(chan error, 1)
	go func() {
		if err := s.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := s.srv.Shutdown(shutCtx); err != nil {
			return err
		}
		return nil
	case err := <-errc:
		return err
	}
}

func health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}
