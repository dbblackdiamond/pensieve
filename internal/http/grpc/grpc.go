// Package grpc hosts Pensieve's gRPC server. In Phase 0 it exposes only the
// standard gRPC health service and server reflection; domain services are
// registered here as later phases land. It is a driving (inbound) adapter — it
// translates external requests into calls on the core.
package grpc

import (
	"context"
	"fmt"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	pb "github.com/dbblackdiamond/pensieve/internal/genproto/pensievev1"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// Server wraps a gRPC server with health reporting and graceful shutdown.
type Server struct {
	addr      string
	srv       *grpc.Server
	health    *health.Server
	memory    *memoryapi.Service
	retriever *retrieval.Retriever
	reinforce Reinforcer
	now       func() int64
}

// Option configures the gRPC server.
type Option func(*Server)

// WithMemory registers the Memory service (ingest + replay). Without it the server
// serves only health + reflection.
func WithMemory(svc *memoryapi.Service) Option {
	return func(s *Server) { s.memory = svc }
}

// WithRetrieval registers the Phase-5 Retrieval service (the timeline-anchored
// retrieval primitives the external orchestrator composes).
func WithRetrieval(r *retrieval.Retriever) Option {
	return func(s *Server) { s.retriever = r }
}

// WithReinforcement registers the Phase-5 Reinforcement write API. now supplies the
// server clock for signals sent without an explicit timestamp (nil = time.Now).
func WithReinforcement(store Reinforcer, now func() int64) Option {
	return func(s *Server) { s.reinforce, s.now = store, now }
}

// New builds a gRPC server bound to addr with the health service and reflection
// registered, plus any services supplied via options.
func New(addr string, opts ...Option) *Server {
	s := &Server{addr: addr, srv: grpc.NewServer(), health: health.NewServer()}
	for _, o := range opts {
		o(s)
	}
	healthpb.RegisterHealthServer(s.srv, s.health)
	reflection.Register(s.srv)
	if s.memory != nil {
		pb.RegisterMemoryServer(s.srv, &memoryHandler{svc: s.memory})
	}
	if s.retriever != nil {
		pb.RegisterRetrievalServer(s.srv, &retrievalHandler{ret: s.retriever})
	}
	if s.reinforce != nil {
		now := s.now
		if now == nil {
			now = func() int64 { return time.Now().UTC().UnixMicro() }
		}
		pb.RegisterReinforcementServer(s.srv, &reinforcementHandler{store: s.reinforce, now: now})
	}
	return s
}

// Serve listens and serves until ctx is cancelled (graceful stop) or the server
// fails. It marks the server SERVING once the listener is bound.
func (s *Server) Serve(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("grpc listen %s: %w", s.addr, err)
	}

	s.health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	logging.Logger().Info("grpc server listening", "addr", s.addr)

	errc := make(chan error, 1)
	go func() { errc <- s.srv.Serve(lis) }()

	select {
	case <-ctx.Done():
		s.health.Shutdown()
		s.srv.GracefulStop()
		return nil
	case err := <-errc:
		return fmt.Errorf("grpc serve: %w", err)
	}
}
