package cli

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	grpcsrv "github.com/dbblackdiamond/pensieve/internal/http/grpc"
	restsrv "github.com/dbblackdiamond/pensieve/internal/http/rest"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// retrievalAPI bundles the Phase-5 retrieval-primitive + reinforcement surfaces so serve
// can register them on both the gRPC and REST servers. Either field may be nil.
type retrievalAPI struct {
	Retriever *retrieval.Retriever
	Reinforce grpcsrv.Reinforcer
}

// runnable is the small interface both the gRPC and REST servers satisfy.
type runnable interface {
	// Serve runs until ctx is cancelled (returning nil) or it fails (returning
	// the error). It must shut down gracefully on cancellation.
	Serve(ctx context.Context) error
}

// lagSource reports the oldest record still pending a stage (for the lag gauge).
type lagSource interface {
	OldestPending(ctx context.Context, stage meta.Stage) (time.Time, bool, error)
}

// lagInterval is the enrichment-lag reporting cadence. Shutdown is unaffected by
// it: reportLag selects on ctx.Done and returns immediately on cancellation.
const lagInterval = 10 * time.Second

// daemon is the small interface the async enrichment daemons (episoded, embedd)
// satisfy. Run blocks until ctx is cancelled (returning nil) or it fails.
type daemon interface {
	Run(ctx context.Context) error
}

// serve runs the gRPC (:9001) and REST (:9002) servers — with the memory API
// registered — plus any async enrichment daemons, until a termination signal
// arrives or any of them fails. If lag is non-nil, it also runs a periodic
// enrichment-lag reporter. The first error cancels the others and is returned
// after all have stopped.
func serve(cfg *Config, memorySvc *memoryapi.Service, api retrievalAPI, lag lagSource, daemons ...daemon) error {
	log := logging.Logger()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	grpcOpts := []grpcsrv.Option{grpcsrv.WithMemory(memorySvc)}
	restOpts := []restsrv.Option{restsrv.WithMemory(memorySvc)}
	if api.Retriever != nil {
		grpcOpts = append(grpcOpts, grpcsrv.WithRetrieval(api.Retriever))
		restOpts = append(restOpts, restsrv.WithRetrieval(api.Retriever))
	}
	if api.Reinforce != nil {
		grpcOpts = append(grpcOpts, grpcsrv.WithReinforcement(api.Reinforce, nil))
		restOpts = append(restOpts, restsrv.WithReinforcement(api.Reinforce, nil))
	}
	servers := []runnable{
		grpcsrv.New(cfg.GRPCAddr, grpcOpts...),
		restsrv.New(cfg.HTTPAddr, restOpts...),
	}

	var wg sync.WaitGroup
	errc := make(chan error, len(servers)+len(daemons))
	for _, s := range servers {
		wg.Go(func() {
			if err := s.Serve(ctx); err != nil {
				errc <- err
			}
		})
	}
	for _, d := range daemons {
		wg.Go(func() {
			if err := d.Run(ctx); err != nil {
				errc <- err
			}
		})
	}
	if lag != nil {
		wg.Go(func() { reportLag(ctx, lag, log) })
	}
	go func() {
		wg.Wait()
		close(errc)
	}()

	var firstErr error
	for err := range errc {
		if firstErr == nil {
			firstErr = err
			log.Error("server failed, shutting down", "error", err)
			stop()
		}
	}

	log.Info("pensieve stopped")
	return firstErr
}

// reportLag periodically logs how far enrichment is behind ingestion (oldest
// pending record age). When a metrics provider is wired it will also set a gauge;
// for now it surfaces the SLO signal in logs.
func reportLag(ctx context.Context, lag lagSource, log logger) {
	ticker := time.NewTicker(lagInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			oldest, any, err := lag.OldestPending(ctx, meta.StageVector)
			if err != nil {
				log.Warn("enrichment-lag probe failed", "error", err)
				continue
			}
			if !any {
				log.Debug("enrichment lag", "pending", false)
				continue
			}
			log.Info("enrichment lag", "oldest_pending_age_seconds", time.Since(oldest).Seconds())
		}
	}
}

// logger is the slice of *slog.Logger reportLag uses.
type logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
}
