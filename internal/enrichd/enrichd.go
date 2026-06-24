// Package enrichd is the async extraction daemon — the first stage on the shared
// enrichment substrate (design §13). It consumes enrichment tasks as consumer
// group "enrichd", runs the structured Extractor over each raw turn, and persists
// entities/claims/relations + a graph-sync outbox event through the EnrichmentStore
// — all in one transaction the store owns, so processing_state.extraction_status
// can never disagree with the job.
//
// Three drivers share one idempotent code path (processAnchor): the consume loop
// (event-driven first attempt), a retry scheduler (time-driven backoff via
// DueJobs), and a reaper (crash recovery via ReapStaleJobs). A lease-aware ClaimJob
// guarantees exactly one of them runs a given job at a time. Following the *d
// idiom, the daemon declares the small ports it needs.
// See docs/specs/2026-06-18-phase-3-enrichment-substrate.md.
package enrichd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// ConsumerGroup is the consumer-group name enrichd reads under (fan-out: it sees
// every record alongside episoded and embedd).
const ConsumerGroup = "enrichd"

// Consumer pulls enrichment tasks (fan-out group).
type Consumer interface {
	Consume(ctx context.Context, group string, max int) ([]queue.EnrichmentTask, error)
}

// Resolver resolves anchors to records (subset of timeline.Store).
type Resolver interface {
	Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error)
}

// Config wires the daemon's collaborators and tuning knobs.
type Config struct {
	Consumer  Consumer
	Resolver  Resolver
	Extractor enrichment.Extractor
	Store     enrichment.Store

	BatchSize    int                              // tasks per Consume; default 32
	LeaseTTL     time.Duration                    // running-job lease; default 5m
	PollInterval time.Duration                    // retry + reaper cadence; default 10s
	Backoff      func(attempts int) time.Duration // retry backoff; default exponential (base 30s)
	Clock        func() time.Time                 // injectable for tests; default time.Now
}

// Daemon is the extraction daemon.
type Daemon struct {
	consumer  Consumer
	resolver  Resolver
	extractor enrichment.Extractor
	store     enrichment.Store

	batch    int
	leaseTTL time.Duration
	poll     time.Duration
	backoff  func(int) time.Duration
	clock    func() time.Time
}

// New builds the extraction daemon, applying defaults for the optional knobs.
func New(cfg Config) *Daemon {
	d := &Daemon{
		consumer:  cfg.Consumer,
		resolver:  cfg.Resolver,
		extractor: cfg.Extractor,
		store:     cfg.Store,
		batch:     cfg.BatchSize,
		leaseTTL:  cfg.LeaseTTL,
		poll:      cfg.PollInterval,
		backoff:   cfg.Backoff,
		clock:     cfg.Clock,
	}
	if d.batch <= 0 {
		d.batch = 32
	}
	if d.leaseTTL <= 0 {
		d.leaseTTL = 5 * time.Minute
	}
	if d.poll <= 0 {
		d.poll = 10 * time.Second
	}
	if d.backoff == nil {
		d.backoff = defaultBackoff
	}
	if d.clock == nil {
		d.clock = time.Now
	}
	return d
}

// defaultBackoff is exponential off a 30s base, capped at ~16x (8m).
func defaultBackoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	shift := min(attempts-1, 4)
	return 30 * time.Second * (1 << shift)
}

// Run drives the consume loop plus the retry scheduler and reaper until ctx is
// cancelled (a clean stop returns nil). The three drivers are idempotent against
// the lease-guarded ClaimJob, so they never double-process a job.
func (d *Daemon) Run(ctx context.Context) error {
	errc := make(chan error, 1)
	go func() { errc <- d.consumeLoop(ctx) }()
	go d.pollLoop(ctx, "retry", d.retryDue)
	go d.pollLoop(ctx, "reaper", d.reapStale)

	select {
	case <-ctx.Done():
		return nil
	case err := <-errc:
		return err
	}
}

func (d *Daemon) consumeLoop(ctx context.Context) error {
	for {
		batch, err := d.consumer.Consume(ctx, ConsumerGroup, d.batch)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return fmt.Errorf("enrichd consume: %w", err)
		}
		if err := d.ProcessBatch(ctx, batch); err != nil {
			return err
		}
	}
}

// pollLoop runs fn on a ticker until ctx is cancelled. A poll error is logged, not
// fatal (the next tick retries) — a transient DB blip must not kill the daemon.
func (d *Daemon) pollLoop(ctx context.Context, name string, fn func(context.Context) error) {
	ticker := time.NewTicker(d.poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := fn(ctx); err != nil && ctx.Err() == nil {
				logging.Logger().Warn("enrichd poll failed", "poll", name, "error", err)
			}
		}
	}
}

// ProcessBatch processes a batch of consumed tasks. A per-task failure is recorded
// (FailJob) and does not abort the batch; only a context error propagates.
// Exported so tests can drive a single batch deterministically.
func (d *Daemon) ProcessBatch(ctx context.Context, tasks []queue.EnrichmentTask) error {
	for _, t := range tasks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := d.processAnchor(ctx, t.Anchor); err != nil {
			return err
		}
	}
	return nil
}

// retryDue re-drives jobs whose backoff has elapsed.
func (d *Daemon) retryDue(ctx context.Context) error {
	jobs, err := d.store.DueJobs(ctx, enrichment.JobExtract, d.clock(), d.batch)
	if err != nil {
		return err
	}
	return d.processJobs(ctx, jobs)
}

// reapStale re-drives jobs whose lease has expired (crash recovery).
func (d *Daemon) reapStale(ctx context.Context) error {
	jobs, err := d.store.ReapStaleJobs(ctx, enrichment.JobExtract, d.clock(), d.batch)
	if err != nil {
		return err
	}
	return d.processJobs(ctx, jobs)
}

func (d *Daemon) processJobs(ctx context.Context, jobs []enrichment.Job) error {
	for _, j := range jobs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := d.processAnchor(ctx, j.Key.Anchor); err != nil {
			return err
		}
	}
	return nil
}

// processAnchor is the single idempotent extraction path shared by all three
// drivers. It resolves the record, claims its job (lease-guarded), extracts, and
// writes or fails — returning an error only for a context cancellation (per-record
// failures are recorded in the substrate, not propagated).
func (d *Daemon) processAnchor(ctx context.Context, anchor memory.Anchor) error {
	res, err := d.resolver.Resolve(ctx, []memory.Anchor{anchor})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Target not yet visible (out-of-order) — leave pending; backfill/retry re-drives.
		return nil
	}
	if len(res) == 0 || res[0].Kind != memory.ResolveFound {
		return nil
	}
	rec := res[0].Record
	if rec.RecordType != memory.RecordTypeRawTurn {
		return nil // synthetic enrichment records are not extraction inputs
	}

	now := d.clock()
	key := enrichment.JobKey{Anchor: anchor, Type: enrichment.JobExtract, ModelVersion: d.extractor.Version()}
	job, claimed, err := d.store.ClaimJob(ctx, key, rec.ParticipantID, now, d.leaseTTL)
	if err != nil {
		return ctxErrOrNil(ctx, err)
	}
	if !claimed {
		return nil // already done, or in flight under a live lease
	}

	ex, err := d.extractor.Extract(ctx, rec)
	if err != nil {
		terminal := job.Attempts >= job.MaxAttempts
		next := now.Add(d.backoff(job.Attempts))
		if ferr := d.store.FailJob(ctx, job.ID, anchor, job.Attempts, next, err.Error(), terminal); ferr != nil {
			return ctxErrOrNil(ctx, ferr)
		}
		return nil
	}

	if werr := d.store.WriteExtraction(ctx, job.ID, anchor, ex, buildEvents(ex)); werr != nil {
		return ctxErrOrNil(ctx, werr)
	}
	return nil
}

// buildEvents emits one graph-sync outbox event per non-empty extraction kind.
// graphd (Phase 4) joins back to the extracted_* rows via source_job_id, so the
// payload is a lightweight trigger (the count), not the rows themselves.
func buildEvents(ex enrichment.Extraction) []enrichment.GraphSyncEvent {
	var out []enrichment.GraphSyncEvent
	if n := len(ex.Entities); n > 0 {
		out = append(out, enrichment.GraphSyncEvent{Type: enrichment.EventEntitiesExtracted, Payload: countPayload(n)})
	}
	if n := len(ex.Claims); n > 0 {
		out = append(out, enrichment.GraphSyncEvent{Type: enrichment.EventClaimsExtracted, Payload: countPayload(n)})
	}
	if n := len(ex.Relations); n > 0 {
		out = append(out, enrichment.GraphSyncEvent{Type: enrichment.EventRelationsExtracted, Payload: countPayload(n)})
	}
	return out
}

func countPayload(n int) []byte {
	b, _ := json.Marshal(map[string]int{"count": n})
	return b
}

// ctxErrOrNil maps a store error to ctx.Err() on cancellation (fatal) or nil
// otherwise (a transient store error is left for the next poll/redelivery).
func ctxErrOrNil(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	logging.Logger().Warn("enrichd store op failed", "error", err)
	return nil
}
