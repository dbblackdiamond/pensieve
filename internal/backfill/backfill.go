// Package backfill is the generic, stage-agnostic backfill core — built once in
// Phase 3, reused by every later stage (§6). Each *d stage added after data
// already exists must process records that predate it; backfill is how an operator
// re-drives them. It does two distinct jobs with different tenancy:
//
//  1. Re-drive pending records (all-tenant): list processing_state rows still
//     pending a stage and re-enqueue them. Idempotent — a finished record is not
//     listed, and a stage skips a record it already completed.
//  2. Heal records missing a processing_state row (per-participant): if
//     InitProcessing crashed after the ledger append, a record exists in the ledger
//     with no control-plane row and is invisible to (1). The ledger has NO
//     all-participant scan by design (the tenant boundary is mandatory on every
//     read), so healing is per-participant: scan the ledger window, batch-check
//     processing_state, and InitProcessing + enqueue the Missing ones. This
//     reconciles the two stores in application code via the ports — never a SQL
//     join (contract §1.3) — generalizing ingestd.Reconcile.
//
// Following the *d idiom, it declares the small ports it needs.
package backfill

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
)

// Processing is the subset of meta.Store backfill needs.
type Processing interface {
	ListPending(ctx context.Context, stage meta.Stage, limit int) ([]memory.Anchor, error)
	GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]meta.ProcessingState, error)
	InitProcessing(ctx context.Context, anchor memory.Anchor, priority string) error
}

// LedgerScanner is the subset of timeline.Store the heal path needs. Window
// requires a participantID — the ledger offers no all-tenant scan (contract §2).
type LedgerScanner interface {
	Window(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)
}

// Enqueuer publishes the re-driven tasks onto the enrichment stream.
type Enqueuer interface {
	Enqueue(ctx context.Context, task queue.EnrichmentTask) error
}

// Runner performs backfill operations.
type Runner struct {
	proc   Processing
	ledger LedgerScanner
	queue  Enqueuer
}

// New builds a backfill Runner. ledger may be nil if only RedriveStage is used.
func New(proc Processing, ledger LedgerScanner, q Enqueuer) *Runner {
	return &Runner{proc: proc, ledger: ledger, queue: q}
}

// RedriveStage re-enqueues up to limit records still pending the given stage
// (all-tenant). It returns the number enqueued. Because enqueuing does not change
// a record's pending status, this processes at most `limit` records per run — a
// larger limit re-drives more; it does not paginate (the same rows would re-list).
func (r *Runner) RedriveStage(ctx context.Context, stage meta.Stage, priority string, limit int) (int, error) {
	anchors, err := r.proc.ListPending(ctx, stage, limit)
	if err != nil {
		return 0, fmt.Errorf("backfill list pending %s: %w", stage, err)
	}
	if priority == "" {
		priority = meta.PriorityNormal
	}
	n := 0
	for _, a := range anchors {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		if err := r.queue.Enqueue(ctx, queue.EnrichmentTask{Anchor: a, Priority: priority}); err != nil {
			return n, fmt.Errorf("backfill enqueue %s: %w", a.RecordID, err)
		}
		n++
	}
	return n, nil
}

// Heal reconciles records that exist in the ledger for one participant but have no
// processing_state row (the InitProcessing-crash gap). It returns the number
// healed. participantID is mandatory — the ledger has no all-tenant scan, so an
// operator heals tenant-by-tenant.
func (r *Runner) Heal(ctx context.Context, participantID uuid.UUID, from, to time.Time, priority string) (int, error) {
	if participantID == uuid.Nil {
		return 0, fmt.Errorf("backfill heal: participant is required (the ledger has no all-tenant scan)")
	}
	if r.ledger == nil {
		return 0, fmt.Errorf("backfill heal: no ledger scanner configured")
	}
	if priority == "" {
		priority = meta.PriorityNormal
	}
	recs, err := r.ledger.Window(ctx, participantID, from, to)
	if err != nil {
		return 0, fmt.Errorf("backfill heal scan: %w", err)
	}
	if len(recs) == 0 {
		return 0, nil
	}
	// Heal only re-enrolls what the normal ingest path enrolls: raw turns. Synthetic
	// records (episode_start/end markers) are pipeline OUTPUTS that ingestd never
	// InitProcesses, so recreating a control row for them would invent state the
	// normal path never produces. (episode_summary enrichment is a Phase-5 concern.)
	var anchors []memory.Anchor
	for _, rec := range recs {
		if rec.RecordType == memory.RecordTypeRawTurn {
			anchors = append(anchors, rec.Anchor())
		}
	}
	if len(anchors) == 0 {
		return 0, nil
	}
	states, err := r.proc.GetProcessingState(ctx, anchors)
	if err != nil {
		return 0, fmt.Errorf("backfill heal get states: %w", err)
	}
	n := 0
	for _, a := range anchors {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		if _, ok := states[a]; ok {
			continue // control-plane row exists; not orphaned
		}
		if err := r.proc.InitProcessing(ctx, a, priority); err != nil {
			return n, fmt.Errorf("backfill heal init %s: %w", a.RecordID, err)
		}
		if err := r.queue.Enqueue(ctx, queue.EnrichmentTask{Anchor: a, Priority: priority}); err != nil {
			return n, fmt.Errorf("backfill heal enqueue %s: %w", a.RecordID, err)
		}
		n++
	}
	return n, nil
}
