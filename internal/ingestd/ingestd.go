// Package ingestd is the synchronous ingest core: it turns an incoming raw turn
// into a durable, replayable timeline record. It is ledger-first with no
// cross-store 2PC — append to the ledger (source of truth), then init
// processing_state, then enqueue enrichment. Partial failures self-heal via retry
// (idempotent append) or Reconcile. See docs/specs/2026-06-16-anchor-freshness-contract.md §4.
//
// Following the *d-daemon idiom, ingestd declares the small ports it needs; the
// composition root (internal/cli) wires concrete adapters.
package ingestd

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
)

// Ledger is the subset of timeline.Store ingestd needs.
type Ledger interface {
	Append(ctx context.Context, rec *memory.TimelineRecord) (memory.Anchor, error)
}

// Processing is the subset of meta.Store ingestd needs.
type Processing interface {
	InitProcessing(ctx context.Context, anchor memory.Anchor, priority string) error
	ListPending(ctx context.Context, stage meta.Stage, limit int) ([]memory.Anchor, error)
}

// Enqueuer is the subset of queue.Queue ingestd needs.
type Enqueuer interface {
	Enqueue(ctx context.Context, task queue.EnrichmentTask) error
}

// Turn is one incoming raw turn to ingest.
type Turn struct {
	ParticipantID  uuid.UUID
	ConversationID uuid.UUID
	TurnID         uuid.UUID // optional; minted if zero
	Role           string
	Content        string
	Metadata       []byte
	IdempotencyKey string
	Priority       string // optional; defaults to normal
}

// Config wires ingestd's collaborators.
type Config struct {
	Ledger     Ledger
	Processing Processing
	Queue      Enqueuer
	// Clock supplies the server receive-time stamp; defaults to time.Now.
	Clock func() time.Time
}

// Client is the ingest core.
type Client struct {
	ledger Ledger
	proc   Processing
	queue  Enqueuer
	clock  func() time.Time
}

// New builds an ingest client.
func New(cfg Config) *Client {
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Client{ledger: cfg.Ledger, proc: cfg.Processing, queue: cfg.Queue, clock: clock}
}

// Ingest appends a raw turn to the timeline and enrolls it for enrichment. It is
// idempotent on Turn.IdempotencyKey: a duplicate returns the original Anchor. The
// returned Anchor is durable once this returns nil; on a non-nil error the record
// may be partially enrolled and is healed by a retry or Reconcile.
func (c *Client) Ingest(ctx context.Context, turn Turn) (memory.Anchor, error) {
	if err := validate(turn); err != nil {
		return memory.Anchor{}, err
	}
	now := c.clock().UTC()
	priority := turn.Priority
	if priority == "" {
		priority = meta.PriorityNormal
	}
	turnID := turn.TurnID
	if turnID == uuid.Nil {
		turnID = uuid.New()
	}

	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: now, // server receive-time is the ordering authority
		ParticipantID:  turn.ParticipantID,
		ConversationID: turn.ConversationID,
		TurnID:         turnID,
		RecordType:     memory.RecordTypeRawTurn,
		Role:           turn.Role,
		Content:        turn.Content,
		Metadata:       turn.Metadata,
		IdempotencyKey: turn.IdempotencyKey,
		CreatedAt:      now,
	}

	// 1. Ledger first (source of truth), idempotent.
	anchor, err := c.ledger.Append(ctx, rec)
	if err != nil {
		return memory.Anchor{}, fmt.Errorf("ingest append: %w", err)
	}
	// 2. processing_state (upsert; safe to repeat on retry).
	if err := c.proc.InitProcessing(ctx, anchor, priority); err != nil {
		return memory.Anchor{}, fmt.Errorf("ingest init processing: %w", err)
	}
	// 3. Enqueue enrichment. A duplicate ingest may enqueue a redundant task; the
	// async consumer is idempotent against processing_state, so this is harmless.
	if err := c.queue.Enqueue(ctx, queue.EnrichmentTask{Anchor: anchor, Priority: priority}); err != nil {
		return memory.Anchor{}, fmt.Errorf("ingest enqueue: %w", err)
	}
	return anchor, nil
}

// Reconcile re-enqueues records that are still pending enrichment but may never
// have been enqueued (e.g. a crash after InitProcessing but before Enqueue). It
// returns the number of tasks re-enqueued. Idempotent: redundant enqueues are
// harmless.
//
// Scope limit: Reconcile scans processing_state, so it only heals the
// pending-but-not-enqueued case. A crash *between* Append and InitProcessing
// leaves a durable ledger row with NO processing_state and no reconciliation path
// here — healing that requires scanning the ledger for records lacking a
// processing_state row, which is the generic backfill command in Phase 3 (P3-6).
// Until then a client retry (same idempotency key) re-runs all three steps and
// completes the enrollment.
func (c *Client) Reconcile(ctx context.Context, limit int) (int, error) {
	pending, err := c.proc.ListPending(ctx, meta.StageVector, limit)
	if err != nil {
		return 0, fmt.Errorf("reconcile list pending: %w", err)
	}
	for i, a := range pending {
		if err := c.queue.Enqueue(ctx, queue.EnrichmentTask{Anchor: a, Priority: meta.PriorityNormal}); err != nil {
			return i, fmt.Errorf("reconcile enqueue: %w", err)
		}
	}
	return len(pending), nil
}

func validate(t Turn) error {
	switch {
	case t.ParticipantID == uuid.Nil:
		return fmt.Errorf("ingest: participant_id required")
	case t.ConversationID == uuid.Nil:
		return fmt.Errorf("ingest: conversation_id required")
	default:
		return nil
	}
}
