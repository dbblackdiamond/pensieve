// Package embedd is the async embedding daemon (design §9). It consumes
// enrichment tasks as consumer group "embedd", embeds each
// record's text, and writes a timeline-anchored vector into the SemanticStore —
// a POINTER back into the timeline, never canonical memory. It updates
// processing_state.vector_status and is idempotent against it, so redelivery is
// harmless. Following the *d idiom, it declares the small ports it needs.
package embedd

import (
	"context"
	"errors"
	"fmt"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	"github.com/dbblackdiamond/pensieve/internal/semantic"
)

// ConsumerGroup is the consumer-group name embedd reads under.
const ConsumerGroup = "embedd"

// Consumer pulls enrichment tasks (fan-out group).
type Consumer interface {
	Consume(ctx context.Context, group string, max int) ([]queue.EnrichmentTask, error)
}

// Resolver resolves anchors to records (subset of timeline.Store).
type Resolver interface {
	Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error)
}

// Embedder turns text into a fixed-dimension vector.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
	ModelVersion() string
	Dim() int
}

// SemanticStore persists vectors (subset of semantic.Store).
type SemanticStore interface {
	Upsert(ctx context.Context, v semantic.MemoryVector) error
}

// Processing reads/writes the vector stage status (subset of meta.Store).
type Processing interface {
	GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]meta.ProcessingState, error)
	SetStageStatus(ctx context.Context, anchor memory.Anchor, stage meta.Stage, status meta.StageStatus, errMsg string) error
}

// Config wires the daemon's collaborators.
type Config struct {
	Consumer  Consumer
	Resolver  Resolver
	Embedder  Embedder
	Store     SemanticStore
	Proc      Processing
	BatchSize int // tasks per Consume; defaults to 32
}

// Daemon is the embedding daemon.
type Daemon struct {
	consumer Consumer
	resolver Resolver
	embedder Embedder
	store    SemanticStore
	proc     Processing
	batch    int
}

// New builds the embedding daemon.
func New(cfg Config) *Daemon {
	batch := cfg.BatchSize
	if batch <= 0 {
		batch = 32
	}
	return &Daemon{
		consumer: cfg.Consumer,
		resolver: cfg.Resolver,
		embedder: cfg.Embedder,
		store:    cfg.Store,
		proc:     cfg.Proc,
		batch:    batch,
	}
}

// Run consumes and processes batches until ctx is cancelled. A cancelled context
// is a clean stop (returns nil).
func (d *Daemon) Run(ctx context.Context) error {
	for {
		batch, err := d.consumer.Consume(ctx, ConsumerGroup, d.batch)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return fmt.Errorf("embedd consume: %w", err)
		}
		if err := d.ProcessBatch(ctx, batch); err != nil {
			return err
		}
	}
}

// ProcessBatch embeds a batch of tasks. A per-task failure is recorded in
// processing_state.last_error and does not abort the batch; only a context error
// propagates. Exported so tests can drive a single batch deterministically.
func (d *Daemon) ProcessBatch(ctx context.Context, tasks []queue.EnrichmentTask) error {
	if len(tasks) == 0 {
		return nil
	}
	anchors := make([]memory.Anchor, len(tasks))
	for i, t := range tasks {
		anchors[i] = t.Anchor
	}
	states, err := d.proc.GetProcessingState(ctx, anchors)
	if err != nil {
		return fmt.Errorf("embedd get processing state: %w", err)
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if states[t.Anchor].VectorStatus == meta.StatusDone {
			continue // idempotent: already embedded
		}
		if err := d.embedOne(ctx, t.Anchor); err != nil {
			_ = d.proc.SetStageStatus(ctx, t.Anchor, meta.StageVector, meta.StatusFailed, err.Error())
		}
	}
	return nil
}

func (d *Daemon) embedOne(ctx context.Context, anchor memory.Anchor) error {
	res, err := d.resolver.Resolve(ctx, []memory.Anchor{anchor})
	if err != nil {
		return fmt.Errorf("resolve: %w", err)
	}
	if len(res) == 0 {
		return fmt.Errorf("resolve returned no result for %s", anchor.RecordID)
	}
	if res[0].Kind != memory.ResolveFound {
		return fmt.Errorf("record %s not resolvable: %s", anchor.RecordID, res[0].Kind)
	}
	rec := res[0].Record

	text := embedText(rec)
	emb, err := d.embedder.Embed(ctx, text)
	if err != nil {
		return fmt.Errorf("embed: %w", err)
	}
	v := semantic.MemoryVector{
		Anchor:         anchor,
		ParticipantID:  rec.ParticipantID,
		ConversationID: rec.ConversationID,
		RecordType:     rec.RecordType,
		Embedding:      emb,
		ModelVersion:   d.embedder.ModelVersion(),
		Content:        rec.Content,
		Summary:        rec.Summary,
	}
	if err := d.store.Upsert(ctx, v); err != nil {
		return fmt.Errorf("upsert vector: %w", err)
	}
	return d.proc.SetStageStatus(ctx, anchor, meta.StageVector, meta.StatusDone, "")
}

// embedText picks the text to embed: a summary if present (e.g. episode_summary
// records), otherwise the raw content.
func embedText(rec *memory.TimelineRecord) string {
	if rec.Summary != "" {
		return rec.Summary
	}
	return rec.Content
}
