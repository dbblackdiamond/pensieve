// Package meta declares the MetadataStore port — the relational companion store
// (Postgres) that holds processing_state and, in later phases, episodes /
// assertions / causal_links / the enrichment substrate. It never lives in the
// swappable ledger and never SQL-joins to it: it holds Anchors and resolves
// through the timeline.Store port. See docs/specs/2026-06-16-anchor-freshness-contract.md §5.
package meta

import (
	"context"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// StageStatus is the state of one async enrichment stage for a record.
type StageStatus string

const (
	StatusNotStarted StageStatus = "not_started"
	StatusPending    StageStatus = "pending"
	StatusDone       StageStatus = "done"
	StatusFailed     StageStatus = "failed"
)

// Stage names an async enrichment stage tracked by processing_state.
type Stage string

const (
	StageVector        Stage = "vector"
	StageEpisode       Stage = "episode"
	StageExtraction    Stage = "extraction"  // enrichd: entity/claim/relation extraction (Phase 3)
	StageGraphSync     Stage = "graph_sync"  // graphd consumes graph_sync_events (Phase 4)
	StageCausal        Stage = "causal_link" // causald: back-reference/continuation linking (Phase 4)
	StageBelief        Stage = "belief"      // beliefd: claim promotion + supersession (Phase 4)
	StageConsolidation Stage = "consolidation"
)

// Priority is the minimal write-time enrichment priority (design §15.1).
const (
	PriorityNormal = "normal"
	PriorityUrgent = "urgent_enrichment"
	PrioritySkip   = "skip_enrichment_for_now"
)

// ProcessingState is the operational control-plane row for one timeline record
// (design §14.2), keyed by its Anchor.
type ProcessingState struct {
	Anchor              memory.Anchor
	VectorStatus        StageStatus
	EpisodeStatus       StageStatus
	ExtractionStatus    StageStatus
	GraphSyncStatus     StageStatus
	CausalLinkStatus    StageStatus
	BeliefStatus        StageStatus
	ConsolidationStatus StageStatus
	Priority            string
	ReinforcementCount  int
	LastError           string
	UpdatedAt           time.Time
}

// Store is the MetadataStore port.
type Store interface {
	// InitProcessing creates the processing_state row for a freshly-ingested
	// record (vector=pending, consolidation=not_started). It is an upsert: safe to
	// repeat (ledger-first ingest may retry it).
	InitProcessing(ctx context.Context, anchor memory.Anchor, priority string) error

	// GetProcessingState returns the state for each supplied anchor that exists,
	// keyed by anchor (a single batch read — never N+1).
	GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]ProcessingState, error)

	// SetStageStatus records the outcome of an async stage for a record (errMsg is
	// stored only when status is failed).
	SetStageStatus(ctx context.Context, anchor memory.Anchor, stage Stage, status StageStatus, errMsg string) error

	// OldestPending returns the timestamp of the oldest record still pending the
	// given stage, and whether any such record exists. Backs the enrichment-lag
	// gauge and reconciliation.
	OldestPending(ctx context.Context, stage Stage) (oldest time.Time, any bool, err error)

	// ListPending returns up to limit anchors still pending the given stage,
	// oldest first. Backs reconciliation/backfill.
	ListPending(ctx context.Context, stage Stage, limit int) ([]memory.Anchor, error)

	// BumpReinforcement increments retrieval_reinforcement_count for each anchor, recording
	// the signal kind, DEDUP-WINDOWED: a (anchor, signal) already counted within windowMicros
	// of atMicros is NOT re-counted (§7/§13 M6), so an at-least-once retry of a whole answer's
	// evidence batch does not inflate salience. Anchors with no processing_state row are skipped.
	BumpReinforcement(ctx context.Context, anchors []memory.Anchor, signal string, atMicros, windowMicros int64) error

	// SetPriority sets processing_priority for a record (retrieval-based promotion, §5.6).
	SetPriority(ctx context.Context, anchor memory.Anchor, priority string) error

	// ListReinforced returns up to limit normal-priority anchors whose
	// retrieval_reinforcement_count is at least minCount, most-reinforced first. The
	// per-cycle promotion budget is the caller's `limit` (§13/M6 runaway guard).
	ListReinforced(ctx context.Context, minCount, limit int) ([]memory.Anchor, error)

	// ListPendingReady returns up to limit anchors that are pending `stage` AND have
	// `dependsOn` already done, oldest first. It is the dependency-aware sweep: a
	// downstream stage (e.g. belief, which needs extraction) uses it so records still
	// blocked upstream do NOT fill the window and starve records that are ready — the
	// failure mode a plain ListPending(stage) sweep hits when older records are stuck
	// upstream (the §13/F9 gate, made non-starving).
	ListPendingReady(ctx context.Context, stage, dependsOn Stage, limit int) ([]memory.Anchor, error)
}
