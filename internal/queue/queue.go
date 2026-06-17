// Package queue declares the enrichment Queue port. The synchronous ingest path
// enqueues one task per appended record; async enrichment daemons (Phase 2+)
// consume them. Tasks carry the full Anchor (never a bare id), so a consumer can
// Resolve against the swappable ledger.
package queue

import (
	"context"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// EnrichmentTask is the unit of async enrichment work for one timeline record.
type EnrichmentTask struct {
	Anchor   memory.Anchor
	Priority string
}

// Queue is the outbound enqueue port used by the ingest path.
type Queue interface {
	Enqueue(ctx context.Context, task EnrichmentTask) error
}
