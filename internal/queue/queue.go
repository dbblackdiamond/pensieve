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

// Consumer is the inbound port async enrichment daemons use to pull work. The
// stream is fan-out by consumer GROUP: every group sees every published task
// (its own cursor), so episoded and embedd each process every record
// independently — mirroring Kafka/Redpanda consumer-group semantics, which the
// redpanda adapter implements natively.
type Consumer interface {
	// Consume blocks until at least one task is available for the group or ctx is
	// cancelled, then returns up to max tasks (oldest first) and advances the
	// group's cursor. On ctx cancellation it returns ctx.Err().
	Consume(ctx context.Context, group string, max int) ([]EnrichmentTask, error)
}
