package cli

import (
	"context"
	"flag"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// resyncClaimsFlags holds the `pensieve resync-claims` options.
type resyncClaimsFlags struct {
	batch int
}

// registerResyncClaimsFlags defines the resync-claims subcommand flags on fs.
func registerResyncClaimsFlags(fs *flag.FlagSet) *resyncClaimsFlags {
	f := &resyncClaimsFlags{}
	fs.IntVar(&f.batch, "batch", 256, "claims per Upsert batch")
	return f
}

// runResyncClaims re-projects every assertion's Claim node into the graph store so
// existing nodes pick up properties that were wrong/missing when they were first
// written — notably `confidence`, which old belief events dropped (it was hardcoded
// to 0). The assertions table is the source of truth for the value, so we read it
// directly and re-Upsert through the SAME tested adapter graphd uses (MERGE on key,
// SET confidence/record_id/ts_micros/participant_id). It is idempotent and touches
// ONLY Claim node properties — no edges are created or removed, no belief state is
// re-derived (so supersession logic never re-fires). Safe to run repeatedly.
//
// It runs INLINE against Neo4j (PENSIEVE_NEO4J_URI must be set); with an in-memory
// graph store there is nothing durable to fix.
func runResyncClaims(f *resyncClaimsFlags) error {
	cfg := LoadConfig()
	logging.Configure(logging.ParseLevel(cfg.LogLevel))
	log := logging.Logger()

	if cfg.PostgresConnStr == "" {
		return fmt.Errorf("resync-claims: PENSIEVE_POSTGRES_CONNSTR is required")
	}
	if cfg.Neo4jURI == "" {
		return fmt.Errorf("resync-claims: PENSIEVE_NEO4J_URI is required (nothing durable to resync without Neo4j)")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, cfg.PostgresConnStr)
	if err != nil {
		return fmt.Errorf("resync-claims: connect postgres: %w", err)
	}
	defer pool.Close()

	graphStore, graphClose, err := newGraphStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer graphClose()

	// Read every assertion's identity, anchor and confidence. All-tenant by design:
	// this is an operator tool patching the projection, reading the assertions ledger
	// directly rather than through the per-participant belief ports.
	rows, err := pool.Query(ctx, `
		SELECT claim_id::text, timeline_record_id::text, ts_micros, participant_id::text, COALESCE(confidence, 0)
		FROM assertions`)
	if err != nil {
		return fmt.Errorf("resync-claims: query assertions: %w", err)
	}
	defer rows.Close()

	nodes := make([]graph.Node, 0, f.batch)
	flush := func() error {
		if len(nodes) == 0 {
			return nil
		}
		if err := graphStore.Upsert(ctx, nodes, nil); err != nil {
			return fmt.Errorf("resync-claims: upsert batch: %w", err)
		}
		nodes = nodes[:0]
		return nil
	}

	total := 0
	for rows.Next() {
		var claimID, recordID, participantID string
		var tsMicros int64
		var confidence float64
		if err := rows.Scan(&claimID, &recordID, &tsMicros, &participantID, &confidence); err != nil {
			return fmt.Errorf("resync-claims: scan: %w", err)
		}
		rid, err := uuid.Parse(recordID)
		if err != nil {
			return fmt.Errorf("resync-claims: record_id %q: %w", recordID, err)
		}
		pid, err := uuid.Parse(participantID)
		if err != nil {
			return fmt.Errorf("resync-claims: participant_id %q: %w", participantID, err)
		}
		nodes = append(nodes, graph.Node{
			Key:   "claim:" + claimID,
			Label: graph.LabelClaim,
			Anchored: graph.Anchored{
				Anchor:        memory.Anchor{RecordID: rid, TSMicros: tsMicros},
				ParticipantID: pid,
				Confidence:    confidence,
			},
		})
		total++
		if len(nodes) >= f.batch {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("resync-claims: iterate assertions: %w", err)
	}
	if err := flush(); err != nil {
		return err
	}

	log.Info("resync-claims complete", "claims", total)
	return nil
}
