//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/repo/consolidated/consolidatedtest"
	"github.com/dbblackdiamond/pensieve/internal/repo/consolidated/postgres"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/migrations"
)

// consolidatedTables are truncated between subtests for isolation. episodes is included
// because WriteConsolidation keeps episodes.consolidation_generation in step.
var consolidatedTables = "consolidated_memories, episodes, graph_sync_events, enrichment_jobs"

func TestPostgresConsolidatedContract(t *testing.T) {
	pool := pgtc.StartPgvector(t)
	ctx := context.Background()

	for _, name := range []string{
		"001_metadata.up.sql", "002_episodes_semantic.up.sql",
		"003_enrichment_substrate.up.sql", "004_assertions.up.sql",
		"005_consolidation.up.sql",
	} {
		up, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		if _, err := pool.Exec(ctx, string(up)); err != nil {
			t.Fatalf("apply migration %s: %v", name, err)
		}
	}

	consolidatedtest.RunSuite(t, func(t *testing.T) consolidatedtest.Backend {
		if _, err := pool.Exec(ctx, "TRUNCATE "+consolidatedTables+" CASCADE"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		s := postgres.New(pool)
		return consolidatedtest.Backend{
			Store: s,
			Count: func() int {
				n, err := s.Count(ctx)
				if err != nil {
					t.Fatalf("count: %v", err)
				}
				return n
			},
			ActiveCount: func(ep uuid.UUID) int {
				n, err := s.ActiveCountForEpisode(ctx, ep)
				if err != nil {
					t.Fatalf("active count: %v", err)
				}
				return n
			},
			All: func() []consolidated.ConsolidatedMemory {
				rows, err := s.All(ctx)
				if err != nil {
					t.Fatalf("all: %v", err)
				}
				return rows
			},
		}
	})
}
