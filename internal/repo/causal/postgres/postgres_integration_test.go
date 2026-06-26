//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/repo/causal/causaltest"
	"github.com/dbblackdiamond/pensieve/internal/repo/causal/postgres"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/migrations"
)

// causalTables are truncated between subtests for isolation. graph_sync_events and
// enrichment_jobs are included because WriteLinks emits the outbox event + its
// backing job; processing_state holds the causal_link_status the suite reads back.
var causalTables = "causal_links, graph_sync_events, enrichment_jobs, processing_state"

func TestPostgresCausalContract(t *testing.T) {
	pool := pgtc.StartPgvector(t)
	ctx := context.Background()

	for _, name := range []string{
		"001_metadata.up.sql", "002_episodes_semantic.up.sql",
		"003_enrichment_substrate.up.sql", "004_assertions.up.sql",
	} {
		up, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		if _, err := pool.Exec(ctx, string(up)); err != nil {
			t.Fatalf("apply migration %s: %v", name, err)
		}
	}

	causaltest.RunSuite(t, func(t *testing.T) causaltest.Backend {
		if _, err := pool.Exec(ctx, "TRUNCATE "+causalTables+" CASCADE"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		s := postgres.New(pool)
		return causaltest.Backend{
			Store: s,
			Meta:  metapg.New(pool),
			LinkCount: func() int {
				n, err := s.LinkCount(ctx)
				if err != nil {
					t.Fatalf("link count: %v", err)
				}
				return n
			},
		}
	})
}
