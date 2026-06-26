//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/repo/belief/assertiontest"
	"github.com/dbblackdiamond/pensieve/internal/repo/belief/postgres"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/migrations"
)

// beliefTables are truncated between subtests. graph_sync_events + enrichment_jobs
// hold the outbox events Promote/Supersede emit; processing_state holds belief_status.
var beliefTables = "assertions, assertion_revisions, graph_sync_events, enrichment_jobs, processing_state"

func TestPostgresAssertionContract(t *testing.T) {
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

	assertiontest.RunSuite(t, func(t *testing.T) assertiontest.Backend {
		if _, err := pool.Exec(ctx, "TRUNCATE "+beliefTables+" CASCADE"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		s := postgres.New(pool)
		return assertiontest.Backend{
			Store:          s,
			Meta:           metapg.New(pool),
			AssertionCount: func() int { return countOf(t, s.AssertionCount, ctx) },
			RevisionCount:  func() int { return countOf(t, s.RevisionCount, ctx) },
		}
	})
}

func countOf(t *testing.T, fn func(context.Context) (int, error), ctx context.Context) int {
	t.Helper()
	n, err := fn(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}
