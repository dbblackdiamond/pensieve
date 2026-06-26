//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/repo/meta/metatest"
	"github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/migrations"
)

func TestPostgresMetaContract(t *testing.T) {
	pool := pgtc.StartPgvector(t) // a plain Postgres instance
	ctx := context.Background()

	// All four migrations: the metatest suite exercises every stage column
	// (extraction/graph_sync from 003, causal/belief from 004), and GetProcessingState
	// SELECTs them all, so the full schema must be present.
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

	metatest.RunSuite(t, func(t *testing.T) meta.Store {
		// Truncate between subtests for isolation (subtests run sequentially).
		if _, err := pool.Exec(ctx, "TRUNCATE processing_state"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		return postgres.New(pool)
	})
}
