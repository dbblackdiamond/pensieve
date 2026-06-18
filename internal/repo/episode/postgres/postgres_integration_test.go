//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/repo/episode/episodetest"
	"github.com/dbblackdiamond/pensieve/internal/repo/episode/postgres"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/migrations"
)

func TestPostgresEpisodeContract(t *testing.T) {
	pool := pgtc.StartPgvector(t) // a Postgres instance (pgvector image; vector ext unused here)
	ctx := context.Background()

	for _, name := range []string{"001_metadata.up.sql", "002_episodes_semantic.up.sql"} {
		up, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		if _, err := pool.Exec(ctx, string(up)); err != nil {
			t.Fatalf("apply migration %s: %v", name, err)
		}
	}

	episodetest.RunSuite(t, func(t *testing.T) episode.Store {
		if _, err := pool.Exec(ctx, "TRUNCATE episodes"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		return postgres.New(pool)
	})
}
