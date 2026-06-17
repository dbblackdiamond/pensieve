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

	up, err := migrations.FS.ReadFile("001_metadata.up.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	if _, err := pool.Exec(ctx, string(up)); err != nil {
		t.Fatalf("apply migration: %v", err)
	}

	metatest.RunSuite(t, func(t *testing.T) meta.Store {
		// Truncate between subtests for isolation (subtests run sequentially).
		if _, err := pool.Exec(ctx, "TRUNCATE processing_state"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		return postgres.New(pool)
	})
}
