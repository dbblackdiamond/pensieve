//go:build integration

package pgvector_test

import (
	"context"
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/repo/semantic/pgvector"
	"github.com/dbblackdiamond/pensieve/internal/repo/semantic/semantictest"
	"github.com/dbblackdiamond/pensieve/internal/semantic"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/migrations"
)

func TestPgvectorSemanticContract(t *testing.T) {
	pool := pgtc.StartPgvector(t)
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

	semantictest.RunSuite(t, func(t *testing.T) semantic.Store {
		if _, err := pool.Exec(ctx, "TRUNCATE semantic_vectors"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		return pgvector.New(pool)
	})
}
