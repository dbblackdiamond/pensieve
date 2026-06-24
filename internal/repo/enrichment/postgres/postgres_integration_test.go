//go:build integration

package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/repo/enrichment/enrichtest"
	"github.com/dbblackdiamond/pensieve/internal/repo/enrichment/postgres"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/migrations"
)

// substrateTables are truncated between subtests for isolation.
var substrateTables = "enrichment_jobs, extracted_entities, extracted_claims, extracted_relations, graph_sync_events, causal_links, processing_state"

func TestPostgresEnrichmentContract(t *testing.T) {
	pool := pgtc.StartPgvector(t)
	ctx := context.Background()

	for _, name := range []string{"001_metadata.up.sql", "002_episodes_semantic.up.sql", "003_enrichment_substrate.up.sql"} {
		up, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		if _, err := pool.Exec(ctx, string(up)); err != nil {
			t.Fatalf("apply migration %s: %v", name, err)
		}
	}

	enrichtest.RunSuite(t, func(t *testing.T) enrichtest.Backend {
		// extracted_* CASCADE off enrichment_jobs; TRUNCATE ... CASCADE clears all.
		if _, err := pool.Exec(ctx, "TRUNCATE "+substrateTables+" CASCADE"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		s := postgres.New(pool)
		return enrichtest.Backend{Store: s, Meta: metapg.New(pool), Inspect: s}
	})

	t.Run("ConcurrentClaimYieldsExactlyOneWinner", func(t *testing.T) {
		if _, err := pool.Exec(ctx, "TRUNCATE "+substrateTables+" CASCADE"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		s := postgres.New(pool)
		m := metapg.New(pool)

		a := memory.NewAnchor(uuid.New(), time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC))
		if err := m.InitProcessing(ctx, a, meta.PriorityNormal); err != nil {
			t.Fatalf("init: %v", err)
		}
		key := enrichment.JobKey{Anchor: a, Type: enrichment.JobExtract, ModelVersion: "stub-extract-v1"}
		now := a.Time()

		const n = 24
		var wg sync.WaitGroup
		var mu sync.Mutex
		wins := 0
		wg.Add(n)
		for range n {
			go func() {
				defer wg.Done()
				_, claimed, err := s.ClaimJob(ctx, key, uuid.New(), now, time.Minute)
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				if claimed {
					mu.Lock()
					wins++
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		if wins != 1 {
			t.Fatalf("concurrent same-key claims: %d winners, want exactly 1", wins)
		}
		// And exactly one job row exists.
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM enrichment_jobs").Scan(&count); err != nil {
			t.Fatalf("count: %v", err)
		}
		if count != 1 {
			t.Fatalf("enrichment_jobs has %d rows, want 1", count)
		}
	})
}
