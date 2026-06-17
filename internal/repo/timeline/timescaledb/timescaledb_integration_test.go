//go:build integration

package timescaledb_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/sqlledger"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/timelinetest"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/timescaledb"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/internal/timeline"
)

type harness struct{ pool *pgxpool.Pool }

func (h harness) New(t *testing.T) timeline.Store {
	t.Helper()
	table := "tl_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	l := timescaledb.NewWithTable(h.pool, table)
	if err := l.Bootstrap(context.Background()); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	return l
}

func (h harness) Reopen(t *testing.T, s timeline.Store) timeline.Store {
	t.Helper()
	return s.(*sqlledger.Ledger).CloneHandle()
}

func TestTimescaleContract(t *testing.T) {
	pool := pgtc.StartTimescale(t)
	timelinetest.RunSuite(t, harness{pool: pool})
}

// TestTimescaleChunkExclusion proves a point Resolve prunes to a single chunk
// rather than scanning all of time.
func TestTimescaleChunkExclusion(t *testing.T) {
	pool := pgtc.StartTimescale(t)
	store := harness{pool: pool}.New(t).(*sqlledger.Ledger)

	// Spread rows across several daily chunks.
	p, c := uuid.New(), uuid.New()
	day0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	var target memory.Anchor
	for d := 0; d < 5; d++ {
		for i := 0; i < 10; i++ {
			ts := day0.AddDate(0, 0, d).Add(time.Duration(i) * time.Minute)
			a := mustAppend(t, store, p, c, ts)
			if d == 3 && i == 0 {
				target = a
			}
		}
	}

	plan := explain(t, pool, store.Table(), target)
	if strings.Contains(plan, "Seq Scan") {
		t.Fatalf("Resolve did a Seq Scan (no chunk exclusion):\n%s", plan)
	}
	if !strings.Contains(plan, "_hyper_") {
		t.Fatalf("plan does not reference a hypertable chunk (unexpected):\n%s", plan)
	}
	t.Logf("timescale chunk-excluded plan:\n%s", plan)
}

// TestTimescaleConcurrentDedup proves the advisory-lock hardening (P1-6a): many
// concurrent Appends with the SAME idempotency key produce exactly one row and one
// shared anchor.
func TestTimescaleConcurrentDedup(t *testing.T) {
	pool := pgtc.StartTimescale(t)
	store := harness{pool: pool}.New(t).(*sqlledger.Ledger)

	p, c := uuid.New(), uuid.New()
	ts := time.Now().UTC().Truncate(time.Microsecond)
	const n = 24

	var wg sync.WaitGroup
	anchors := make([]memory.Anchor, n)
	errs := make([]error, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start // maximize contention
			anchors[i], errs[i] = store.Append(context.Background(), &memory.TimelineRecord{
				RecordID:       uuid.New(),
				TimestampStart: ts,
				ParticipantID:  p,
				ConversationID: c,
				TurnID:         uuid.New(),
				RecordType:     memory.RecordTypeRawTurn,
				IdempotencyKey: "same-key",
			})
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent append %d: %v", i, err)
		}
	}
	// Every goroutine must observe the same anchor.
	for i := 1; i < n; i++ {
		if anchors[i] != anchors[0] {
			t.Fatalf("anchors diverged under concurrency: %v != %v", anchors[i], anchors[0])
		}
	}
	// Exactly one row in the ledger.
	rows, err := store.Replay(context.Background(), p, c, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("concurrent dedup produced %d rows, want exactly 1", len(rows))
	}
}

// TestPgvectorAnchorRoundTrip proves an Anchor stored in a pgvector projection
// (a different DB, co-located with the MetadataStore) round-trips byte-identically
// and resolves Found against the ledger.
func TestPgvectorAnchorRoundTrip(t *testing.T) {
	ledgerPool := pgtc.StartTimescale(t)
	vecPool := pgtc.StartPgvector(t)
	ctx := context.Background()

	store := harness{pool: ledgerPool}.New(t).(*sqlledger.Ledger)
	p, c := uuid.New(), uuid.New()
	ts := time.Date(2026, 5, 11, 10, 32, 0, 0, time.UTC)
	anchor := mustAppend(t, store, p, c, ts)

	// Projection table: carries the Anchor (record_id + ts_micros) + embedding.
	if _, err := vecPool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS vector`); err != nil {
		t.Fatalf("create extension vector: %v", err)
	}
	if _, err := vecPool.Exec(ctx, `CREATE TABLE semantic (
		record_id TEXT NOT NULL, ts_micros BIGINT NOT NULL, embedding vector(3))`); err != nil {
		t.Fatalf("create semantic: %v", err)
	}
	if _, err := vecPool.Exec(ctx,
		`INSERT INTO semantic (record_id, ts_micros, embedding) VALUES ($1, $2, $3)`,
		anchor.RecordID.String(), anchor.TSMicros, "[0.1,0.2,0.3]"); err != nil {
		t.Fatalf("insert semantic: %v", err)
	}

	var idStr string
	var tsMicros int64
	if err := vecPool.QueryRow(ctx, `SELECT record_id, ts_micros FROM semantic LIMIT 1`).
		Scan(&idStr, &tsMicros); err != nil {
		t.Fatalf("read back: %v", err)
	}
	id, err := uuid.Parse(idStr)
	if err != nil {
		t.Fatalf("parse id: %v", err)
	}
	roundTrip := memory.Anchor{RecordID: id, TSMicros: tsMicros}
	if roundTrip != anchor {
		t.Fatalf("anchor not byte-identical after pgvector round-trip: got %+v want %+v", roundTrip, anchor)
	}

	res, err := store.Resolve(ctx, []memory.Anchor{roundTrip})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if res[0].Kind != memory.ResolveFound {
		t.Fatalf("round-tripped anchor resolved %v, want Found", res[0].Kind)
	}
}

func mustAppend(t *testing.T, s timeline.Store, p, c uuid.UUID, ts time.Time) memory.Anchor {
	t.Helper()
	a, err := s.Append(context.Background(), &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: ts,
		ParticipantID:  p,
		ConversationID: c,
		TurnID:         uuid.New(),
		RecordType:     memory.RecordTypeRawTurn,
		Role:           "user",
		Content:        "hello",
	})
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	return a
}

// explain returns the query plan for a point Resolve using BIND VARIABLES (the
// row-tuple IN shape the adapter actually emits), so the test proves pruning on
// the production query, not a literal-inlined approximation.
func explain(t *testing.T, pool *pgxpool.Pool, table string, a memory.Anchor) string {
	t.Helper()
	q := fmt.Sprintf(
		`EXPLAIN SELECT %s FROM %s WHERE (timeline_record_id, timestamp_start) IN (($1, $2))`,
		sqlledger.Columns, table)
	rows, err := pool.Query(context.Background(), q, a.RecordID.String(), a.Time())
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan plan: %v", err)
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	return b.String()
}
