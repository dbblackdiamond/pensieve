//go:build integration

package questdb_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/questdb"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/sqlledger"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/timelinetest"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/internal/timeline"
)

type harness struct{ pool *pgxpool.Pool }

func (h harness) New(t *testing.T) timeline.Store {
	t.Helper()
	table := "tl_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	l := questdb.NewWithTable(h.pool, table)
	if err := l.Bootstrap(context.Background()); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	return l
}

func (h harness) Reopen(t *testing.T, s timeline.Store) timeline.Store {
	t.Helper()
	return s.(*sqlledger.Ledger).CloneHandle()
}

func TestQuestDBContract(t *testing.T) {
	pool := pgtc.StartQuestDB(t)
	timelinetest.RunSuite(t, harness{pool: pool})
}

// TestQuestDBPartitionPruning proves a point Resolve prunes to a time interval
// (QuestDB's "Interval scan") rather than scanning the whole table.
func TestQuestDBPartitionPruning(t *testing.T) {
	pool := pgtc.StartQuestDB(t)
	store := harness{pool: pool}.New(t).(*sqlledger.Ledger)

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
	if !strings.Contains(plan, "Interval") {
		t.Fatalf("Resolve did not prune to a time interval (no partition pruning):\n%s", plan)
	}
	t.Logf("questdb pruned plan:\n%s", plan)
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

// explain returns the QuestDB plan for a point Resolve using BIND VARIABLES
// ($1, $2) via the extended protocol (QueryExecModeExec) — the production query
// form — proving the pruning holds with real bind variables, not inlined literals.
func explain(t *testing.T, pool *pgxpool.Pool, table string, a memory.Anchor) string {
	t.Helper()
	q := fmt.Sprintf(
		`EXPLAIN SELECT %s FROM %s WHERE timestamp_start = $1 AND timeline_record_id = $2`,
		sqlledger.Columns, table)
	rows, err := pool.Query(context.Background(), q, a.Time(), a.RecordID.String())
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
