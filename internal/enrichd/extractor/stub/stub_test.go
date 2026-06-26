package stub

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

func recWith(content string) *memory.TimelineRecord {
	return &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
		RecordType:     memory.RecordTypeRawTurn,
		Content:        content,
	}
}

func TestVersionIsStableAndSideEffectFree(t *testing.T) {
	e := New()
	if e.Version() != Version || e.Version() != "stub-extract-v1" {
		t.Fatalf("version = %q, want stub-extract-v1", e.Version())
	}
}

func TestExtractIsDeterministic(t *testing.T) {
	e := New()
	rec := recWith("I prefer Postgres over MySQL for the Pensieve ledger")
	a, err := e.Extract(context.Background(), rec)
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	b, _ := e.Extract(context.Background(), rec)
	if len(a.Entities) != len(b.Entities) || len(a.Claims) != len(b.Claims) || len(a.Relations) != len(b.Relations) {
		t.Fatalf("extraction not deterministic: %+v vs %+v", a, b)
	}
}

func TestExtractEntitiesClaimsRelations(t *testing.T) {
	e := New()
	ex, err := e.Extract(context.Background(), recWith("I prefer Postgres over MySQL for the Pensieve ledger"))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}

	// Entities: capitalised distinct tokens in order.
	wantEntities := []string{"Postgres", "MySQL", "Pensieve"}
	if len(ex.Entities) != len(wantEntities) {
		t.Fatalf("entities = %+v, want %v", ex.Entities, wantEntities)
	}
	for i, w := range wantEntities {
		if ex.Entities[i].Name != w {
			t.Fatalf("entity[%d] = %q, want %q", i, ex.Entities[i].Name, w)
		}
		if ex.Entities[i].Confidence <= 0 || ex.Entities[i].Confidence > 1 {
			t.Fatalf("entity confidence out of range: %v", ex.Entities[i].Confidence)
		}
	}

	// Claim: "I prefer Postgres over MySQL for the Pensieve ledger" -> user/prefer/<rest>.
	if len(ex.Claims) != 1 {
		t.Fatalf("claims = %+v, want 1", ex.Claims)
	}
	c := ex.Claims[0]
	if c.Subject != "user" || c.Predicate != "prefer" || c.Object == "" {
		t.Fatalf("claim wrong: %+v", c)
	}

	// Relations: co-occurrence edges between the 3 entities -> 2 edges.
	if len(ex.Relations) != 2 {
		t.Fatalf("relations = %+v, want 2", ex.Relations)
	}
	if ex.Relations[0].SubjectEntity != "Postgres" || ex.Relations[0].ObjectEntity != "MySQL" {
		t.Fatalf("relation[0] wrong: %+v", ex.Relations[0])
	}
}

func TestExtractEmptyOnPlainText(t *testing.T) {
	e := New()
	ex, _ := e.Extract(context.Background(), recWith("the quick brown fox"))
	if !ex.IsEmpty() {
		t.Fatalf("expected empty extraction, got %+v", ex)
	}
}

func TestExtractPrefersSummary(t *testing.T) {
	e := New()
	rec := recWith("nothing capitalised here")
	rec.Summary = "Discussion about Kafka and Redpanda"
	ex, _ := e.Extract(context.Background(), rec)
	// "Discussion" (sentence start), "Kafka", "Redpanda" are all capitalised.
	if len(ex.Entities) != 3 {
		t.Fatalf("should extract from summary: %+v", ex.Entities)
	}
}
