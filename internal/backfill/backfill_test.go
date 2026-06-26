package backfill_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/backfill"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

func TestRedriveStageEnqueuesPending(t *testing.T) {
	ctx := context.Background()
	procStore := metamem.New()
	q := memq.New()
	r := backfill.New(procStore, nil, q)

	// Three records pending extraction; one already done.
	var anchors []memory.Anchor
	for i := range 3 {
		a := memory.NewAnchor(uuid.New(), base.Add(time.Duration(i)*time.Minute))
		anchors = append(anchors, a)
		if err := procStore.InitProcessing(ctx, a, meta.PriorityNormal); err != nil {
			t.Fatalf("init: %v", err)
		}
	}
	if err := procStore.SetStageStatus(ctx, anchors[0], meta.StageExtraction, meta.StatusDone, ""); err != nil {
		t.Fatalf("set done: %v", err)
	}

	n, err := r.RedriveStage(ctx, meta.StageExtraction, meta.PriorityNormal, 100)
	if err != nil {
		t.Fatalf("redrive: %v", err)
	}
	if n != 2 {
		t.Fatalf("redrove %d, want 2 (one already done)", n)
	}
	if q.Len() != 2 {
		t.Fatalf("queue has %d tasks, want 2", q.Len())
	}
}

func TestHealCreatesMissingProcessingStateRow(t *testing.T) {
	ctx := context.Background()
	ledger := memledger.New()
	procStore := metamem.New()
	q := memq.New()
	r := backfill.New(procStore, ledger, q)

	participant := uuid.New()
	// Append two raw turns directly to the ledger WITHOUT InitProcessing — the
	// InitProcessing-crash gap: records exist in the ledger but have no control row.
	for i := range 2 {
		rec := &memory.TimelineRecord{
			RecordID:       uuid.New(),
			TimestampStart: base.Add(time.Duration(i) * time.Minute),
			ParticipantID:  participant,
			ConversationID: uuid.New(),
			RecordType:     memory.RecordTypeRawTurn,
			Content:        "orphaned turn",
		}
		if _, err := ledger.Append(ctx, rec); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	n, err := r.Heal(ctx, participant, base.Add(-time.Hour), base.Add(time.Hour), meta.PriorityNormal)
	if err != nil {
		t.Fatalf("heal: %v", err)
	}
	if n != 2 {
		t.Fatalf("healed %d, want 2", n)
	}
	if q.Len() != 2 {
		t.Fatalf("queue has %d tasks, want 2", q.Len())
	}

	// Re-running heal is idempotent: the rows now exist, so nothing is healed again.
	n, err = r.Heal(ctx, participant, base.Add(-time.Hour), base.Add(time.Hour), meta.PriorityNormal)
	if err != nil {
		t.Fatalf("heal #2: %v", err)
	}
	if n != 0 {
		t.Fatalf("re-heal healed %d, want 0 (idempotent)", n)
	}
}

// TestHealSkipsSyntheticRecords confirms heal only re-enrolls raw turns, not the
// episode_start/end markers episoded appends to the ledger (which never had a
// processing_state row by design).
func TestHealSkipsSyntheticRecords(t *testing.T) {
	ctx := context.Background()
	ledger := memledger.New()
	procStore := metamem.New()
	q := memq.New()
	r := backfill.New(procStore, ledger, q)

	participant := uuid.New()
	conv := uuid.New()
	// One raw turn (an ingest input that lost its control row) ...
	raw := &memory.TimelineRecord{
		RecordID: uuid.New(), TimestampStart: base, ParticipantID: participant,
		ConversationID: conv, RecordType: memory.RecordTypeRawTurn, Content: "real input",
	}
	// ... and one synthetic episode marker (a pipeline output, never enrolled).
	marker := &memory.TimelineRecord{
		RecordID: uuid.New(), TimestampStart: base.Add(time.Minute), ParticipantID: participant,
		ConversationID: conv, RecordType: memory.RecordTypeEpisodeStart, Content: "boundary",
	}
	for _, rec := range []*memory.TimelineRecord{raw, marker} {
		if _, err := ledger.Append(ctx, rec); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	n, err := r.Heal(ctx, participant, base.Add(-time.Hour), base.Add(time.Hour), meta.PriorityNormal)
	if err != nil {
		t.Fatalf("heal: %v", err)
	}
	if n != 1 {
		t.Fatalf("healed %d, want 1 (only the raw turn, not the synthetic marker)", n)
	}
}

func TestHealRequiresParticipant(t *testing.T) {
	ctx := context.Background()
	r := backfill.New(metamem.New(), memledger.New(), memq.New())

	if _, err := r.Heal(ctx, uuid.Nil, base, base.Add(time.Hour), meta.PriorityNormal); err == nil {
		t.Fatal("heal without a participant should be a usage error, not a silent all-tenant no-op")
	}
}

// TestHealSkipsRecordsThatAlreadyHaveState confirms heal only touches orphans.
func TestHealSkipsRecordsThatAlreadyHaveState(t *testing.T) {
	ctx := context.Background()
	ledger := memledger.New()
	procStore := metamem.New()
	q := memq.New()
	r := backfill.New(procStore, ledger, q)

	participant := uuid.New()
	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: base,
		ParticipantID:  participant,
		ConversationID: uuid.New(),
		RecordType:     memory.RecordTypeRawTurn,
		Content:        "healthy turn",
	}
	a, err := ledger.Append(ctx, rec)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := procStore.InitProcessing(ctx, a, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}

	n, err := r.Heal(ctx, participant, base.Add(-time.Hour), base.Add(time.Hour), meta.PriorityNormal)
	if err != nil {
		t.Fatalf("heal: %v", err)
	}
	if n != 0 || q.Len() != 0 {
		t.Fatalf("heal touched a healthy record: n=%d queued=%d", n, q.Len())
	}
}
