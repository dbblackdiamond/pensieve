package enrichd

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	enmem "github.com/dbblackdiamond/pensieve/internal/repo/enrichment/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
)

// --- fakes ---

type fakeResolver struct {
	mu   sync.Mutex
	recs map[memory.Anchor]*memory.TimelineRecord
}

func newResolver() *fakeResolver {
	return &fakeResolver{recs: map[memory.Anchor]*memory.TimelineRecord{}}
}

func (f *fakeResolver) add(rec *memory.TimelineRecord) memory.Anchor {
	a := rec.Anchor()
	f.mu.Lock()
	f.recs[a] = rec
	f.mu.Unlock()
	return a
}

func (f *fakeResolver) Resolve(_ context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]memory.ResolveResult, len(anchors))
	for i, a := range anchors {
		if rec, ok := f.recs[a]; ok {
			out[i] = memory.ResolveResult{Anchor: a, Kind: memory.ResolveFound, Record: rec}
		} else {
			out[i] = memory.ResolveResult{Anchor: a, Kind: memory.ResolveMissing}
		}
	}
	return out, nil
}

// flakyExtractor fails the first failTimes Extract calls, then delegates to the stub.
type flakyExtractor struct {
	mu        sync.Mutex
	failTimes int
	calls     int
}

func (e *flakyExtractor) Version() string { return "stub-extract-v1" }

func (e *flakyExtractor) Extract(_ context.Context, rec *memory.TimelineRecord) (enrichment.Extraction, error) {
	e.mu.Lock()
	e.calls++
	n := e.calls
	e.mu.Unlock()
	if n <= e.failTimes {
		return enrichment.Extraction{}, errors.New("extractor unavailable")
	}
	return enrichment.Extraction{
		Entities: []enrichment.Entity{{Name: "Postgres", Confidence: 0.9}},
		Claims:   []enrichment.Claim{{Subject: "user", Predicate: "prefer", Object: "x", Confidence: 0.7}},
	}, nil
}

type harness struct {
	res   *fakeResolver
	meta  *metamem.Store
	store *enmem.Store
	now   time.Time
}

func newHarness(t *testing.T, ext enrichment.Extractor) (*Daemon, *harness) {
	t.Helper()
	h := &harness{
		res:  newResolver(),
		meta: metamem.New(),
		now:  time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC),
	}
	h.store = enmem.New(h.meta)
	d := New(Config{
		Resolver:  h.res,
		Extractor: ext,
		Store:     h.store,
		Clock:     func() time.Time { return h.now },
		Backoff:   func(int) time.Duration { return time.Minute },
	})
	return d, h
}

func (h *harness) rawTurn(t *testing.T, minute int, content string) memory.Anchor {
	t.Helper()
	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: h.now.Add(time.Duration(minute) * time.Minute),
		ParticipantID:  uuid.New(),
		ConversationID: uuid.New(),
		RecordType:     memory.RecordTypeRawTurn,
		Content:        content,
	}
	a := h.res.add(rec)
	if err := h.meta.InitProcessing(context.Background(), a, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	return a
}

func (h *harness) extractionStatus(t *testing.T, a memory.Anchor) meta.StageStatus {
	t.Helper()
	got, err := h.meta.GetProcessingState(context.Background(), []memory.Anchor{a})
	if err != nil {
		t.Fatalf("get state: %v", err)
	}
	return got[a].ExtractionStatus
}

func task(a memory.Anchor) queue.EnrichmentTask {
	return queue.EnrichmentTask{Anchor: a, Priority: meta.PriorityNormal}
}

// --- tests ---

func TestExtractsRawTurnAndEmitsOutbox(t *testing.T) {
	d, h := newHarness(t, &flakyExtractor{})
	a := h.rawTurn(t, 0, "I prefer Postgres for the ledger")

	if err := d.ProcessBatch(context.Background(), []queue.EnrichmentTask{task(a)}); err != nil {
		t.Fatalf("process: %v", err)
	}
	if st := h.extractionStatus(t, a); st != meta.StatusDone {
		t.Fatalf("extraction_status = %q, want done", st)
	}
	// graph_sync stays pending (no consumer in Phase 3) — freshness tells the truth.
	got, _ := h.meta.GetProcessingState(context.Background(), []memory.Anchor{a})
	if got[a].GraphSyncStatus != meta.StatusPending {
		t.Fatalf("graph_sync_status = %q, want pending", got[a].GraphSyncStatus)
	}

	job := jobFor(t, h, a)
	ents, claims, _, events, _ := h.store.OutputCounts(context.Background(), job.ID)
	if ents != 1 || claims != 1 || events != 2 {
		t.Fatalf("outputs: entities=%d claims=%d events=%d, want 1/1/2", ents, claims, events)
	}
}

func TestSkipsSyntheticRecords(t *testing.T) {
	d, h := newHarness(t, &flakyExtractor{})
	rec := &memory.TimelineRecord{
		RecordID: uuid.New(), TimestampStart: h.now, ParticipantID: uuid.New(),
		RecordType: memory.RecordTypeEpisodeStart, Content: "Episode Boundary Here",
	}
	a := h.res.add(rec)
	_ = h.meta.InitProcessing(context.Background(), a, meta.PriorityNormal)

	if err := d.ProcessBatch(context.Background(), []queue.EnrichmentTask{task(a)}); err != nil {
		t.Fatalf("process: %v", err)
	}
	// Not extracted: extraction_status stays pending (the synthetic record is skipped).
	if st := h.extractionStatus(t, a); st != meta.StatusPending {
		t.Fatalf("synthetic should be skipped, extraction_status = %q", st)
	}
}

func TestIdempotentRedelivery(t *testing.T) {
	d, h := newHarness(t, &flakyExtractor{})
	a := h.rawTurn(t, 0, "I use Kafka and Redpanda")

	for range 3 { // redeliver the same task thrice
		if err := d.ProcessBatch(context.Background(), []queue.EnrichmentTask{task(a)}); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
	job := jobFor(t, h, a)
	if job.Attempts != 1 {
		t.Fatalf("redelivery re-ran extraction: attempts=%d, want 1", job.Attempts)
	}
	// The fake yields 1 entity; after 3 redeliveries it must still be 1, never 3
	// (the claim is refused once done; replace-by-job would dedup anyway).
	ents, _, _, _, _ := h.store.OutputCounts(context.Background(), job.ID)
	if ents != 1 {
		t.Fatalf("entities=%d, want 1 (no duplication across redeliveries)", ents)
	}
}

func TestRetryThenSucceed(t *testing.T) {
	ext := &flakyExtractor{failTimes: 1}
	d, h := newHarness(t, ext)
	a := h.rawTurn(t, 0, "I prefer Postgres")

	// First attempt fails -> job pending, scheduled for retry; status pending.
	if err := d.ProcessBatch(context.Background(), []queue.EnrichmentTask{task(a)}); err != nil {
		t.Fatalf("process: %v", err)
	}
	job := jobFor(t, h, a)
	if job.Status != enrichment.JobPending {
		t.Fatalf("after fail, job status = %q, want pending", job.Status)
	}
	if st := h.extractionStatus(t, a); st != meta.StatusPending {
		t.Fatalf("after fail, extraction_status = %q, want pending", st)
	}

	// Advance the clock past the backoff and run the retry scheduler.
	h.now = h.now.Add(2 * time.Minute)
	if err := d.retryDue(context.Background()); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if st := h.extractionStatus(t, a); st != meta.StatusDone {
		t.Fatalf("after retry, extraction_status = %q, want done", st)
	}
}

func TestFailureDeadLetters(t *testing.T) {
	ext := &flakyExtractor{failTimes: 100} // never succeeds
	d, h := newHarness(t, ext)
	a := h.rawTurn(t, 0, "I prefer Postgres")

	// Drive attempts: first consume (attempt 1), then 4 retries (attempts 2..5).
	if err := d.ProcessBatch(context.Background(), []queue.EnrichmentTask{task(a)}); err != nil {
		t.Fatalf("process: %v", err)
	}
	for i := range 4 {
		h.now = h.now.Add(time.Duration(i+2) * time.Minute)
		if err := d.retryDue(context.Background()); err != nil {
			t.Fatalf("retry %d: %v", i, err)
		}
	}
	job := jobFor(t, h, a)
	if job.Status != enrichment.JobFailed {
		t.Fatalf("job status = %q (attempts=%d), want failed", job.Status, job.Attempts)
	}
	got, _ := h.meta.GetProcessingState(context.Background(), []memory.Anchor{a})
	if got[a].ExtractionStatus != meta.StatusFailed || got[a].LastError == "" {
		t.Fatalf("dead-letter not surfaced: %+v", got[a])
	}
}

func TestReaperRecoversCrashedJob(t *testing.T) {
	// Claim a job directly (simulating a worker that then crashes mid-extraction:
	// the job is left running with a lease, never completed).
	d, h := newHarness(t, &flakyExtractor{})
	a := h.rawTurn(t, 0, "I prefer Postgres")
	key := enrichment.JobKey{Anchor: a, Type: enrichment.JobExtract, ModelVersion: "stub-extract-v1"}
	if _, claimed, err := h.store.ClaimJob(context.Background(), key, uuid.New(), h.now, 5*time.Minute); err != nil || !claimed {
		t.Fatalf("seed claim: claimed=%v err=%v", claimed, err)
	}

	// Before the lease expires the reaper does nothing.
	if err := d.reapStale(context.Background()); err != nil {
		t.Fatalf("reap: %v", err)
	}
	if st := h.extractionStatus(t, a); st != meta.StatusPending {
		t.Fatalf("reaper ran early: extraction_status = %q", st)
	}

	// After the lease expires the reaper re-claims and completes the job.
	h.now = h.now.Add(10 * time.Minute)
	if err := d.reapStale(context.Background()); err != nil {
		t.Fatalf("reap: %v", err)
	}
	if st := h.extractionStatus(t, a); st != meta.StatusDone {
		t.Fatalf("reaper did not recover crashed job: extraction_status = %q", st)
	}
}

func jobFor(t *testing.T, h *harness, a memory.Anchor) enrichment.Job {
	t.Helper()
	job, ok := h.store.JobByAnchor(a)
	if !ok {
		t.Fatalf("no job for anchor %v", a.RecordID)
	}
	return job
}
