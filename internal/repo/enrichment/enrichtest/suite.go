// Package enrichtest provides the shared enrichment.Store contract suite, run
// against every substrate adapter (mem, postgres). It pins the behaviours the
// Phase-3 spec's correctness rests on: lease-aware claim idempotency,
// replace-by-job, single-tx extraction_status ownership, and due/stale polling.
package enrichtest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// Inspector exposes the persisted substrate rows for assertions. It is NOT part
// of the production enrichment.Store port (Phase 3 has no reader); each adapter
// implements it for tests, mirroring memq's Len/Drain helpers.
type Inspector interface {
	Job(ctx context.Context, jobID uuid.UUID) (enrichment.Job, bool, error)
	OutputCounts(ctx context.Context, jobID uuid.UUID) (entities, claims, relations, events int, err error)
}

// Backend bundles the three collaborators a backend must provide: the substrate
// store under test, the meta.Store it writes extraction_status into (so the suite
// can InitProcessing and read freshness back), and the Inspector.
type Backend struct {
	Store   enrichment.Store
	Meta    meta.Store
	Inspect Inspector
}

const leaseTTL = time.Minute

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

// RunSuite executes the contract against a backend factory. Each call to
// newBackend must return a fresh, empty backend.
func RunSuite(t *testing.T, newBackend func(t *testing.T) Backend) {
	t.Run("ClaimIsIdempotentOnceDone", func(t *testing.T) { testClaimIdempotent(t, newBackend(t)) })
	t.Run("ClaimLeaseGuard", func(t *testing.T) { testClaimLeaseGuard(t, newBackend(t)) })
	t.Run("ReplaceByJob", func(t *testing.T) { testReplaceByJob(t, newBackend(t)) })
	t.Run("SingleTxExtractionStatus", func(t *testing.T) { testSingleTxStatus(t, newBackend(t)) })
	t.Run("FailJobRetryThenTerminal", func(t *testing.T) { testFailJob(t, newBackend(t)) })
	t.Run("DueJobsRespectsBackoff", func(t *testing.T) { testDueJobs(t, newBackend(t)) })
	t.Run("ReapStaleRunningJobs", func(t *testing.T) { testReaper(t, newBackend(t)) })
}

func testClaimIdempotent(t *testing.T, b Backend) {
	ctx := context.Background()
	a := anchorAt(b, t, 0)
	key := keyFor(a)

	job, claimed, err := b.Store.ClaimJob(ctx, key, uuid.New(), base, leaseTTL)
	if err != nil || !claimed {
		t.Fatalf("first claim: claimed=%v err=%v", claimed, err)
	}
	mustWrite(t, b, job.ID, a, twoEntities)

	// Once done, a re-claim is a no-op skip.
	_, claimed, err = b.Store.ClaimJob(ctx, key, uuid.New(), base.Add(time.Second), leaseTTL)
	if err != nil || claimed {
		t.Fatalf("re-claim of done job: claimed=%v err=%v (want false)", claimed, err)
	}
}

func testClaimLeaseGuard(t *testing.T, b Backend) {
	ctx := context.Background()
	a := anchorAt(b, t, 0)
	key := keyFor(a)

	if _, claimed, _ := b.Store.ClaimJob(ctx, key, uuid.New(), base, leaseTTL); !claimed {
		t.Fatal("first claim should succeed")
	}
	// A concurrent claim while the lease is live must be refused.
	if _, claimed, _ := b.Store.ClaimJob(ctx, key, uuid.New(), base.Add(time.Second), leaseTTL); claimed {
		t.Fatal("second claim under a live lease should be refused")
	}
	// After the lease expires, the job can be stolen (crash recovery).
	if _, claimed, _ := b.Store.ClaimJob(ctx, key, uuid.New(), base.Add(2*leaseTTL), leaseTTL); !claimed {
		t.Fatal("claim after lease expiry should succeed (steal)")
	}
}

func testReplaceByJob(t *testing.T, b Backend) {
	ctx := context.Background()
	a := anchorAt(b, t, 0)
	job, _, _ := b.Store.ClaimJob(ctx, keyFor(a), uuid.New(), base, leaseTTL)

	mustWrite(t, b, job.ID, a, twoEntities)
	mustWrite(t, b, job.ID, a, oneEntity) // re-write the SAME job

	ents, _, _, _, err := b.Inspect.OutputCounts(ctx, job.ID)
	if err != nil {
		t.Fatalf("output counts: %v", err)
	}
	if ents != 1 {
		t.Fatalf("replace-by-job left %d entities, want 1 (no append)", ents)
	}
}

func testSingleTxStatus(t *testing.T, b Backend) {
	ctx := context.Background()
	a := anchorAt(b, t, 0)
	job, _, _ := b.Store.ClaimJob(ctx, keyFor(a), uuid.New(), base, leaseTTL)
	mustWrite(t, b, job.ID, a, twoEntities)

	// Job done AND extraction_status done — never one without the other.
	gotJob, ok, _ := b.Inspect.Job(ctx, job.ID)
	if !ok || gotJob.Status != enrichment.JobDone {
		t.Fatalf("job not done: %+v ok=%v", gotJob, ok)
	}
	if st := statusOf(t, b, a); st != meta.StatusDone {
		t.Fatalf("extraction_status = %q, want done (single-writer invariant)", st)
	}
}

func testFailJob(t *testing.T, b Backend) {
	ctx := context.Background()
	a := anchorAt(b, t, 0)
	job, _, _ := b.Store.ClaimJob(ctx, keyFor(a), uuid.New(), base, leaseTTL)

	// Non-terminal failure: job back to pending with a future retry; status pending.
	next := base.Add(5 * time.Minute)
	if err := b.Store.FailJob(ctx, job.ID, a, 1, next, "boom", false); err != nil {
		t.Fatalf("fail (retry): %v", err)
	}
	gotJob, _, _ := b.Inspect.Job(ctx, job.ID)
	if gotJob.Status != enrichment.JobPending {
		t.Fatalf("after non-terminal fail, status = %q, want pending", gotJob.Status)
	}
	if st := statusOf(t, b, a); st != meta.StatusPending {
		t.Fatalf("after retry-fail, extraction_status = %q, want pending", st)
	}

	// Terminal failure: dead-letter + extraction_status failed + last_error.
	if err := b.Store.FailJob(ctx, job.ID, a, 5, next, "fatal", true); err != nil {
		t.Fatalf("fail (terminal): %v", err)
	}
	gotJob, _, _ = b.Inspect.Job(ctx, job.ID)
	if gotJob.Status != enrichment.JobFailed || gotJob.LastError != "fatal" {
		t.Fatalf("terminal fail wrong: %+v", gotJob)
	}
	if st := statusOf(t, b, a); st != meta.StatusFailed {
		t.Fatalf("after terminal fail, extraction_status = %q, want failed", st)
	}
}

func testDueJobs(t *testing.T, b Backend) {
	ctx := context.Background()
	a := anchorAt(b, t, 0)
	job, _, _ := b.Store.ClaimJob(ctx, keyFor(a), uuid.New(), base, leaseTTL)
	// Schedule a retry in the future.
	future := base.Add(10 * time.Minute)
	_ = b.Store.FailJob(ctx, job.ID, a, 1, future, "retry", false)

	// Not due yet.
	due, err := b.Store.DueJobs(ctx, enrichment.JobExtract, base.Add(time.Minute), 10)
	if err != nil {
		t.Fatalf("due jobs: %v", err)
	}
	if len(due) != 0 {
		t.Fatalf("job due before its backoff elapsed: %d", len(due))
	}
	// Due once now >= next_attempt_at.
	due, _ = b.Store.DueJobs(ctx, enrichment.JobExtract, future.Add(time.Second), 10)
	if len(due) != 1 || due[0].ID != job.ID {
		t.Fatalf("due jobs after backoff = %+v, want [%v]", due, job.ID)
	}
}

func testReaper(t *testing.T, b Backend) {
	ctx := context.Background()
	a := anchorAt(b, t, 0)
	job, _, _ := b.Store.ClaimJob(ctx, keyFor(a), uuid.New(), base, leaseTTL) // running, lease=base+1m

	// Before the lease expires: nothing stale.
	stale, err := b.Store.ReapStaleJobs(ctx, enrichment.JobExtract, base.Add(30*time.Second), 10)
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if len(stale) != 0 {
		t.Fatalf("live-leased job reported stale: %d", len(stale))
	}
	// After the lease expires: the crashed-running job surfaces for recovery.
	stale, _ = b.Store.ReapStaleJobs(ctx, enrichment.JobExtract, base.Add(2*leaseTTL), 10)
	if len(stale) != 1 || stale[0].ID != job.ID {
		t.Fatalf("stale jobs = %+v, want [%v]", stale, job.ID)
	}
}

// --- helpers ---

func keyFor(a memory.Anchor) enrichment.JobKey {
	return enrichment.JobKey{Anchor: a, Type: enrichment.JobExtract, ModelVersion: "stub-extract-v1"}
}

func anchorAt(b Backend, t *testing.T, minute int) memory.Anchor {
	t.Helper()
	a := memory.NewAnchor(uuid.New(), base.Add(time.Duration(minute)*time.Minute))
	if err := b.Meta.InitProcessing(context.Background(), a, meta.PriorityNormal); err != nil {
		t.Fatalf("init processing: %v", err)
	}
	return a
}

func twoEntities() (enrichment.Extraction, []enrichment.GraphSyncEvent) {
	ex := enrichment.Extraction{Entities: []enrichment.Entity{{Name: "A", Confidence: 0.9}, {Name: "B", Confidence: 0.9}}}
	ev := []enrichment.GraphSyncEvent{{Type: enrichment.EventEntitiesExtracted, Payload: []byte(`{"n":2}`)}}
	return ex, ev
}

func oneEntity() (enrichment.Extraction, []enrichment.GraphSyncEvent) {
	ex := enrichment.Extraction{Entities: []enrichment.Entity{{Name: "A", Confidence: 0.9}}}
	ev := []enrichment.GraphSyncEvent{{Type: enrichment.EventEntitiesExtracted, Payload: []byte(`{"n":1}`)}}
	return ex, ev
}

func mustWrite(t *testing.T, b Backend, jobID uuid.UUID, a memory.Anchor, in func() (enrichment.Extraction, []enrichment.GraphSyncEvent)) {
	t.Helper()
	ex, ev := in()
	if err := b.Store.WriteExtraction(context.Background(), jobID, a, ex, ev); err != nil {
		t.Fatalf("write extraction: %v", err)
	}
}

func statusOf(t *testing.T, b Backend, a memory.Anchor) meta.StageStatus {
	t.Helper()
	got, err := b.Meta.GetProcessingState(context.Background(), []memory.Anchor{a})
	if err != nil {
		t.Fatalf("get processing state: %v", err)
	}
	return got[a].ExtractionStatus
}
