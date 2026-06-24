// Package enrichment declares the shared structured-enrichment substrate: the
// Extractor and EnrichmentStore ports plus the dependency-free domain types they
// speak in. It is the one enrichment layer (design §13) on which Phase-4 causal
// linking, graph projection, and belief/revision tracking are built — so the
// table shapes, the Anchor convention, the job/retry model, and the graph-sync
// outbox are settled here once. See docs/specs/2026-06-18-phase-3-enrichment-substrate.md.
//
// Like the other *d ports, this package imports no backend and no framework: a
// port signature in terms of these types never drags a concrete store in.
package enrichment

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// JobType names a kind of async enrichment work. Phase 3 has only extraction;
// Phase 4 adds causal/graph_sync/revision jobs on the same substrate.
type JobType string

const (
	JobExtract JobType = "extract"
)

// JobStatus is the lifecycle of an enrichment_jobs row.
type JobStatus string

const (
	JobPending JobStatus = "pending" // never run, or scheduled for a backoff retry
	JobRunning JobStatus = "running" // claimed by a worker; lease_expires_at is set
	JobDone    JobStatus = "done"    // completed; outputs persisted
	JobFailed  JobStatus = "failed"  // terminal dead-letter (attempts exhausted)
)

// JobKey identifies one logical job: a (record, type, model version) triple. The
// model version is part of the key so a model bump forks a NEW job rather than
// clobbering the old outputs (§5.2). It is the UNIQUE constraint on enrichment_jobs.
type JobKey struct {
	Anchor       memory.Anchor
	Type         JobType
	ModelVersion string
}

// Job is one row of the durable retry/scheduling ledger (enrichment_jobs).
type Job struct {
	ID             uuid.UUID
	Key            JobKey
	ParticipantID  uuid.UUID
	Status         JobStatus
	Attempts       int
	MaxAttempts    int
	NextAttemptAt  time.Time
	LeaseExpiresAt time.Time // zero when not running
	LastError      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// Entity is one extracted_entities row.
type Entity struct {
	Name       string
	EntityType string
	Confidence float64
}

// Claim is one extracted_claims row. Its subject/predicate/object mirror the
// assertions index (design §12.2) so Phase 4 promotes claims into beliefs cleanly.
type Claim struct {
	Subject    string
	Predicate  string
	Object     string
	Confidence float64
}

// Relation is one extracted_relations row.
type Relation struct {
	SubjectEntity string
	RelationType  string
	ObjectEntity  string
	Confidence    float64
}

// Extraction is the structured output of one Extract call for one record.
type Extraction struct {
	Entities  []Entity
	Claims    []Claim
	Relations []Relation
}

// IsEmpty reports whether the extraction produced nothing.
func (e Extraction) IsEmpty() bool {
	return len(e.Entities) == 0 && len(e.Claims) == 0 && len(e.Relations) == 0
}

// GraphSyncEventType names the kind of outbox event.
type GraphSyncEventType string

const (
	EventEntitiesExtracted  GraphSyncEventType = "entities_extracted"
	EventClaimsExtracted    GraphSyncEventType = "claims_extracted"
	EventRelationsExtracted GraphSyncEventType = "relations_extracted"
)

// GraphSyncEvent is one outbox row (graph_sync_events). enrichd emits it in the
// same transaction as the extracted_* rows it describes; Phase-4 graphd consumes
// it. Payload is opaque JSON (the extracted-row ids graphd will upsert).
type GraphSyncEvent struct {
	Type    GraphSyncEventType
	Payload []byte
}

// Extractor is the structured-extraction port. Version is part of the job key, so
// it MUST be readable without running an extraction (§5.1 step 2). A local stub
// implements it deterministically; a real LLM is a dev drop-in behind the same port.
type Extractor interface {
	// Version returns the extractor/model identifier (e.g. "stub-extract-v1"). It
	// is cheap and side-effect-free.
	Version() string
	// Extract turns a record into structured entities/claims/relations + confidence.
	Extract(ctx context.Context, rec *memory.TimelineRecord) (Extraction, error)
}

// Store is the EnrichmentStore port — the substrate adapter. It owns the
// processing_state.extraction_status column (§4.4): WriteExtraction and FailJob
// flip it IN THE SAME TRANSACTION as the job status, so freshness can never
// disagree with the job. mem and postgres adapters implement it.
type Store interface {
	// ClaimJob atomically claims a job for the key (compare-and-set on its row):
	//   - existing status=done                       -> (job, false): skip, already extracted
	//   - existing status=running with a LIVE lease  -> (job, false): another worker owns it
	//   - no row / pending-due / running-expired-lease -> claim: status=running,
	//     lease_expires_at = now+leaseTTL, attempts += 1, returns (job, true)
	// This single guard prevents consumer-vs-consumer, consumer-vs-backfill, and
	// scheduler/reaper double-runs.
	ClaimJob(ctx context.Context, key JobKey, participantID uuid.UUID, now time.Time, leaseTTL time.Duration) (Job, bool, error)

	// WriteExtraction persists one job's outputs in ONE transaction: delete any
	// prior extracted_*/graph_sync_events for jobID (replace, not append), insert
	// the new rows + events, set the job done (clearing its lease), AND set
	// processing_state.extraction_status='done'. anchor is the record the job
	// belongs to (for the status write).
	WriteExtraction(ctx context.Context, jobID uuid.UUID, anchor memory.Anchor, ex Extraction, events []GraphSyncEvent) error

	// FailJob records an extraction failure in ONE transaction. Not terminal:
	// status='pending', next_attempt_at=nextAttempt, lease cleared,
	// extraction_status stays 'pending'. Terminal: status='failed' (dead-letter),
	// extraction_status='failed' + last_error. anchor is the record (for the status).
	FailJob(ctx context.Context, jobID uuid.UUID, anchor memory.Anchor, attempts int, nextAttempt time.Time, errMsg string, terminal bool) error

	// DueJobs returns up to limit pending jobs of jobType whose next_attempt_at <=
	// now (the retry scheduler poll), oldest first.
	DueJobs(ctx context.Context, jobType JobType, now time.Time, limit int) ([]Job, error)

	// ReapStaleJobs returns up to limit running jobs of jobType whose lease has
	// expired (lease_expires_at < now) — the crash-recovery poll, oldest first.
	ReapStaleJobs(ctx context.Context, jobType JobType, now time.Time, limit int) ([]Job, error)
}
