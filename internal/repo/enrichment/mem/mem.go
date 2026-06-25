// Package mem is an in-memory enrichment.Store for `make local` and unit tests.
//
// It owns processing_state.extraction_status the same way the postgres adapter
// does (§4.4): WriteExtraction/FailJob flip the stage status (via the injected
// meta.Store) in the same call that mutates the job, so the two never disagree.
// mem has no crash, so the strict crash-mid-tx atomicity guarantee is only
// *proven* by the postgres adapter; here both writes simply complete before the
// call returns. Replace-by-job is exact (a job's outputs are stored under its id
// and overwritten wholesale on re-write).
package mem

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// outputs are the extracted_* rows + outbox events produced by one job.
type outputs struct {
	ex     enrichment.Extraction
	events []enrichment.GraphSyncEvent
}

// outboxPutter is the optional shared graph-sync outbox (graphsync.MemOutbox). When
// set, WriteExtraction also publishes its events there so graphd drains one stream.
type outboxPutter interface {
	Put(anchor memory.Anchor, participantID uuid.UUID, evs []enrichment.GraphSyncEvent)
}

// Store is a concurrency-safe in-memory enrichment substrate.
type Store struct {
	mu     sync.Mutex
	meta   meta.Store // owns the extraction_status write (single-writer rule, §4.4)
	jobs   map[uuid.UUID]*enrichment.Job
	byKey  map[enrichment.JobKey]uuid.UUID
	out    map[uuid.UUID]outputs // keyed by source job id (replace-by-job)
	outbox outboxPutter          // optional shared graph-sync outbox (nil in Phase-3 tests)
	clock  func() time.Time
}

// SetOutbox wires the shared graph-sync outbox (cli/local.go). Optional: nil leaves
// events stored only internally (the Phase-3 default, exercised by enrichtest).
func (s *Store) SetOutbox(o outboxPutter) { s.outbox = o }

// New returns an empty in-memory enrichment store. meta is where the
// extraction_status stage status is written (the same row InitProcessing created).
func New(metaStore meta.Store) *Store {
	return &Store{
		meta:  metaStore,
		jobs:  make(map[uuid.UUID]*enrichment.Job),
		byKey: make(map[enrichment.JobKey]uuid.UUID),
		out:   make(map[uuid.UUID]outputs),
		clock: time.Now,
	}
}

const defaultMaxAttempts = 5

// ClaimJob implements enrichment.Store: an atomic compare-and-set claim.
func (s *Store) ClaimJob(ctx context.Context, key enrichment.JobKey, participantID uuid.UUID, now time.Time, leaseTTL time.Duration) (enrichment.Job, bool, error) {
	if err := ctx.Err(); err != nil {
		return enrichment.Job{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if id, ok := s.byKey[key]; ok {
		j := s.jobs[id]
		switch j.Status {
		case enrichment.JobDone:
			return *j, false, nil
		case enrichment.JobRunning:
			if j.LeaseExpiresAt.After(now) {
				return *j, false, nil // live lease: another worker owns it
			}
			// expired lease -> steal below
		case enrichment.JobPending:
			if j.NextAttemptAt.After(now) {
				return *j, false, nil // scheduled for a future retry; not due
			}
		case enrichment.JobFailed:
			return *j, false, nil // terminal dead-letter
		}
		j.Status = enrichment.JobRunning
		j.Attempts++
		j.LeaseExpiresAt = now.Add(leaseTTL)
		j.UpdatedAt = now
		return *j, true, nil
	}

	// No row: create + claim.
	j := &enrichment.Job{
		ID:             uuid.New(),
		Key:            key,
		ParticipantID:  participantID,
		Status:         enrichment.JobRunning,
		Attempts:       1,
		MaxAttempts:    defaultMaxAttempts,
		NextAttemptAt:  now,
		LeaseExpiresAt: now.Add(leaseTTL),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	s.jobs[j.ID] = j
	s.byKey[key] = j.ID
	return *j, true, nil
}

// WriteExtraction implements enrichment.Store: replace the job's outputs, mark it
// done, and flip extraction_status=done — all before returning.
func (s *Store) WriteExtraction(ctx context.Context, jobID uuid.UUID, anchor memory.Anchor, ex enrichment.Extraction, events []enrichment.GraphSyncEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	j, ok := s.jobs[jobID]
	if !ok {
		s.mu.Unlock()
		return nil
	}
	s.out[jobID] = outputs{ex: ex, events: events} // replace-by-job (overwrite)
	j.Status = enrichment.JobDone
	j.LeaseExpiresAt = time.Time{}
	j.LastError = ""
	j.UpdatedAt = s.clock().UTC()
	pid := j.ParticipantID
	outbox := s.outbox
	s.mu.Unlock()

	if outbox != nil {
		outbox.Put(anchor, pid, events) // publish to the shared outbox for graphd
	}
	// Single-writer: the substrate adapter owns the freshness column.
	return s.meta.SetStageStatus(ctx, anchor, meta.StageExtraction, meta.StatusDone, "")
}

// FailJob implements enrichment.Store.
func (s *Store) FailJob(ctx context.Context, jobID uuid.UUID, anchor memory.Anchor, attempts int, nextAttempt time.Time, errMsg string, terminal bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	j, ok := s.jobs[jobID]
	if !ok {
		s.mu.Unlock()
		return nil
	}
	j.Attempts = attempts
	j.LeaseExpiresAt = time.Time{}
	j.LastError = errMsg
	j.UpdatedAt = s.clock().UTC()
	status := meta.StatusPending
	if terminal {
		j.Status = enrichment.JobFailed
		status = meta.StatusFailed
	} else {
		j.Status = enrichment.JobPending
		j.NextAttemptAt = nextAttempt
	}
	s.mu.Unlock()

	return s.meta.SetStageStatus(ctx, anchor, meta.StageExtraction, status, errMsg)
}

// DueJobs implements enrichment.Store: pending jobs of jobType that are due.
func (s *Store) DueJobs(ctx context.Context, jobType enrichment.JobType, now time.Time, limit int) ([]enrichment.Job, error) {
	return s.poll(ctx, limit, func(j *enrichment.Job) bool {
		return j.Key.Type == jobType && j.Status == enrichment.JobPending && !j.NextAttemptAt.After(now)
	})
}

// ReapStaleJobs implements enrichment.Store: running jobs whose lease has expired.
func (s *Store) ReapStaleJobs(ctx context.Context, jobType enrichment.JobType, now time.Time, limit int) ([]enrichment.Job, error) {
	return s.poll(ctx, limit, func(j *enrichment.Job) bool {
		return j.Key.Type == jobType && j.Status == enrichment.JobRunning && j.LeaseExpiresAt.Before(now)
	})
}

func (s *Store) poll(ctx context.Context, limit int, match func(*enrichment.Job) bool) ([]enrichment.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, nil
	}
	s.mu.Lock()
	var out []enrichment.Job
	for _, j := range s.jobs {
		if match(j) {
			out = append(out, *j)
		}
	}
	s.mu.Unlock()
	sort.Slice(out, func(i, k int) bool {
		if out[i].Key.Anchor.TSMicros != out[k].Key.Anchor.TSMicros {
			return out[i].Key.Anchor.TSMicros < out[k].Key.Anchor.TSMicros
		}
		return out[i].Key.Anchor.RecordID.String() < out[k].Key.Anchor.RecordID.String()
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// ClaimsForAnchor implements enrichment.ClaimReader: the claims persisted for a
// record. It finds the record's job(s) and returns their stored claims (replace-by-
// job means at most one live output set per job).
func (s *Store) ClaimsForAnchor(ctx context.Context, anchor memory.Anchor) ([]enrichment.Claim, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []enrichment.Claim
	for id, j := range s.jobs {
		if j.Key.Anchor == anchor {
			out = append(out, s.out[id].ex.Claims...)
		}
	}
	return out, nil
}

// --- inspection (test-only; not part of the enrichment.Store port) ---

// Job returns the job by id (for tests).
func (s *Store) Job(ctx context.Context, jobID uuid.UUID) (enrichment.Job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j, ok := s.jobs[jobID]; ok {
		return *j, true, nil
	}
	return enrichment.Job{}, false, nil
}

// JobByAnchor returns the job for an anchor regardless of status (test helper;
// Phase 3 has at most one extract job per anchor).
func (s *Store) JobByAnchor(a memory.Anchor) (enrichment.Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.Key.Anchor == a {
			return *j, true
		}
	}
	return enrichment.Job{}, false
}

// OutputCounts returns the number of persisted rows for a job (for tests).
func (s *Store) OutputCounts(ctx context.Context, jobID uuid.UUID) (entities, claims, relations, events int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o := s.out[jobID]
	return len(o.ex.Entities), len(o.ex.Claims), len(o.ex.Relations), len(o.events), nil
}
