-- Phase 3 — shared structured enrichment substrate, in the Postgres MetadataStore.
-- See docs/specs/2026-06-18-phase-3-enrichment-substrate.md §4.
--
-- Every substrate table lives in the Postgres companion store, NEVER in the
-- swappable ledger and NEVER SQL-joined to it: each row holds the Anchor
-- (timeline_record_id + ts_micros) and resolves through the TimelineStore port.
-- ts_micros is the int64 microseconds-since-epoch from memory.Anchor (NOT a
-- timestamptz) so it round-trips byte-for-byte. timeline_record_id is TEXT to
-- match processing_state (migration 001) — the table this substrate is correlated
-- with (§4.6); the meta adapter binds memory.Anchor.RecordID as .String(). The
-- genuine in-Postgres PKs/FKs (job_id, source_job_id, event_id, *_id) stay UUID.
-- No table carries a denormalized episode_id: membership is derived (contract §6.2).

-- enrichment_jobs: the durable retry/scheduling ledger for async enrichment work
-- that is not a single boolean (multi-part extraction, backoff, leasing). The
-- summary status lives in processing_state; the attempt/backoff/lease state lives
-- here. job_type is 'extract' in Phase 3 ('causal'/'graph_sync'/'revision' in P4).
CREATE TABLE IF NOT EXISTS enrichment_jobs (
    job_id             UUID        PRIMARY KEY,
    timeline_record_id TEXT        NOT NULL,                    -- Anchor id (TEXT; §4.6)
    ts_micros          BIGINT      NOT NULL,                    -- Anchor ts
    participant_id     UUID        NOT NULL,                    -- hard isolation boundary
    job_type           TEXT        NOT NULL,
    model_version      TEXT        NOT NULL,                    -- scopes idempotent replacement (§5.2)
    status             TEXT        NOT NULL DEFAULT 'pending',  -- pending | running | done | failed(terminal)
    attempts           INTEGER     NOT NULL DEFAULT 0,
    max_attempts       INTEGER     NOT NULL DEFAULT 5,
    next_attempt_at    TIMESTAMPTZ NOT NULL DEFAULT now(),      -- backoff schedule (retry path)
    lease_expires_at   TIMESTAMPTZ,                             -- set while status='running'; NULL otherwise
    last_error         TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Idempotency: one logical job per (record, type, model version). A re-consume
    -- or backfill of the same record finds the existing job, never forks a duplicate.
    UNIQUE (timeline_record_id, ts_micros, job_type, model_version)
);

-- Retry poll (DueJobs): pending jobs whose backoff has elapsed.
CREATE INDEX IF NOT EXISTS enrichment_jobs_due
    ON enrichment_jobs (next_attempt_at)
    WHERE status = 'pending';

-- Reaper poll (ReapStaleJobs): running jobs whose lease has expired. A crashed
-- in-flight job is NOT 'pending', so DueJobs would never recover it — hence a
-- distinct index/poll.
CREATE INDEX IF NOT EXISTS enrichment_jobs_stale_running
    ON enrichment_jobs (lease_expires_at)
    WHERE status = 'running';

-- extracted_entities / extracted_claims / extracted_relations: the structured
-- extractor outputs. source_job_id + ON DELETE CASCADE is the idempotency
-- mechanism: a re-run replaces a job's outputs (delete-by-job, re-insert), never
-- appends duplicates. This FK is wholly within the MetadataStore (NOT a cross-engine
-- join to the ledger, which stays application-enforced via the orphan auditor).
CREATE TABLE IF NOT EXISTS extracted_entities (
    entity_id          UUID        PRIMARY KEY,
    source_job_id      UUID        NOT NULL REFERENCES enrichment_jobs(job_id) ON DELETE CASCADE,
    timeline_record_id TEXT        NOT NULL,
    ts_micros          BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    name               TEXT        NOT NULL,
    entity_type        TEXT,
    confidence         NUMERIC     NOT NULL,
    model_version      TEXT        NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS extracted_entities_anchor
    ON extracted_entities (timeline_record_id, ts_micros);

CREATE TABLE IF NOT EXISTS extracted_claims (
    claim_id           UUID        PRIMARY KEY,
    source_job_id      UUID        NOT NULL REFERENCES enrichment_jobs(job_id) ON DELETE CASCADE,
    timeline_record_id TEXT        NOT NULL,
    ts_micros          BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    subject            TEXT        NOT NULL,                    -- mirrors assertions (§12.2) so P4 promotes cleanly
    predicate          TEXT        NOT NULL,
    object             TEXT        NOT NULL,
    confidence         NUMERIC     NOT NULL,
    model_version      TEXT        NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS extracted_claims_anchor
    ON extracted_claims (timeline_record_id, ts_micros);

CREATE TABLE IF NOT EXISTS extracted_relations (
    relation_id        UUID        PRIMARY KEY,
    source_job_id      UUID        NOT NULL REFERENCES enrichment_jobs(job_id) ON DELETE CASCADE,
    timeline_record_id TEXT        NOT NULL,
    ts_micros          BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    subject_entity     TEXT        NOT NULL,
    relation_type      TEXT        NOT NULL,
    object_entity      TEXT        NOT NULL,
    confidence         NUMERIC     NOT NULL,
    model_version      TEXT        NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS extracted_relations_anchor
    ON extracted_relations (timeline_record_id, ts_micros);

-- graph_sync_events: the transactional outbox. enrichd writes the extracted_* rows
-- AND this event AND the job status in ONE Postgres transaction (no 2PC). Phase-4
-- graphd polls status='pending', upserts the graph, and marks 'consumed'. Until
-- then the table fills and is read by no one — the intended pre-consumer state. No
-- episode_id: graphd resolves membership at sync time (contract §6.2).
CREATE TABLE IF NOT EXISTS graph_sync_events (
    event_id           UUID        PRIMARY KEY,
    source_job_id      UUID        NOT NULL REFERENCES enrichment_jobs(job_id) ON DELETE CASCADE,
    timeline_record_id TEXT        NOT NULL,
    ts_micros          BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    event_type         TEXT        NOT NULL,                    -- entities_extracted | claims_extracted | relations_extracted
    payload            JSONB       NOT NULL,                    -- extracted-row ids for graphd to upsert (P4)
    status             TEXT        NOT NULL DEFAULT 'pending',  -- pending | consumed (set by graphd, P4)
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS graph_sync_events_pending
    ON graph_sync_events (created_at)
    WHERE status = 'pending';

-- causal_links: created here EMPTY, owned and populated by Phase 4 (§4.5). It is
-- anchor-self-contained, so it stands alone as the shared-substrate proof. Both
-- ends are stored as full composite Anchors (the contract §1 portability rule the
-- §11.3 example predates); referential integrity to the ledger is app-enforced.
-- Direction (design §11.3): source = LATER record creating the link; target =
-- EARLIER record referenced/continued/revised/depended-on.
CREATE TABLE IF NOT EXISTS causal_links (
    causal_link_id     UUID        PRIMARY KEY,
    source_record_id   TEXT        NOT NULL,                    -- later Anchor id
    source_ts_micros   BIGINT      NOT NULL,
    target_record_id   TEXT        NOT NULL,                    -- earlier Anchor id
    target_ts_micros   BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    link_type          TEXT        NOT NULL,                    -- back_reference|continuation|consequence|revision|supersession|support
    confidence         NUMERIC,
    evidence           TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS causal_links_source ON causal_links (source_record_id, source_ts_micros);
CREATE INDEX IF NOT EXISTS causal_links_target ON causal_links (target_record_id, target_ts_micros);

-- processing_state gains the two new stages so enrichd's progress is tracked and
-- surfaced as freshness alongside vector/episode. extraction_status is owned and
-- written by the EnrichmentStore writer IN THE SAME TX as the job (§4.4), never by
-- a separate SetStageStatus call. graph_sync_status stays 'pending' until graphd
-- (P4) flips it, so Phase 3 correctly reports graph_sync as AbsentPending.
ALTER TABLE processing_state ADD COLUMN IF NOT EXISTS extraction_status TEXT NOT NULL DEFAULT 'pending';
ALTER TABLE processing_state ADD COLUMN IF NOT EXISTS graph_sync_status TEXT NOT NULL DEFAULT 'pending';

CREATE INDEX IF NOT EXISTS processing_state_extraction_pending
    ON processing_state (ts_micros) WHERE extraction_status = 'pending';
CREATE INDEX IF NOT EXISTS processing_state_graph_sync_pending
    ON processing_state (ts_micros) WHERE graph_sync_status = 'pending';
