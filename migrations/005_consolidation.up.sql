-- Phase 5 — consolidation, in the Postgres MetadataStore.
-- See docs/specs/2026-06-26-phase-5-consolidation-retrieval-api.md §4.
--
-- Like every companion table this lives in Postgres, NEVER in the swappable ledger
-- and NEVER SQL-joined to it: each row holds the Anchor (id + ts_micros) and resolves
-- through the TimelineStore port. There is NO denormalized membership episode_id in a
-- projection; the episode_id on consolidated_memories is the consolidation UNIT's
-- identity (this row IS episode E's gen-N summary), not a "which episode does record R
-- belong to" pointer — the same exception that lets episodes.episode_id exist (§4.1).

-- consolidated_memories: generation-keyed, supersede-never-delete (design §5.1, §16.3;
-- §13 B1/B2). The id is DETERMINISTIC = id(episode_id, generation) — NOT a content hash
-- — so a reverted content state advances the monotonic generation to a FRESH id and can
-- never collide with an already-superseded row (B2). A crash-retry of the SAME generation
-- is an ON CONFLICT (consolidated_memory_id) DO NOTHING no-op (the heal case).
CREATE TABLE IF NOT EXISTS consolidated_memories (
    consolidated_memory_id UUID        PRIMARY KEY,                  -- = id(episode_id, generation); NOT content
    episode_id             UUID        NOT NULL,                      -- the consolidation UNIT's identity (§4.1 note)
    generation             INTEGER     NOT NULL,                      -- monotonic; a reverted content state still advances it
    participant_id         UUID        NOT NULL,                      -- hard isolation boundary, mandatory on every read
    conversation_id        UUID        NOT NULL,
    content_signature      TEXT        NOT NULL,                      -- SHA-256(members + Content + bounds); EXCLUDES status (M8)
    summary_record_id      TEXT        NOT NULL,                      -- the episode_summary ledger record (the summary's SOLE home)
    summary_ts_micros      BIGINT      NOT NULL,
    topics                 TEXT[]      NOT NULL DEFAULT '{}',
    pivotal_record_ids     JSONB       NOT NULL DEFAULT '[]',         -- [{record_id, ts_micros}] full Anchors (§5.3)
    retention_tier         TEXT        NOT NULL DEFAULT 'recent',     -- recent|medium|old (§16.4) — a RECOMMENDATION
    status                 TEXT        NOT NULL DEFAULT 'active',     -- active | superseded (never deleted, §16.4)
    superseded_by_id       UUID,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- At most one ACTIVE consolidation per episode. The non-deferrable partial unique index
-- checks uniqueness per-statement, so the writer MUST UPDATE old->superseded BEFORE
-- INSERT new->active, inside the per-episode lease (§5.1/B1).
CREATE UNIQUE INDEX IF NOT EXISTS consolidated_active_per_episode
    ON consolidated_memories (episode_id) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS consolidated_by_participant
    ON consolidated_memories (participant_id, conversation_id, created_at);
CREATE INDEX IF NOT EXISTS consolidated_pending_promotion
    ON consolidated_memories (retention_tier, created_at) WHERE status = 'active';
-- Backs IsPivotal's `pivotal_record_ids @> ...` containment (the global tombstone-eligibility
-- check), so it is not a full-table scan as the table grows.
CREATE INDEX IF NOT EXISTS consolidated_pivotal_gin
    ON consolidated_memories USING gin (pivotal_record_ids);

-- episodes correction/lineage columns (design §8.4, §21.2; contract §3.5).
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS consolidation_generation INTEGER     NOT NULL DEFAULT 0;  -- §3.1 monotonic
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS corrected_at             TIMESTAMPTZ;
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS correction_count         INTEGER     NOT NULL DEFAULT 0;
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS superseded_by_episode_id UUID;  -- reserved for merge/split lineage (OUT of scope, §5.5)

-- reinforcement_signals: the dedup ledger for retrieval reinforcement (§7/§13 M6). A
-- (record, signal) bumped within the dedup window D is NOT re-counted, so an at-least-once
-- retry of a whole answer's evidence batch cannot inflate salience. last_at_micros is the
-- last time this (anchor, signal) was counted; BumpReinforcement compares against it.
CREATE TABLE IF NOT EXISTS reinforcement_signals (
    timeline_record_id TEXT   NOT NULL,
    ts_micros          BIGINT NOT NULL,
    signal             TEXT   NOT NULL,
    last_at_micros     BIGINT NOT NULL,
    PRIMARY KEY (timeline_record_id, ts_micros, signal)
);

-- Promotion poll: active records whose reinforcement count crossed the threshold and are
-- still normal priority (§5.6). The per-cycle budget caps how many promote per sweep.
CREATE INDEX IF NOT EXISTS processing_state_reinforced
    ON processing_state (retrieval_reinforcement_count)
    WHERE processing_priority = 'normal';

-- Reconciliation poll: episodes whose consolidation is stale/pending. consolidation_status
-- already exists (migration 001, default 'not_started'); this is the partial index the
-- reconciliation sweep uses. Consolidation status is tracked at the EPISODE level on the
-- consolidated_memories row (§4.4), not fanned out across every member record.
CREATE INDEX IF NOT EXISTS processing_state_consolidation_pending
    ON processing_state (ts_micros) WHERE consolidation_status = 'pending';
