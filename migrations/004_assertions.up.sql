-- Phase 4 — bi-temporal belief state, in the Postgres MetadataStore.
-- See docs/specs/2026-06-23-phase-4-causality-graph-belief.md §4.
--
-- causal_links was created EMPTY in migration 003 and is populated (not altered)
-- by Phase 4 — that migration's falsifiable claim, confirmed: §4.3 writes the 003
-- columns unchanged. This migration adds the two belief tables and extends
-- processing_state with the causal + belief stages.
--
-- Per the contract: every row holds the Anchor (timeline_record_id TEXT to match
-- processing_state / 003, ts_micros int64), no denormalized episode_id (membership
-- is derived, contract §6), and never SQL-joins the swappable ledger. The genuine
-- in-Postgres PKs (claim_id, revision_id) stay UUID.

-- assertions: the mutable CURRENT VIEW of belief (design §12.2, contract §9.2).
-- CONTENT IS IMMUTABLE (§4.1, §13/F5): subject/predicate/object never change after
-- insert; only status, superseded_by_claim_id, and valid_until are ever UPDATEd. A
-- "revised" belief is a NEW row (supersession-style), so the as-of-valid-T read off
-- this table is unconditionally correct without a log fallback. valid_until uses the
-- +∞ sentinel (memory.MaxTime = 9999-12-31), never NULL, matching episodes.end_time.
CREATE TABLE IF NOT EXISTS assertions (
    claim_id               UUID        PRIMARY KEY,
    timeline_record_id     TEXT        NOT NULL,                   -- source record Anchor id (TEXT; §4.6/003)
    ts_micros              BIGINT      NOT NULL,                   -- source Anchor ts
    participant_id         UUID        NOT NULL,                   -- hard isolation boundary, mandatory on reads
    subject                TEXT        NOT NULL,                   -- immutable after insert
    predicate              TEXT        NOT NULL,                   -- immutable after insert
    object                 TEXT        NOT NULL,                   -- immutable after insert
    confidence             NUMERIC,
    valid_from             TIMESTAMPTZ NOT NULL,                   -- when the belief became true in the world
    valid_until            TIMESTAMPTZ NOT NULL,                   -- +∞ sentinel while still true; never NULL
    status                 TEXT        NOT NULL DEFAULT 'active',  -- active | superseded | invalidated
    superseded_by_claim_id UUID,                                  -- set on supersession; the row is never deleted
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Current-belief lookup: active assertions for a (participant, subject).
CREATE INDEX IF NOT EXISTS assertions_current
    ON assertions (participant_id, subject) WHERE status = 'active';

-- Valid-time range scan for historical "as-of T".
CREATE INDEX IF NOT EXISTS assertions_valid_time
    ON assertions (participant_id, subject, valid_from, valid_until);

-- assertion_revisions: the append-only TEMPORAL SOURCE (contract §9.2). One row per
-- change, carrying the CONTENT SNAPSHOT as of that change, so the log alone
-- reconstructs belief VALUE over time. decision_time = the assertion_revised timeline
-- record's timestamp_start (§4.5 single-stamp), never an independent now(). revision_id
-- is deterministic (hash of the revision identity) so a re-drive is ON CONFLICT no-op.
CREATE TABLE IF NOT EXISTS assertion_revisions (
    revision_id            UUID        PRIMARY KEY,                -- deterministic; re-drive dedups
    claim_id               UUID        NOT NULL,                   -- the assertion this revises (same store; no FK)
    participant_id         UUID        NOT NULL,
    subject                TEXT        NOT NULL,                   -- content snapshot AS OF this change
    predicate              TEXT        NOT NULL,
    object                 TEXT        NOT NULL,
    change_type            TEXT        NOT NULL,                   -- created | revised | superseded | invalidated
    prior_status           TEXT,
    new_status             TEXT        NOT NULL,
    valid_from             TIMESTAMPTZ NOT NULL,
    valid_until            TIMESTAMPTZ NOT NULL,                   -- +∞ sentinel while open
    decision_time          TIMESTAMPTZ NOT NULL,                  -- = assertion_revised record's timestamp_start
    evidence_record_id     TEXT        NOT NULL,                   -- evidence Anchor id (TEXT)
    evidence_ts_micros     BIGINT      NOT NULL,                   -- evidence Anchor ts
    confidence             NUMERIC,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Bi-temporal replay "as known at K": revisions with decision_time <= K.
CREATE INDEX IF NOT EXISTS assertion_revisions_bitemporal
    ON assertion_revisions (participant_id, subject, decision_time);
CREATE INDEX IF NOT EXISTS assertion_revisions_claim
    ON assertion_revisions (claim_id, decision_time);

-- processing_state gains the causal + belief stages. Each is owned by ONE writer in
-- ONE transaction (the §4.4 single-writer rule): the CausalStore writer flips
-- causal_link_status with the causal_links rows; the AssertionStore writer flips
-- belief_status with the assertion/revision rows. graph_sync_status (added in 003)
-- now has a consumer (graphd) that flips it once no pending event remains (§13/F6).
ALTER TABLE processing_state ADD COLUMN IF NOT EXISTS causal_link_status TEXT NOT NULL DEFAULT 'pending';
ALTER TABLE processing_state ADD COLUMN IF NOT EXISTS belief_status      TEXT NOT NULL DEFAULT 'pending';

CREATE INDEX IF NOT EXISTS processing_state_causal_pending
    ON processing_state (ts_micros) WHERE causal_link_status = 'pending';
CREATE INDEX IF NOT EXISTS processing_state_belief_pending
    ON processing_state (ts_micros) WHERE belief_status = 'pending';
