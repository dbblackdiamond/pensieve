-- Phase 2 — episodes + semantic projection, in the Postgres MetadataStore.
-- Per the anchor/freshness contract (§5, §6, §8) these companion tables live in
-- Postgres, NEVER in the swappable ledger, and are NEVER SQL-joined to it: they
-- hold Anchors and resolve through the TimelineStore port. The ledger is untouched
-- by this migration.

-- episodes: the correctable index of discourse spans (design §8.3, contract §6).
-- Membership is DERIVED at read time by the §6.1 predicate against this table, so
-- retrospective boundary correction (Phase 5) never strands downstream anchors.
-- conversation_id is mandatory (membership is conversation-scoped). end_time uses a
-- far-future sentinel ('9999-12-31') while open — never NULL — so the predicate
-- start_time <= ts < end_time matches still-open episodes without NULL branches.
CREATE TABLE IF NOT EXISTS episodes (
    episode_id      UUID        PRIMARY KEY,
    participant_id  UUID        NOT NULL,
    conversation_id UUID        NOT NULL,
    start_time      TIMESTAMPTZ NOT NULL,
    end_time        TIMESTAMPTZ NOT NULL,          -- +inf sentinel while open
    last_activity   TIMESTAMPTZ NOT NULL,          -- last member ts; drives gap detection + soft-close
    start_record_id UUID,
    end_record_id   UUID,
    topic_summary   TEXT,
    status          TEXT        NOT NULL,           -- 'open' | 'closed'
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Membership lookup: (participant, conversation, time-range) — the §6.1 predicate.
CREATE INDEX IF NOT EXISTS episodes_membership
    ON episodes (participant_id, conversation_id, start_time, end_time);

-- Open-episode lookup: find the single open episode for a conversation, and back
-- the soft-close sweep (open episodes idle beyond the timeout).
CREATE INDEX IF NOT EXISTS episodes_open
    ON episodes (participant_id, conversation_id)
    WHERE status = 'open';

-- semantic_vectors: the pgvector projection (contract §8, design §9). Each row is
-- a POINTER back into the timeline, keyed by the Anchor (record id + ts_micros).
-- ts_micros is the int64 microseconds-since-epoch from memory.Anchor (NOT a
-- timestamptz) so it round-trips byte-for-byte. There is intentionally NO
-- episode_id column: membership is derived (contract §6.2). The embedding column is
-- created with the model dimension by the adapter's bootstrap; this migration only
-- ensures the extension exists and the relational columns/keys are present.
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS semantic_vectors (
    timeline_record_id      UUID        NOT NULL,
    ts_micros               BIGINT      NOT NULL,
    participant_id          UUID        NOT NULL,
    conversation_id         UUID        NOT NULL,
    record_type             TEXT        NOT NULL,
    embedding               vector      NOT NULL,
    embedding_model_version TEXT        NOT NULL,   -- targets stale vectors on re-embed
    content                 TEXT,
    summary                 TEXT,
    topics                  TEXT[],
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (timeline_record_id, ts_micros)     -- the Anchor is the key
);

-- Participant-scoped semantic search reads filter participant_id then rank by
-- cosine distance. The embedding column is intentionally DIMENSIONLESS (the model
-- fixes the dimension at write time), so MVP search is exact KNN (ORDER BY <=>,
-- correct but not ANN-accelerated). A fixed-dim column + ivfflat/hnsw ANN index is
-- a scale follow-up (contract §8).
CREATE INDEX IF NOT EXISTS semantic_vectors_participant
    ON semantic_vectors (participant_id);

-- processing_state gains the episode stage so episoded's progress is tracked and
-- surfaced as freshness alongside vector_status (Phase 1).
ALTER TABLE processing_state
    ADD COLUMN IF NOT EXISTS episode_status TEXT NOT NULL DEFAULT 'pending';

CREATE INDEX IF NOT EXISTS processing_state_episode_pending
    ON processing_state (ts_micros)
    WHERE episode_status = 'pending';
