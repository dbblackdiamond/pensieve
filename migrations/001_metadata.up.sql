-- processing_state: the operational control plane for async enrichment
-- (design §14.2). Keyed by the Anchor (record id + ts_micros) so it mirrors the
-- ledger pointer exactly; ts_micros is the int64 microseconds-since-epoch from
-- memory.Anchor, NOT a timestamptz, so it round-trips byte-for-byte.
CREATE TABLE IF NOT EXISTS processing_state (
    timeline_record_id            TEXT        NOT NULL,
    ts_micros                     BIGINT      NOT NULL,
    vector_status                 TEXT        NOT NULL DEFAULT 'pending',
    consolidation_status          TEXT        NOT NULL DEFAULT 'not_started',
    processing_priority           TEXT        NOT NULL DEFAULT 'normal',
    retrieval_reinforcement_count INTEGER     NOT NULL DEFAULT 0,
    last_error                    TEXT,
    updated_at                    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (timeline_record_id, ts_micros)
);

-- Backs OldestPending / ListPending (enrichment-lag gauge + reconciliation).
CREATE INDEX IF NOT EXISTS processing_state_vector_pending
    ON processing_state (ts_micros)
    WHERE vector_status = 'pending';
