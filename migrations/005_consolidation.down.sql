-- Reverse of 005_consolidation.up.sql. Drop the reconciliation index and the episodes
-- lineage columns, then the consolidated_memories table. processing_state's
-- consolidation_status / retrieval_reinforcement_count are owned by 001 and NOT dropped.
DROP INDEX IF EXISTS processing_state_consolidation_pending;
DROP INDEX IF EXISTS processing_state_reinforced;
DROP TABLE IF EXISTS reinforcement_signals;

ALTER TABLE episodes DROP COLUMN IF EXISTS superseded_by_episode_id;
ALTER TABLE episodes DROP COLUMN IF EXISTS correction_count;
ALTER TABLE episodes DROP COLUMN IF EXISTS corrected_at;
ALTER TABLE episodes DROP COLUMN IF EXISTS consolidation_generation;

DROP TABLE IF EXISTS consolidated_memories;
