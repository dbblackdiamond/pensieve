DROP INDEX IF EXISTS processing_state_episode_pending;
ALTER TABLE processing_state DROP COLUMN IF EXISTS episode_status;
DROP TABLE IF EXISTS semantic_vectors;
DROP TABLE IF EXISTS episodes;
