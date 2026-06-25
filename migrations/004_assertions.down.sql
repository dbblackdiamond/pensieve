-- Reverse of 004_assertions.up.sql. Drop the processing_state additions first, then
-- the belief tables. causal_links is owned by 003 and is NOT dropped here.
DROP INDEX IF EXISTS processing_state_belief_pending;
DROP INDEX IF EXISTS processing_state_causal_pending;
ALTER TABLE processing_state DROP COLUMN IF EXISTS belief_status;
ALTER TABLE processing_state DROP COLUMN IF EXISTS causal_link_status;

DROP TABLE IF EXISTS assertion_revisions;
DROP TABLE IF EXISTS assertions;
