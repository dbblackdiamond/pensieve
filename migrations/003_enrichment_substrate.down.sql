-- Reverse of 003_enrichment_substrate.up.sql. Drop the new processing_state
-- indexes/columns first, then the substrate tables (extracted_* and
-- graph_sync_events reference enrichment_jobs, so drop them before it).
DROP INDEX IF EXISTS processing_state_graph_sync_pending;
DROP INDEX IF EXISTS processing_state_extraction_pending;
ALTER TABLE processing_state DROP COLUMN IF EXISTS graph_sync_status;
ALTER TABLE processing_state DROP COLUMN IF EXISTS extraction_status;

DROP TABLE IF EXISTS causal_links;
DROP TABLE IF EXISTS graph_sync_events;
DROP TABLE IF EXISTS extracted_relations;
DROP TABLE IF EXISTS extracted_claims;
DROP TABLE IF EXISTS extracted_entities;
DROP TABLE IF EXISTS enrichment_jobs;
