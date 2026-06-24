#!/usr/bin/env bash
# Reset dev data IN PLACE (keeps the schema). Truncates the companion tables and
# the timeline ledger. Does not touch containers — use `make docker-compose-down`
# for a full teardown.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

# enrichment substrate (Phase 3): extracted_* and graph_sync_events CASCADE off
# enrichment_jobs; causal_links is empty until Phase 4.
pg "TRUNCATE enrichment_jobs, extracted_entities, extracted_claims, extracted_relations, graph_sync_events, causal_links CASCADE;"
pg "TRUNCATE episodes, semantic_vectors, processing_state;"
pg "TRUNCATE timeline_records;"
echo "PASS: truncated enrichment substrate, episodes, semantic_vectors, processing_state, timeline_records"
