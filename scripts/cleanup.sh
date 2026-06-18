#!/usr/bin/env bash
# Reset dev data IN PLACE (keeps the schema). Truncates the companion tables and
# the timeline ledger. Does not touch containers — use `make docker-compose-down`
# for a full teardown.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

pg "TRUNCATE episodes, semantic_vectors, processing_state;"
pg "TRUNCATE timeline_records;"
echo "PASS: truncated episodes, semantic_vectors, processing_state, timeline_records"
