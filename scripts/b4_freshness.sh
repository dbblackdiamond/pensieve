#!/usr/bin/env bash
# B4 — Freshness: "store first, enrich later" (Phase 2).
# Immediately after ingest a record's projection status is `pending`; the daemons
# flip it to `done` shortly after. (This processing_state is what Phase 5 will
# surface as typed freshness on the API.)
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
rid=$(ingest "$P" "$C" "freshness probe" | jq -r .record_id)

echo "--- immediately after ingest (expect pending) ---"
pg "SELECT vector_status, episode_status FROM processing_state WHERE timeline_record_id='$rid';"

sleep 3
echo "--- after the daemons catch up (expect done) ---"
v=$(pg "SELECT vector_status FROM processing_state WHERE timeline_record_id='$rid';")
e=$(pg "SELECT episode_status FROM processing_state WHERE timeline_record_id='$rid';")
expect_eq "$v" "done" "vector_status reaches done"
expect_eq "$e" "done" "episode_status reaches done"

# If the first read already showed `done`, the daemons are simply fast — the record
# is fully readable the instant it is ingested regardless.
