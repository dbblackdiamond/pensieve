#!/usr/bin/env bash
# C3 — Graph-sync outbox: enrichd emits graph_sync_events transactionally with the
# extracted rows (Phase 3). There is no consumer yet — graphd lands in Phase 4 — so
# events stay 'pending' and graph_sync_status stays 'pending'. This is the intended
# pre-consumer state, and freshness tells the truth about it.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
rid=$(ingest "$P" "$C" "I prefer Postgres and Redpanda" | jq -r .record_id)
sleep 3

# One outbox event per non-empty extraction kind (entities, claims, relations).
events=$(pg "SELECT count(*) FROM graph_sync_events WHERE timeline_record_id='$rid';")
expect_eq "$events" "3" "one outbox event per non-empty extraction kind"

# All events are pending (no graphd consumer in Phase 3).
pending=$(pg "SELECT count(*) FROM graph_sync_events WHERE timeline_record_id='$rid' AND status='pending';")
expect_eq "$pending" "3" "every event is pending (awaiting Phase-4 graphd)"

# Freshness reports graph_sync as still pending even though extraction is done.
es=$(pg "SELECT extraction_status FROM processing_state WHERE timeline_record_id='$rid';")
gs=$(pg "SELECT graph_sync_status FROM processing_state WHERE timeline_record_id='$rid';")
expect_eq "$es" "done" "extraction_status is done"
expect_eq "$gs" "pending" "graph_sync_status stays pending (consumer doesn't exist yet)"

echo "--- outbox events (type / status) ---"
pg "SELECT event_type, status FROM graph_sync_events WHERE timeline_record_id='$rid' ORDER BY event_type;"
