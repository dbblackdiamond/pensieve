#!/usr/bin/env bash
# C4 — Generic backfill, heal mode: re-enroll a ledger record whose
# processing_state row went missing (the Append/InitProcessing-crash gap, Phase 3).
# We simulate the gap by deleting the control-plane row, then run
# `pensieve backfill --heal`, which scans the ledger per-participant and recreates
# the row via InitProcessing.
#
# NOTE: the heal's re-enqueue targets an in-process queue, so in dev the running
# server's daemons won't pick the task up (the shared redpanda queue is carried
# forward). The DURABLE effect — recreating the processing_state row — is what this
# verifies, and it is exactly the orphan-healing the command exists for.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh
ROOT="$(cd .. && pwd)"

P=$(newid); C=$(newid)
rid=$(ingest "$P" "$C" "heal me later" | jq -r .record_id)
sleep 2

# Simulate the crash: the record is in the ledger, but its control row vanished.
pg "DELETE FROM processing_state WHERE timeline_record_id='$rid';" >/dev/null
gone=$(pg "SELECT count(*) FROM processing_state WHERE timeline_record_id='$rid';")
expect_eq "$gone" "0" "processing_state row removed (simulated crash)"

# Run the heal. --heal REQUIRES --participant (the ledger has no all-tenant scan).
echo "--- pensieve backfill --heal ---"
( cd "$ROOT" && PENSIEVE_POSTGRES_CONNSTR="$PGURL" \
    go run ./cmd/pensieve backfill -heal -participant "$P" ) || {
  echo "FAIL: backfill heal command errored"; exit 1; }

# The control row is back, reset to pending and ready for (re)enrichment.
back=$(pg "SELECT count(*) FROM processing_state WHERE timeline_record_id='$rid';")
expect_eq "$back" "1" "heal recreated the processing_state row"
es=$(pg "SELECT extraction_status FROM processing_state WHERE timeline_record_id='$rid';")
expect_eq "$es" "pending" "the healed record is pending enrichment again"

# The mandatory-participant guard: heal without -participant is a usage error.
echo "--- guard: heal without -participant must fail ---"
if ( cd "$ROOT" && PENSIEVE_POSTGRES_CONNSTR="$PGURL" \
      go run ./cmd/pensieve backfill -heal ) 2>/dev/null; then
  echo "FAIL: heal without -participant should error"
else
  echo "PASS: heal without -participant is rejected"
fi
