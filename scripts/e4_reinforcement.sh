#!/usr/bin/env bash
# E4 — Retrieval reinforcement write API (Phase 5, `make local`). The external orchestrator
# reports which records it actually used; Pensieve bumps retrieval_reinforcement_count,
# DEDUP-WINDOWED so a retried evidence batch cannot inflate salience (§7/§13 M6).
#
# In `make local` the count lives in the in-memory MetadataStore (not observable via SQL), so
# this script verifies the API CONTRACT (status codes + dedup acceptance). The dev variant at
# the bottom shows the SQL count assertion when run against `make dev`.
#
#   make local            # in one terminal
#   ./e4_reinforcement.sh
set -uo pipefail
export BASE="${BASE:-http://localhost:9002}"
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
a=$(ingest "$P" "$C" "a record worth reinforcing")
RID=$(echo "$a" | jq -r '.record_id'); TS=$(echo "$a" | jq -r '.ts_micros')
anchors="[{\"record_id\":\"$RID\",\"ts_micros\":$TS}]"

code=$(reinforce_code "{\"anchors\":$anchors,\"signal\":\"cited_in_answer\",\"at_micros\":1}")
expect_eq "$code" "200" "first reinforcement signal accepted"

# A retry of the SAME (anchor, signal) within the dedup window is still accepted (idempotent),
# but does not double-count.
code=$(reinforce_code "{\"anchors\":$anchors,\"signal\":\"cited_in_answer\",\"at_micros\":2}")
expect_eq "$code" "200" "retried reinforcement within the dedup window is accepted (no inflation)"

# A missing signal is a client error.
code=$(reinforce_code "{\"anchors\":$anchors}")
expect_eq "$code" "400" "reinforcement without a signal is rejected"

# An empty anchor batch is a valid no-op.
code=$(reinforce_code "{\"anchors\":[],\"signal\":\"retrieved\"}")
expect_eq "$code" "200" "empty reinforcement batch is an accepted no-op"

cat <<'NOTE'

--- dev-only count assertion (run against `make dev`) ---
Against `make dev` (Postgres MetadataStore), the count is observable + the dedup is verifiable:
  pg "SELECT retrieval_reinforcement_count FROM processing_state WHERE timeline_record_id='<RID>';"
After the two same-signal bumps above it reads 1 (dedup), and a DIFFERENT signal bumps it to 2.
NOTE
