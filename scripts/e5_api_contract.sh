#!/usr/bin/env bash
# E5 — Retrieval API contract (Phase 5, `make local`). The primitives are bounded + cursored
# with TYPED field absence; the seam an external orchestrator budgets against. This verifies
# the contract guards: opaque cursors are per-strategy (cross-strategy rejected), malformed
# cursors are a client error, a bad belief mode is a client error, and every projected field
# carries an explicit absence reason (never a bare null).
#
#   make local            # in one terminal
#   ./e5_api_contract.sh
set -uo pipefail
export BASE="${BASE:-http://localhost:9002}"
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
ingest "$P" "$C" "one" >/dev/null
ingest "$P" "$C" "two" >/dev/null
ingest "$P" "$C" "three" >/dev/null
sleep 1

echo "=== malformed cursor → 400 ==="
code=$(retrieve_code timeline_window "{\"participant_id\":\"$P\",\"cursor\":\"!!!not-base64!!!\"}")
expect_eq "$code" "400" "a malformed cursor is rejected"

echo "=== cross-strategy cursor → 400 ==="
# Mint a real timeline_window cursor, then feed it to conversation_replay.
cur=$(retrieve timeline_window "{\"participant_id\":\"$P\",\"limit\":1}" | jq -r '.next_cursor')
code=$(retrieve_code conversation_replay "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"limit\":1,\"cursor\":\"$cur\"}")
expect_eq "$code" "400" "a timeline_window cursor is rejected by conversation_replay (opaque, per-strategy)"

echo "=== unknown belief mode → 400 ==="
code=$(retrieve_code belief_state_resolution "{\"participant_id\":\"$P\",\"subject\":\"x\",\"mode\":\"bogus\"}")
expect_eq "$code" "400" "an unknown belief mode is a client error (not a 500)"

echo "=== typed four-state absence on the wire ==="
ev=$(retrieve timeline_window "{\"participant_id\":\"$P\",\"limit\":1}" | jq '.evidence[0]')
# A plain timeline scan: every projected field is absent-not-applicable, and resolve_kind is set.
for field in semantic_score_absence episode_id_absence causal_role_absence belief_status_absence graph_relations_absence; do
  v=$(echo "$ev" | jq -r ".$field")
  expect_eq "$v" "absent-not-applicable" "timeline_window field $field is typed absent-not-applicable"
done
rk=$(echo "$ev" | jq -r '.resolve_kind')
expect_eq "$rk" "found" "resolve_kind is present on every evidence item"

echo "--- a normalized evidence item (shape) ---"
echo "$ev" | jq '{anchor, source, record_type, resolve_kind, semantic_score_absence, freshness}'
