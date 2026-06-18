#!/usr/bin/env bash
# A2 — Idempotency, both directions (Phase 1).
# Same idempotency_key within the 1h window -> same anchor, no new row.
# A different key -> a new row.
#
# NOTE: the dedup is keyed on idempotency_key ALONE within a ~1h window (NOT scoped
# by participant/conversation — see implementation-plan §4). So keys must be unique
# per run, or a re-run within the hour dedups against the previous run's rows. We
# derive them from a fresh per-run nonce ($K) to stay unique across runs yet stable
# within this run.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid); K=$(newid)
a1=$(ingest "$P" "$C" "idempotent payload" "$K-A" | jq -r .record_id)
a2=$(ingest "$P" "$C" "idempotent payload" "$K-A" | jq -r .record_id)   # repeat
a3=$(ingest "$P" "$C" "idempotent payload" "$K-B" | jq -r .record_id)   # new key
sleep 1

expect_eq "$a1" "$a2" "repeat key returns the original anchor"
[ "$a1" != "$a3" ] && echo "PASS: different key -> different anchor" || echo "FAIL: different key reused anchor"

# Exactly two raw_turn rows (key-A once, key-B once).
rows=$(curl -s "$BASE/v1/replay?participant_id=$P&conversation_id=$C" \
        | jq '[.[] | select(.record_type=="raw_turn")] | length')
expect_eq "$rows" "2" "duplicate key wrote no extra row"
