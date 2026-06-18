#!/usr/bin/env bash
# A1 — Participant isolation (Phase 1, P1-8; hard security boundary).
# A participant must NEVER see another participant's records, even in a shared
# conversation id.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P1=$(newid); P2=$(newid); C=$(newid)
ingest "$P1" "$C" "p1 secret turn one"      >/dev/null
ingest "$P1" "$C" "p1 secret turn two"      >/dev/null
ingest "$P2" "$C" "p2 should be invisible"  >/dev/null
sleep 1

# P1's replay must contain ONLY p1 content, never p2's.
leak=$(curl -s "$BASE/v1/replay?participant_id=$P1&conversation_id=$C" \
        | jq '[.[] | select(.content // "" | test("p2"))] | length')
expect_eq "$leak" "0" "P1 replay leaks no P2 records"

# P1's latest (participant-scoped) must also be clean.
leak2=$(curl -s "$BASE/v1/latest?participant_id=$P1&n=50" \
        | jq '[.[] | select(.content // "" | test("p2"))] | length')
expect_eq "$leak2" "0" "P1 latest leaks no P2 records"

# Sanity: P2 can see its own record.
own=$(curl -s "$BASE/v1/latest?participant_id=$P2&n=50" \
        | jq '[.[] | select(.content // "" | test("p2"))] | length')
[ "$own" -ge 1 ] && echo "PASS: P2 sees its own record" || echo "FAIL: P2 cannot see its own record"
