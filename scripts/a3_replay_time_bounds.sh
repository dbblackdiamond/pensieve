#!/usr/bin/env bash
# A3 — Replay time bounds are half-open [from, to) (Phase 1).
# `from` is inclusive, `to` is exclusive.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
ingest "$P" "$C" "bound turn 1" >/dev/null; sleep 1.1
ingest "$P" "$C" "bound turn 2" >/dev/null; sleep 1.1
ingest "$P" "$C" "bound turn 3" >/dev/null; sleep 1

# Pull the three raw-turn timestamps (RFC3339, microsecond precision), in order.
# (Portable jq indexing — avoids bash-4-only `mapfile`.)
J=$(curl -s "$BASE/v1/replay?participant_id=$P&conversation_id=$C")
T2=$(echo "$J" | jq -r '[.[] | select(.record_type=="raw_turn") | .timestamp_start][1]')
T3=$(echo "$J" | jq -r '[.[] | select(.record_type=="raw_turn") | .timestamp_start][2]')

# from = turn2 ts (inclusive), to = turn3 ts (exclusive) -> expect ONLY turn 2.
W=$(curl -s "$BASE/v1/replay?participant_id=$P&conversation_id=$C&from=$T2&to=$T3")
got=$(echo "$W" | jq '[.[] | select(.record_type=="raw_turn")] | length')
expect_eq "$got" "1" "half-open window [t2,t3) returns exactly turn 2"

content=$(echo "$W" | jq -r '[.[] | select(.record_type=="raw_turn")][0].content')
expect_eq "$content" "bound turn 2" "the included record is turn 2 (from inclusive, to exclusive)"
