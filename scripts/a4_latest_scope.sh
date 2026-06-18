#!/usr/bin/env bash
# A4 — Latest-N limit + scope difference vs replay (Phase 1).
# `latest` is participant-scoped (spans conversations); `replay` is
# conversation-scoped.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); CA=$(newid); CB=$(newid)
ingest "$P" "$CA" "conv A turn" >/dev/null
ingest "$P" "$CB" "conv B turn" >/dev/null
sleep 1

# latest spans both conversations for the participant.
both=$(curl -s "$BASE/v1/latest?participant_id=$P&n=50" \
        | jq '[.[] | select(.record_type=="raw_turn")] | length')
expect_eq "$both" "2" "latest spans both conversations (participant-scoped)"

# replay is scoped to one conversation.
justA=$(curl -s "$BASE/v1/replay?participant_id=$P&conversation_id=$CA" \
        | jq '[.[] | select(.record_type=="raw_turn")] | length')
expect_eq "$justA" "1" "replay is conversation-scoped"

# n limit is honoured (newest-first).
ingest "$P" "$CA" "extra 1" >/dev/null; ingest "$P" "$CA" "extra 2" >/dev/null; sleep 1
n2=$(curl -s "$BASE/v1/latest?participant_id=$P&n=2" | jq 'length')
expect_eq "$n2" "2" "latest honours n=2"
