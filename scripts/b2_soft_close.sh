#!/usr/bin/env bash
# B2 — Soft-close watermark (Phase 2; Postgres-only, no marker).
# An idle open episode is closed by the sweeper. This writes NO episode_end marker
# (it is a bulk DB update), so it is invisible in replay and verified in the
# `episodes` table.
#
# PREREQ: a short idle timeout. Set PENSIEVE_EPISODE_IDLE_TIMEOUT=10s in
# configs/dev.env and restart `make dev` (see ./set_short_idle_timeout.sh).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

echo "NOTE: assumes PENSIEVE_EPISODE_IDLE_TIMEOUT=10s on the running server."

P=$(newid); C=$(newid)
ingest "$P" "$C" "lonely turn that will go idle" >/dev/null
echo "waiting for the idle sweeper (>= one tick of the idle timeout)..."
sleep 25

status=$(pg "SELECT status FROM episodes WHERE participant_id='$P' AND conversation_id='$C';")
expect_eq "$status" "closed" "idle episode was soft-closed in the episodes table"

# Confirm no episode_end marker leaked into the timeline (sweeper path writes none).
ends=$(curl -s "$BASE/v1/replay?participant_id=$P&conversation_id=$C" \
        | jq '[.[] | select(.record_type=="episode_end")] | length')
expect_eq "$ends" "0" "soft-close wrote no episode_end marker (expected)"
