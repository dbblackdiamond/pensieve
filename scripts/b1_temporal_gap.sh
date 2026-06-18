#!/usr/bin/env bash
# B1 — Temporal-gap boundary, no marker phrase (Phase 2).
# A gap larger than the idle timeout opens a new episode WITHOUT any topic-switch
# phrase, proving the gap rule fires on its own.
#
# PREREQ: a short idle timeout. Set PENSIEVE_EPISODE_IDLE_TIMEOUT=10s in
# configs/dev.env and restart `make dev` (see ./set_short_idle_timeout.sh).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

echo "NOTE: assumes PENSIEVE_EPISODE_IDLE_TIMEOUT=10s on the running server."

P=$(newid); C=$(newid)
ingest "$P" "$C" "gap turn one with no markers" >/dev/null
sleep 13      # > 10s idle timeout
ingest "$P" "$C" "gap turn two with no markers" >/dev/null
sleep 2

starts=$(curl -s "$BASE/v1/replay?participant_id=$P&conversation_id=$C" \
          | jq '[.[] | select(.record_type=="episode_start")] | length')
expect_eq "$starts" "2" "temporal gap opened a second episode (no marker phrase)"

# (With a 10s timeout the background sweeper may also soft-close the first episode
#  before turn two arrives; either path yields a second episode_start.)
