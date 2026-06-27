#!/usr/bin/env bash
# E1 — Consolidation (Phase 5, `make local`). The consolidation daemon is an episode-lease
# summarizer: once an episode soft-closes (idle past the watermark), it writes an
# `episode_summary` + a `consolidated_memory_created` record into the timeline LEDGER-FIRST and
# a generation-keyed projection row. We observe it through the timeline (/v1/latest) and
# through the retrieval API (semantic_to_episode_replay surfaces the ACTIVE summary, §5.1a).
#
# PREREQ: a short idle timeout so the episode closes + consolidates in seconds. Launch local as:
#   PENSIEVE_EPISODE_IDLE_TIMEOUT=5s make local      # in one terminal
#   ./e1_consolidation.sh                            # in another
set -uo pipefail
export BASE="${BASE:-http://localhost:9002}"
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

count_type() {
  curl -s "$BASE/v1/latest?participant_id=$1&n=100" \
    | jq "[.[] | select(.record_type==\"$2\")] | length"
}

P=$(newid); C=$(newid)

# A small multi-turn episode with a clear decision (a pivotal turn).
ingest "$P" "$C" "Let us discuss the timeseries backbone for episodic memory." >/dev/null
sleep 0.5
ingest "$P" "$C" "We evaluated TimescaleDB and QuestDB as candidates." >/dev/null
sleep 0.5
ingest "$P" "$C" "We decided the timeline is the source of truth and TimescaleDB is the start." >/dev/null

echo "waiting for soft-close + consolidation (idle watermark + poll)..."
sleep 12

summaries=$(count_type "$P" episode_summary)
consolidated=$(count_type "$P" consolidated_memory_created)
expect_eq "$summaries" "1" "one episode_summary record appended to the timeline"
expect_eq "$consolidated" "1" "one consolidated_memory_created record appended to the timeline"

# The retrieval API replays the episode with the ACTIVE summary included (suppression §5.1a).
echo "--- semantic_to_episode_replay (record_type | snippet) ---"
replay=$(retrieve semantic_to_episode_replay "{\"participant_id\":\"$P\",\"query\":\"timeseries backbone decision\",\"k\":5,\"limit\":50}")
echo "$replay" | jq -r '.evidence[] | "\(.record_type) | \(.snippet // "")"' | head -20

has_summary=$(echo "$replay" | jq '[.evidence[] | select(.record_type=="episode_summary")] | length')
expect_eq "$has_summary" "1" "episode_replay surfaces exactly the active episode_summary"

echo "--- the consolidation summary narrative ---"
curl -s "$BASE/v1/latest?participant_id=$P&n=100" \
  | jq -r '.[] | select(.record_type=="episode_summary") | .content'
