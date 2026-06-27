#!/usr/bin/env bash
# E2 — Retrieval-primitive API (Phase 5, `make local`). Each §17.7 strategy is a discrete,
# bounded + cursored REST endpoint returning NORMALIZED timeline-anchored evidence with
# four-state TYPED field absence on the wire (present / absent-not-applicable / absent-pending
# / absent-tombstoned). This exercises the scan + semantic primitives an external Query
# Orchestrator composes.
#
#   make local            # in one terminal
#   ./e2_retrieval_primitives.sh
set -uo pipefail
export BASE="${BASE:-http://localhost:9002}"
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
ingest "$P" "$C" "The timeseries database is the backbone of episodic memory." >/dev/null
ingest "$P" "$C" "Semantic search is a pointer into the timeline, not the memory itself." >/dev/null
ingest "$P" "$C" "Episodes are the unit of consolidation." >/dev/null
sleep 3   # let embedd/episoded catch up so semantic + episode projections exist

echo "=== timeline_window (plain scan; projected fields are absent-not-applicable) ==="
win=$(retrieve timeline_window "{\"participant_id\":\"$P\",\"limit\":10}")
n=$(echo "$win" | jq '.evidence | length')
[ "$n" -ge 3 ] && echo "PASS: timeline_window returned $n records" || echo "FAIL: timeline_window returned $n (<3)"
echo "$win" | jq -r '.evidence[0] | "  first: source=\(.source) resolve_kind=\(.resolve_kind) causal_role_absence=\(.causal_role_absence) semantic_score_absence=\(.semantic_score_absence)"'

echo "=== conversation_replay (ordered, conversation-scoped) ==="
rep=$(retrieve conversation_replay "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"limit\":10}")
echo "$rep" | jq -r '.evidence[] | "  \(.record_type) | \(.snippet // "")"' | head -10

echo "=== semantic_to_timeline (semantic_score present, episode_id n/a) ==="
sem=$(retrieve semantic_to_timeline "{\"participant_id\":\"$P\",\"query\":\"backbone of episodic memory\",\"k\":3}")
top=$(echo "$sem" | jq -r '.evidence[0] | "  top: score_present=\(.semantic_score_absence) snippet=\(.snippet)"')
echo "$top"
present=$(echo "$sem" | jq -r '.evidence[0].semantic_score_absence')
expect_eq "$present" "present" "semantic_to_timeline marks semantic_score PRESENT on the wire"

echo "=== semantic_to_episode_replay (replays the matched episode) ==="
retrieve semantic_to_episode_replay "{\"participant_id\":\"$P\",\"query\":\"episodes consolidation\",\"k\":3,\"limit\":20}" \
  | jq -r '.evidence[] | "  \(.record_type) | \(.snippet // "")"' | head -10

echo "=== keyset cursor (page size 2 → no dup/skip) ==="
pg1=$(retrieve timeline_window "{\"participant_id\":\"$P\",\"limit\":2}")
cur=$(echo "$pg1" | jq -r '.next_cursor')
[ -n "$cur" ] && [ "$cur" != "null" ] && echo "PASS: page 1 returned a next_cursor" || echo "FAIL: no next_cursor on a truncated page"
pg2=$(retrieve timeline_window "{\"participant_id\":\"$P\",\"limit\":2,\"cursor\":\"$cur\"}")
echo "  page 2 first record: $(echo "$pg2" | jq -r '.evidence[0].snippet // "(none)"')"
