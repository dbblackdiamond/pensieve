#!/usr/bin/env bash
# D2 — Belief promotion (Phase 4, `make local`). beliefd consumes the same fan-out
# stream as enrichd but GATES on extraction_status=done — it needs enrichd's claims —
# so a record consumed before extraction finished is re-DEFERRED and re-driven by a
# pending-sweep (not promoted against an empty claim set). Once claims exist, a
# first-person claim ("I prefer X", via the stub extractor) is promoted to an
# assertion, leaving an `assertion_created` record in the timeline.
#
# Run against `make local` (REST on :9002). Assertions live in the in-memory store in
# local mode, so we observe promotion through the timeline (/v1/latest).
set -uo pipefail
export BASE="${BASE:-http://localhost:9002}"
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

count_type() {
  curl -s "$BASE/v1/latest?participant_id=$1&n=50" \
    | jq "[.[] | select(.record_type==\"$2\")] | length"
}

# poll until count_type >= want or timeout; echoes the final count
wait_for_type() {
  local p="$1" rt="$2" want="$3" deadline=$((SECONDS + 20)) n=0
  while [ $SECONDS -lt $deadline ]; do
    n=$(count_type "$p" "$rt")
    [ "$n" -ge "$want" ] && break
    sleep 1
  done
  echo "$n"
}

P=$(newid); C=$(newid)

# A first-person statement the stub extractor recognises as a claim
# ("I prefer ..." -> user/prefer/dark roast coffee).
ingest "$P" "$C" "I prefer dark roast coffee." >/dev/null

# beliefd must wait for enrichd (the gate), then the sweep re-drives it.
got=$(wait_for_type "$P" assertion_created 1)
expect_eq "$got" "1" "claim promoted to an assertion (assertion_created in the timeline)"

echo "--- timeline (record_type | content) ---"
curl -s "$BASE/v1/latest?participant_id=$P&n=50" \
  | jq -r '.[] | "\(.record_type) | \(.content // "")"' | head -20
