#!/usr/bin/env bash
# D1 — Causal linking (Phase 4, `make local`). causald is the first-class
# "not a forward per-item" daemon: it relates a LATER record to an EARLIER one by
# looking back over a bounded window for explicit back-references and continuations,
# and writes a `causal_link_created` record into the timeline LEDGER-FIRST.
#
# Run against `make local` (REST on :9002). The causal store is in-memory in local
# mode, so we observe the effect through the timeline (/v1/latest) rather than SQL.
#
#   make local            # in one terminal
#   ./d1_causal_linking.sh # in another
set -uo pipefail
export BASE="${BASE:-http://localhost:9002}"
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

# count records of a given type in the participant's latest window
count_type() {
  curl -s "$BASE/v1/latest?participant_id=$1&n=50" \
    | jq "[.[] | select(.record_type==\"$2\")] | length"
}

P=$(newid); C=$(newid)

# An opening statement, then an explicit back-reference, then a continuation.
ingest "$P" "$C" "I think we should use TimescaleDB as the backbone." >/dev/null
sleep 0.5
ingest "$P" "$C" "As I said earlier, TimescaleDB is the right call." >/dev/null
sleep 0.5
ingest "$P" "$C" "As we were discussing, the plan is to ship Phase 4." >/dev/null

# causald links on consume (fast path) — no sweep needed.
sleep 3

links=$(count_type "$P" causal_link_created)
expect_eq "$links" "2" "two causal_link_created records (one back_reference + one continuation)"

# A pure statement with no explicit signal must NOT create a link.
P2=$(newid); C2=$(newid)
ingest "$P2" "$C2" "The weather is sunny today." >/dev/null
ingest "$P2" "$C2" "It might rain tomorrow." >/dev/null
sleep 3
noise=$(count_type "$P2" causal_link_created)
expect_eq "$noise" "0" "no causal link without an explicit reference (conservative §21.3)"

echo "--- timeline (record_type | content) ---"
curl -s "$BASE/v1/latest?participant_id=$P&n=50" \
  | jq -r '.[] | "\(.record_type) | \(.content // "")"' | head -20
