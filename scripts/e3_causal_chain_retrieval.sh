#!/usr/bin/env bash
# E3 — causal_chain_replay over the retrieval API (Phase 5, `make local`). causald links a
# later record back to an earlier one (Phase 4); the Phase-5 primitive walks that chain
# backward from a seed Anchor, bounded by max_depth, and returns each hop NORMALIZED with its
# causal_role PRESENT, in time order. max_depth is MANDATORY — the unbounded call is rejected.
#
#   make local            # in one terminal
#   ./e3_causal_chain_retrieval.sh
set -uo pipefail
export BASE="${BASE:-http://localhost:9002}"
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
ingest "$P" "$C" "I think we should use TimescaleDB as the backbone." >/dev/null
sleep 0.5
a2=$(ingest "$P" "$C" "As I said earlier, TimescaleDB is the right call.")
echo "$a2" | jq -r '"seed record: \(.record_id) @ \(.ts_micros)"'
sleep 3   # causald links on consume (fast path)

RID=$(echo "$a2" | jq -r '.record_id'); TS=$(echo "$a2" | jq -r '.ts_micros')

echo "=== causal_chain_replay from the back-referencing turn (max_depth=5) ==="
chain=$(retrieve causal_chain_replay "{\"seed\":{\"record_id\":\"$RID\",\"ts_micros\":$TS},\"max_depth\":5,\"limit\":50}")
echo "$chain" | jq -r '.evidence[] | "  \(.record_type) | causal_role=\(.causal_role // "-") (\(.causal_role_absence)) | \(.snippet // "")"'

hops=$(echo "$chain" | jq '.evidence | length')
[ "$hops" -ge 1 ] && echo "PASS: chain returned $hops hop(s)" || echo "FAIL: chain empty (causald may not have linked yet)"
role=$(echo "$chain" | jq -r '[.evidence[] | select(.causal_role_absence=="present")] | length')
[ "$role" -ge 1 ] && echo "PASS: at least one hop carries a present causal_role" || echo "FAIL: no hop carried a causal_role"

echo "=== max_depth is mandatory (omitting it → 400) ==="
code=$(retrieve_code causal_chain_replay "{\"seed\":{\"record_id\":\"$RID\",\"ts_micros\":$TS},\"limit\":50}")
expect_eq "$code" "400" "causal_chain_replay without max_depth is rejected (bounded contract)"
