#!/usr/bin/env bash
# A6 — Input validation / error paths (Phase 1).
# Bad input should return a clean 4xx, never a 500 or a hang.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)

# non-UUID participant_id
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/v1/ingest" \
  -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"not-a-uuid\",\"conversation_id\":\"$C\",\"role\":\"user\",\"content\":\"x\"}")
{ [ "$code" -ge 400 ] && [ "$code" -lt 500 ]; } && echo "PASS: non-UUID id -> $code" || echo "FAIL: non-UUID id -> $code"

# malformed RFC3339 in replay bounds
code=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/v1/replay?participant_id=$P&conversation_id=$C&from=nonsense")
{ [ "$code" -ge 400 ] && [ "$code" -lt 500 ]; } && echo "PASS: bad from= -> $code" || echo "FAIL: bad from= -> $code"

# missing content
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/v1/ingest" \
  -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\"}")
{ [ "$code" -ge 400 ] && [ "$code" -lt 500 ]; } && echo "PASS: missing content -> $code" || echo "FAIL: missing content -> $code"
