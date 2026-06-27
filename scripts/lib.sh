#!/usr/bin/env bash
# Shared environment + helpers for the Pensieve Phase 1/2 manual-test scripts.
# This file is SOURCED by every other script here; it is not meant to be run.
#
# Override any value by exporting it before invoking a script, e.g.:
#   BASE=http://localhost:8080 ./a1_participant_isolation.sh

: "${BASE:=http://localhost:9202}"         # PENSIEVE_HTTP_ADDR (REST)
: "${GRPC:=localhost:9201}"                # PENSIEVE_GRPC_ADDR
: "${PGURL:=postgres://postgres:postgres@localhost:5432/pensieve?sslmode=disable}"
: "${PG_CONTAINER:=tests-timescaledb-1}"   # docker container running the dev Postgres
export BASE GRPC PGURL PG_CONTAINER

# lowercase UUID, so generated ids string-match the (lowercased) replay output
newid() { uuidgen | tr 'A-Z' 'a-z'; }

# ingest a turn; echoes the JSON {record_id, ts_micros}
# usage: ingest <participant> <conversation> <content> [idempotency_key]
ingest() {
  local p="$1" c="$2" content="$3" key="${4:-}"
  local body="{\"participant_id\":\"$p\",\"conversation_id\":\"$c\",\"role\":\"user\",\"content\":\"$content\""
  [ -n "$key" ] && body="$body,\"idempotency_key\":\"$key\""
  body="$body}"
  curl -s -X POST "$BASE/v1/ingest" -H 'Content-Type: application/json' -d "$body"
}

# run SQL against the dev Postgres (works with no local psql installed)
pg() { docker exec -i "$PG_CONTAINER" psql -U postgres -d pensieve -At -c "$1"; }

# POST a Phase-5 retrieval primitive; echoes the EvidencePage JSON.
# usage: retrieve <strategy> <json-body>   e.g. retrieve timeline_window '{"participant_id":"...","limit":10}'
retrieve() { curl -s -X POST "$BASE/v1/retrieve/$1" -H 'Content-Type: application/json' -d "$2"; }

# same, but echoes only the HTTP status code (for the bounds/validation checks).
retrieve_code() { curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/v1/retrieve/$1" -H 'Content-Type: application/json' -d "$2"; }

# POST a reinforcement signal; echoes the HTTP status code.
# usage: reinforce_code <json-body>
reinforce_code() { curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/v1/reinforcement" -H 'Content-Type: application/json' -d "$1"; }

# assert equality; prints PASS / FAIL
expect_eq() {
  if [ "$1" = "$2" ]; then echo "PASS: $3"; else echo "FAIL: $3 (got '$1', want '$2')"; fi
}
