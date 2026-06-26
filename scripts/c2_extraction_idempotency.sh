#!/usr/bin/env bash
# C2 — Extraction idempotency: exactly one job and one set of extracted rows per
# record, regardless of redelivery (Phase 3). The job is keyed on
# (record, type, model_version); a done job is skipped, and a re-run replaces its
# outputs by source_job_id rather than appending (replace-by-job).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
# Same idempotency_key twice -> same anchor (dedup at ingest) -> one record to enrich.
rid=$(ingest "$P" "$C" "I use Kafka and Redpanda" "dup-key-c2" | jq -r .record_id)
ingest "$P" "$C" "I use Kafka and Redpanda" "dup-key-c2" >/dev/null
sleep 3

jobs=$(pg "SELECT count(*) FROM enrichment_jobs WHERE timeline_record_id='$rid';")
expect_eq "$jobs" "1" "exactly one enrichment job per record"

st=$(pg "SELECT status FROM enrichment_jobs WHERE timeline_record_id='$rid';")
expect_eq "$st" "done" "the job is done (lease cleared)"

# Two capitalised entities (Kafka, Redpanda) — once, never duplicated.
ents=$(pg "SELECT count(*) FROM extracted_entities WHERE timeline_record_id='$rid';")
expect_eq "$ents" "2" "entities are not duplicated across (de-duplicated) ingests"

lease=$(pg "SELECT lease_expires_at IS NULL FROM enrichment_jobs WHERE timeline_record_id='$rid';")
expect_eq "$lease" "t" "a done job holds no lease"
