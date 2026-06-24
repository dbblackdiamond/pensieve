#!/usr/bin/env bash
# C1 — Structured extraction: enrichd turns a raw turn into entities/claims/
# relations on the shared substrate (Phase 3). Each is timeline-anchored and
# confidence-scored. Extraction is the async tail, so it lands a moment after ingest.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
rid=$(ingest "$P" "$C" "I prefer Postgres over MySQL for the Pensieve ledger" | jq -r .record_id)
sleep 3      # let enrichd catch up

echo "--- extraction_status (expect done) ---"
es=$(pg "SELECT extraction_status FROM processing_state WHERE timeline_record_id='$rid';")
expect_eq "$es" "done" "extraction_status reaches done"

# The deterministic stub yields capitalised tokens as entities: Postgres, MySQL, Pensieve.
ents=$(pg "SELECT count(*) FROM extracted_entities WHERE timeline_record_id='$rid';")
expect_eq "$ents" "3" "three entities extracted"

# "I prefer ..." -> one user/prefer claim.
claims=$(pg "SELECT count(*) FROM extracted_claims WHERE timeline_record_id='$rid';")
expect_eq "$claims" "1" "one claim extracted"

# Co-occurrence edges between the 3 entities -> 2 relations.
rels=$(pg "SELECT count(*) FROM extracted_relations WHERE timeline_record_id='$rid';")
expect_eq "$rels" "2" "two relations extracted"

# Every row carries a confidence and the extractor model version.
echo "--- entities (name / confidence / model version) ---"
pg "SELECT name, confidence, model_version FROM extracted_entities WHERE timeline_record_id='$rid' ORDER BY name;"
echo "--- claim (subject / predicate / object) ---"
pg "SELECT subject, predicate, object FROM extracted_claims WHERE timeline_record_id='$rid';"
