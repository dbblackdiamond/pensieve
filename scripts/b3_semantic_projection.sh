#!/usr/bin/env bash
# B3 — Semantic projection: embedd writes one vector per raw turn (Phase 2).
# Vectors are pointers (Anchor + model version). Episode markers are NOT embedded.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); C=$(newid)
ingest "$P" "$C" "embed me one" >/dev/null
ingest "$P" "$C" "embed me two" >/dev/null
sleep 3      # let embedd catch up

vecs=$(pg "SELECT count(*) FROM semantic_vectors WHERE participant_id='$P';")
expect_eq "$vecs" "2" "one semantic vector per raw turn"

# Only raw_turn rows are projected (no episode_start/episode_end vectors).
nonturn=$(pg "SELECT count(*) FROM semantic_vectors WHERE participant_id='$P' AND record_type<>'raw_turn';")
expect_eq "$nonturn" "0" "episode markers are not embedded"

# Model version is stamped (targets stale vectors on re-embed).
echo "--- vectors (record / type / model version) ---"
pg "SELECT timeline_record_id, record_type, embedding_model_version FROM semantic_vectors WHERE participant_id='$P';"
