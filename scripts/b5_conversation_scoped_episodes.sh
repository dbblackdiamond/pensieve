#!/usr/bin/env bash
# B5 — Episodes are conversation-scoped (Phase 2).
# A topic-switch in conversation A must not touch conversation B's open episode.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); CA=$(newid); CB=$(newid)
ingest "$P" "$CA" "conv A: about hypertables" >/dev/null
ingest "$P" "$CB" "conv B: about pasta" >/dev/null
ingest "$P" "$CA" "let's switch topics to vacation planning" >/dev/null   # boundary in A only
sleep 2

epA=$(pg "SELECT count(*) FROM episodes WHERE participant_id='$P' AND conversation_id='$CA';")
epB=$(pg "SELECT count(*) FROM episodes WHERE participant_id='$P' AND conversation_id='$CB';")
expect_eq "$epA" "2" "conversation A split into two episodes"
expect_eq "$epB" "1" "conversation B episode is untouched by A's topic switch"
