#!/usr/bin/env bash
# A5 — gRPC Window: participant-scoped, conversation-agnostic (Phase 1).
# REST has no `window`; this is gRPC-only. Window returns a participant's records
# in a time range ACROSS all conversations.
# Requires: grpcurl (gRPC reflection is enabled on the server).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" && source ./lib.sh

P=$(newid); CA=$(newid); CB=$(newid)
grpcurl -plaintext -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$CA\",\"role\":\"user\",\"content\":\"win A\"}" "$GRPC" pensieve.v1.Memory/Ingest
grpcurl -plaintext -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$CB\",\"role\":\"user\",\"content\":\"win B\"}" "$GRPC" pensieve.v1.Memory/Ingest
sleep 1

# Unbounded-ish window: epoch -> far future. Expect both conversations' turns.
got=$(grpcurl -plaintext -d "{\"participant_id\":\"$P\",\"from\":\"2000-01-01T00:00:00Z\",\"to\":\"2100-01-01T00:00:00Z\"}" \
        "$GRPC" pensieve.v1.Memory/Window \
      | jq -c '[.records[] | select(.recordType=="raw_turn") | .content] | sort')
expect_eq "$got" '["win A","win B"]' "Window returns both conversations (participant-scoped)"

# Handy: list the gRPC service surface anytime with
#   grpcurl -plaintext "$GRPC" list pensieve.v1.Memory
