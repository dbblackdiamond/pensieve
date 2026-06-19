#!/usr/bin/env bash
#
# pensieve-hook.sh — feed Claude Code turns into Pensieve as raw_turn records.
#
# Wired to two Claude Code hooks (see scripts/claude-hook/README.md):
#   UserPromptSubmit -> ingests the user's prompt        (role=user)
#   Stop             -> ingests the assistant's reply     (role=assistant)
#
# Identity mapping (see docs/specs/2026-06-16-implementation-plan.md):
#   participant_id = the human user      -> fixed UUID in PENSIEVE_PARTICIPANT_ID
#   conversation_id = the Claude session -> session_id from the hook payload
#   episodes        = detected by Pensieve's episoded daemon (NOT set here)
#
# Claude Code delivers the hook event as JSON on stdin. This script never fails
# the turn: every network call is time-boxed and errors are swallowed, and it
# always exits 0. A Pensieve that is down or slow must not break your session.
#
# Requires: bash, jq, curl, shasum (all preinstalled on macOS).

# NOTE: deliberately NO `set -e`. A Stop/UserPromptSubmit hook must never exit
# non-zero on a parsing hiccup or a down Pensieve — that surfaces in Claude as a
# hook error. Every fallible step below is guarded and the script always exits 0.
set -uo pipefail

# Optional debug log: export PENSIEVE_HOOK_LOG=/tmp/pensieve-hook.log to trace.
dbg() { [ -n "${PENSIEVE_HOOK_LOG:-}" ] && printf '%s %s\n' "$(date +%H:%M:%S)" "$*" >>"$PENSIEVE_HOOK_LOG" || true; }

# REST base URL. Defaults to `make local` (:9002). For `make dev` use :9202.
BASE="${PENSIEVE_BASE:-http://localhost:9202}"

# The human behind the keyboard. MUST be a UUID and stable across sessions —
# it is Pensieve's hard tenant-isolation boundary. Generate once with `uuidgen`.
PARTICIPANT="${PENSIEVE_PARTICIPANT_ID:-}"
if [ -z "$PARTICIPANT" ]; then
  # No participant configured -> do nothing rather than guess. Exit clean.
  exit 0
fi

payload="$(cat)"
event="$(jq -r '.hook_event_name // empty' <<<"$payload")"
session="$(jq -r '.session_id // empty' <<<"$payload")"
transcript="$(jq -r '.transcript_path // empty' <<<"$payload")"

[ -z "$session" ] && exit 0

# ingest <role> <content> <idempotency_key>
ingest() {
  local role="$1" content="$2" key="$3"
  [ -z "$content" ] && return 0
  jq -n \
    --arg p "$PARTICIPANT" --arg c "$session" \
    --arg r "$role" --arg t "$content" --arg k "$key" \
    '{participant_id:$p, conversation_id:$c, role:$r, content:$t, idempotency_key:$k}' \
  | curl -sS --max-time 2 -X POST "$BASE/v1/ingest" \
         -H 'Content-Type: application/json' -d @- >/dev/null 2>&1 || true
}

case "$event" in
  UserPromptSubmit)
    prompt="$(jq -r '.prompt // empty' <<<"$payload")"
    # No stable message id at submit time -> derive a deterministic key from the
    # session + prompt text. An identical prompt repeated within Pensieve's 1h
    # dedup window simply de-duplicates, which is the desired behaviour.
    key="user:$(printf '%s' "$session:$prompt" | shasum -a 256 | cut -c1-32)"
    ingest user "$prompt" "$key"
    ;;

  Stop)
    # The Stop payload carries no response text, so read it from the transcript.
    if [ -z "$transcript" ] || [ ! -f "$transcript" ]; then
      dbg "Stop: no transcript ($transcript)"; exit 0
    fi
    # The Stop hook can fire BEFORE Claude Code finishes flushing the turn to the
    # transcript file, so poll briefly (up to ~2s) for the assistant reply to
    # appear rather than reading once and missing it.
    # Also: the LAST assistant line is frequently a tool_use/thinking-only message
    # with NO text block, so don't just take the tail — select the last assistant
    # message that actually carries a text block, then join its text blocks.
    # (jq -s slurps the whole JSONL into one array.)
    last=""
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      last="$(jq -c -s '
        [ .[]
          | select(.type? == "assistant")
          | select((.message.content // []) | type == "array")
          | select((.message.content) | any(.type? == "text"))
        ] | last // empty
      ' "$transcript" 2>/dev/null || true)"
      [ -n "$last" ] && [ "$last" != "null" ] && break
      sleep 0.2
    done
    if [ -z "$last" ] || [ "$last" = "null" ]; then
      dbg "Stop: no assistant message with text in transcript (after wait)"; exit 0
    fi
    text="$(jq -r '[.message.content[]? | select(.type? == "text") | .text] | join("\n")' <<<"$last" 2>/dev/null || true)"
    key="asst:$(jq -r '.uuid // empty' <<<"$last" 2>/dev/null || true)"
    if [ -z "$key" ] || [ "$key" = "asst:" ]; then
      key="asst:$(printf '%s' "$session:$text" | shasum -a 256 | cut -c1-32)"
    fi
    dbg "Stop: ingest assistant len=${#text} key=$key"
    ingest assistant "$text" "$key"
    ;;
esac

exit 0
