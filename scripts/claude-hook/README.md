# Feeding Claude Code into Pensieve (hook setup)

This wires [Claude Code](https://claude.com/claude-code) into Pensieve so that every
turn of your real Claude sessions is captured as a `raw_turn` on the timeline. It's a
live pressure test of Phases 1–2: ingestion, the timeline ledger, and — most
interestingly — automatic episode detection.

- [`pensieve-hook.sh`](./pensieve-hook.sh) — the hook script (handles both events).

---

## How the mapping works

| Pensieve concept | Comes from | Notes |
|---|---|---|
| `participant_id` | a **fixed UUID you choose** (`PENSIEVE_PARTICIPANT_ID`) | The human user. Stable across all sessions — it is Pensieve's hard tenant-isolation boundary. |
| `conversation_id` | Claude's `session_id` (in every hook payload) | Already a UUID; used directly. `/clear` starts a new session → new conversation. Resume/`/compact` keep the same session → same conversation. |
| **episode** | **detected by Pensieve**, not set here | `episoded` segments each conversation into episodes by conversation-start, temporal gap (default 30m idle), and explicit topic-switch phrases. |
| `turn_id` | minted by the server | — |
| `timestamp_start` | **server-stamped at receive time** | There is no client-timestamp field; this is why the hooks ingest in real time (see "Why real-time"). |

**A Claude session maps to a Pensieve _conversation_, not an episode.** There is no
client API to create an episode — episodes are derived, first-class structures that the
`episoded` daemon owns and (in Phase 5) retrospectively corrects. Forcing one
episode per session would bypass the boundary detector entirely, which is the very
thing this test is meant to exercise. A long, multi-topic Claude session is exactly the
input that makes `episoded` do interesting work.

There is **no "create conversation" step**: a conversation is emergent — it's simply the
set of records sharing a `conversation_id`. The first turn with a new `session_id`
brings the conversation into existence. So no `SessionStart` hook is needed for identity.

## Which hooks, and why two

| Hook | Captures | Source of the text |
|---|---|---|
| `UserPromptSubmit` | the user turn (`role=user`) | the `prompt` field in the payload |
| `Stop` | the assistant turn (`role=assistant`) | the last assistant message in `transcript_path` (the `Stop` payload has no response text) |

`Stop` fires only for the **main** agent, so subagent chatter (`SubagentStop`) is
deliberately excluded from your timeline. Tool-call and thinking blocks are skipped —
only assistant text is ingested.

### Why real-time (and not a batch dump on Stop)

Pensieve stamps `timestamp_start` at receive time. Ingesting each turn as it happens
preserves the real gaps between exchanges, so **temporal-gap episode detection actually
fires**. Batching a whole transcript at once would give every turn the same timestamp
and only explicit-marker / conversation-start boundaries would ever trigger.

---

## Setup

### 1. Prerequisites

`bash`, `jq`, `curl`, `shasum` — all preinstalled on macOS. Otherwise `brew install jq`.

### 2. Start Pensieve

Pick one:

- **Quick smoke (`make local`)** — zero dependencies, **in-memory, ephemeral** (all data
  lost on restart). REST on **`:9002`**.
  ```
  make local
  ```
- **Real pressure test (`make dev`)** — persistent (TimescaleDB + Postgres + pgvector),
  data survives restarts so memory accumulates across days. REST on **`:9202`**.
  ```
  make docker-compose && make migrate && make dev
  ```

### 3. Choose a participant UUID

Generate one once and reuse it forever (this is "you"):

```
uuidgen | tr 'A-Z' 'a-z'
# e.g. 7c9e6679-7425-40de-944b-e07fc1f90ae7
```

### 4. Configure the hooks

Add to your Claude Code settings — `~/.claude/settings.json` for all projects, or
`.claude/settings.json` in a repo to scope it. Point the command at the script's
absolute path and set the two env vars:

```json
{
  "env": {
    "PENSIEVE_PARTICIPANT_ID": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
    "PENSIEVE_BASE": "http://localhost:9002"
  },
  "hooks": {
    "UserPromptSubmit": [
      { "hooks": [ { "type": "command", "command": "/ABSOLUTE/PATH/TO/pensieve/scripts/claude-hook/pensieve-hook.sh" } ] }
    ],
    "Stop": [
      { "hooks": [ { "type": "command", "command": "/ABSOLUTE/PATH/TO/pensieve/scripts/claude-hook/pensieve-hook.sh" } ] }
    ]
  }
}
```

- Use `PENSIEVE_BASE=http://localhost:9202` if you started Pensieve with `make dev`.
- If you prefer not to set env in `settings.json`, export `PENSIEVE_PARTICIPANT_ID` /
  `PENSIEVE_BASE` in your shell profile instead — the script reads the environment.
- The script **always exits 0** and time-boxes its network call (2s), so a Pensieve
  that's down or slow will never block or break your Claude session. (Without
  `PENSIEVE_PARTICIPANT_ID` set, it does nothing.)
- Optional: set `PENSIEVE_HOOK_LOG=/tmp/pensieve-hook.log` to trace what the hook
  ingests — see [Troubleshooting](#troubleshooting).

### 5. (Optional) Shorten the episode idle timeout

The default temporal-gap boundary is 30 minutes. To see gap-based episodes without
waiting, start Pensieve with:

```
PENSIEVE_EPISODE_IDLE_TIMEOUT=2m make local   # or make dev
```

---

## Verify it's working

Start a Claude session and send a couple of prompts, then (substitute your participant
UUID and the matching port):

```bash
PID=7c9e6679-7425-40de-944b-e07fc1f90ae7
BASE=http://localhost:9002

# latest turns across all your conversations
curl -s "$BASE/v1/latest?participant_id=$PID&n=50" | jq

# replay one conversation (CID = the Claude session_id)
curl -s "$BASE/v1/replay?participant_id=$PID&conversation_id=$CID" | jq
```

You should see your `raw_turn` records, and — interleaved — `episode_start` /
`episode_end` markers that `episoded` inserts. Things to try that drive boundaries:

- **Conversation start** — the first turn of any session opens an episode.
- **Explicit topic switch** — say "let's switch topics" / "new topic" / "moving on";
  the next turn opens a fresh episode.
- **Temporal gap** — walk away longer than the idle timeout, come back; the resumed
  turn opens a new episode.
- **Conversation scoping** — episodes never cross conversations; a topic switch in one
  session doesn't affect another.

The existing manual-test scripts (`../b1_temporal_gap.sh`,
`../b5_conversation_scoped_episodes.sh`, …) are good reference assertions for the same
behaviours. Semantic projection and `processing_state` freshness aren't on the live API
yet (Phase 5), so those are inspected via Postgres — see
[`docs/manual-test-phase-1-2.md`](../../docs/manual-test-phase-1-2.md).

---

## Troubleshooting

### Turn on the debug log

The hook is deliberately silent (it never writes to stdout/stderr, so it can't
surface as a Claude hook error). To see what it's doing, point it at a log file:

```bash
export PENSIEVE_HOOK_LOG=/tmp/pensieve-hook.log
```

Do one exchange, then `cat /tmp/pensieve-hook.log`. Healthy output looks like:

```
18:55:40 Stop: ingest assistant len=1840 key=asst:ff65c199-...
```

- `len=0` or `Stop: no assistant message with text in transcript` → the assistant
  reply couldn't be extracted from the transcript (see below).
- No `Stop:` line at all → the Stop hook isn't invoking this script (check your
  settings; see "Two Stop hooks").

### The user turn saves but the assistant turn doesn't

Two causes, both handled by the script:

1. **Transcript flush race.** The `Stop` hook can fire *before* Claude Code finishes
   writing the turn to the transcript file, so an immediate read finds no assistant
   reply. The script polls for up to ~2s for the assistant message to appear before
   giving up.
2. **Tool-use-only last line.** The last assistant line is frequently a
   `tool_use`/thinking-only message with **no text block**. The script selects the
   *last assistant message that actually contains a text block* and joins its text
   blocks, rather than blindly taking the tail.

If the debug log still shows `len=0` / `no assistant message with text (after
wait)`, the assistant's final message genuinely had no text (e.g. the turn ended on
a tool call); the next text reply captures normally.

### "Stop hook error: Failed with non-blocking status code: No stderr output"

This was caused by the flush race above combined with `set -e`: on a fast turn the
transcript wasn't flushed yet, an internal command returned non-zero, and the
script exited non-zero with no stderr — exactly this message. It is fixed: the
script no longer uses `set -e` and always exits 0, and it waits for the transcript.

If you *still* see this error, it's coming from a **different** Stop hook — note that
the UI shows the count, e.g. "Ran 2 stop hooks". You likely have another Stop hook
registered, including ones contributed by **plugins** (for example the `warp`
plugin ships a Stop notification hook). Check both your settings and enabled
plugins:

```bash
grep -A20 '"Stop"' ~/.claude/settings.json .claude/settings.json 2>/dev/null
grep -rl '"Stop"' ~/.claude/plugins/cache 2>/dev/null   # plugin-contributed hooks
```

Those other hooks are independent of Pensieve; debug or disable them separately.

### `jq: command not found`

`jq` is required (`brew install jq`). Without it the hook does nothing (it can't
parse the payload) but still exits cleanly.

---

## Notes & limits

- **Idempotency.** User turns are keyed on `hash(session_id + prompt)`; assistant turns
  on the transcript message `uuid`. Pensieve de-dupes within a 1-hour window, so hook
  retries won't double-write. (An identical prompt repeated within the hour de-dupes by
  design.)
- **`make local` is ephemeral.** Restarting wipes everything. Use `make dev` to
  accumulate memory across sessions/days.
- **Text only.** Tool calls, tool results, and thinking blocks are not ingested.
- **No recall yet.** This captures turns; it does not feed memory back into Claude. A
  natural next step is a `SessionStart` hook that pulls prior context
  (`/v1/latest?participant_id=…`) and injects it — left out here on purpose to keep the
  capture path simple.
