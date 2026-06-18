# Manual Test Scripts — Phases 1 & 2 (`make dev`)

The runnable scripts that exercise Phase 1 (timeline backbone) and Phase 2
(episodes + semantic projection) live in [`../scripts/`](../scripts). This document
describes what each one does and how to run them; it intentionally holds **no inline
scripts** — the source of truth is the `scripts/` directory.

> **Scope.** The live REST/gRPC API only exposes ingest + replay/latest/window and
> the episode markers that show up in replay. Semantic projection, freshness
> (`processing_state`), and soft-close are **not** on the API yet (Phase 5), so those
> are verified by inspecting Postgres directly. The internal retrieval read paths
> (`semantic_to_timeline`, `semantic_to_episode`, read-your-writes freshness) are
> covered only by the test suite — see [§4](#4-internal-read-paths-test-suite-only).

Each script prints `PASS`/`FAIL` where it can self-check and uses fresh UUIDs per
run, so they are idempotent — re-run freely.

---

## 1. Prerequisites

- `make docker-compose && make migrate && make dev` running (see `docs/quickstart.md`).
- `curl`, `jq`, and (for A5) `grpcurl`: `brew install jq grpcurl`.
- Docker (the `pg()` helper shells into the `timescaledb` container, so no local
  `psql` is needed).

All scripts source [`scripts/lib.sh`](../scripts/lib.sh) for shared config and
helpers (`newid`, `ingest`, `pg`, `expect_eq`). Defaults match `configs/dev.env`
(REST `:9202`, gRPC `:9201`, Postgres on `:5432`). Override any of them via the
environment, e.g.:

```
BASE=http://localhost:8080 ./scripts/a1_participant_isolation.sh
```

Run a script directly:

```
./scripts/a1_participant_isolation.sh
```

---

## 2. Phase 1 — black-box over REST / gRPC

| Script | Verifies |
|--------|----------|
| `a1_participant_isolation.sh` | A participant never sees another's records, even in a shared `conversation_id` (P1-8, the hard security boundary). |
| `a2_idempotency.sh` | Same `idempotency_key` within the window → same anchor, no extra row; a different key → a new row. |
| `a3_replay_time_bounds.sh` | `replay` `from`/`to` is half-open `[from, to)` — `from` inclusive, `to` exclusive. |
| `a4_latest_scope.sh` | `latest` is participant-scoped (spans conversations) while `replay` is conversation-scoped; the `n` limit is honoured. |
| `a5_grpc_window.sh` | gRPC-only `Window` returns a participant's records across all conversations in a time range. **Needs `grpcurl`.** |
| `a6_input_validation.sh` | Bad input (non-UUID id, malformed `from`, missing `content`) returns a clean 4xx, never a 500 or hang. |

---

## 3. Phase 2 — episodes & semantic projection (DB inspection)

| Script | Verifies |
|--------|----------|
| `b1_temporal_gap.sh` | A gap > idle timeout opens a new episode with **no** topic-switch phrase (the gap rule fires on its own). **Short-timeout prereq below.** |
| `b2_soft_close.sh` | The idle sweeper soft-closes an open episode in the `episodes` table and writes **no** `episode_end` marker. **Short-timeout prereq below.** |
| `b3_semantic_projection.sh` | `embedd` writes exactly one vector per raw turn (Anchor + model version); episode markers are not embedded. |
| `b4_freshness.sh` | "Store first, enrich later": `processing_state` is `pending` right after ingest and flips to `done` once the daemons catch up. |
| `b5_conversation_scoped_episodes.sh` | A topic switch in one conversation does not affect another conversation's open episode. |

### Short idle-timeout prerequisite (B1, B2)

`b1`/`b2` are timing tests; with the default 30-minute idle timeout you'd wait
forever. Set a short one and restart the server:

```
./scripts/set_short_idle_timeout.sh        # writes PENSIEVE_EPISODE_IDLE_TIMEOUT=10s to configs/dev.env
# Ctrl-C the running `make dev`, then `make dev` again.
```

The helper prints a reminder to **revert to `30m`** before treating dev as a
realistic environment again. (Note `configs/dev.env` is already a tracked file —
don't commit the `10s` value.)

---

## 4. Internal read paths (test suite only)

Semantic/episode retrieval (`semantic_to_timeline`, `semantic_to_episode`,
read-your-writes freshness) lives in `internal/retrieval` and is not on the
gRPC/REST API until Phase 5. Exercise it via the suite:

```
make test              # contract suites + internal/retrieval read paths (mem adapters, fast)
make test-integration  # the same suites against real TimescaleDB, QuestDB, pgvector (Docker)
```

`make test-integration` is the most thorough Phase 1/2 backend check: it runs the
shared `timelinetest` / `metatest` / `episodetest` / `semantictest` contract suites
against the real engines, including the QuestDB swappability + partition-pruning
proof that gates any future ledger backend.

---

## 5. Cleanup

```
./scripts/cleanup.sh          # truncate data in place (keeps schema)
make docker-compose-down      # full teardown (re-run `make migrate` after next up)
```
