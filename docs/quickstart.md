# Pensieve Quickstart

Pensieve is a **timeseries-native episodic memory system**. The timeline ledger is
the source of truth; semantic search and episodes are *projections* that point back
into it. This guide covers everything available through **Phases 0–2** (the
minimum-viable system): ingest a conversation, replay it, and let the async daemons
detect episodes and embed turns.

> Scope as of Phase 2: ingest + replay/latest over gRPC/REST, plus the `episoded`
> and `embedd` enrichment daemons running in-process. Semantic/episode **retrieval
> read paths exist in code** (`internal/retrieval`) and are unit-tested, but are not
> yet exposed over the API — that lands with the bounded/cursored primitive API in
> Phase 5. Causality, graph, and belief state are Phases 3–4.

---

## 1. Prerequisites

- **Go 1.25.x** (`go version`).
- **Docker** — only for `make dev` and the engine-backed integration tests. `make
  local` needs nothing else.
- `curl` (or any HTTP client) to exercise the REST API. Optional: `protoc` +
  `protoc-gen-go[-grpc]` if you want to regenerate protos (`make proto`).

Clone and fetch deps:

```bash
git clone <repo-url> pensieve && cd pensieve
make dep        # go mod download + tidy
```

---

## 2. How to run Pensieve

Pensieve offers the choice of running the **same pipeline** in 2 separate modes: **local** and **dev**.
Each mode uses its own set of backends and queues. 
Both start: gRPC on **`:9001`**, REST + health on **`:9002`**, and the `episoded` +
`embedd` daemons in-process.

| Mode | Command | Ledger | Metadata / Episodes | Semantic | Queue | External deps |
|------|---------|--------|---------------------|----------|-------|---------------|
| **local** | `make local` | in-memory | in-memory | in-memory | in-memory | **none** |
| **dev** | `make dev` | TimescaleDB | Postgres | pgvector | in-memory* | Docker stack |

\*The Redpanda queue adapter is a Phase-2 carry-forward; today both run modes use the
in-memory consumer-group queue, so a single process runs the full pipeline.

The REST/gRPC API is identical in both modes — only the backends differ. The
[Examples](#3-examples) below work unchanged against either.

### 2.1 Run locally (zero dependencies)

```bash
make local
```

The gRPC and REST servers come up with no external services. Stop the server any time
with `Ctrl-C` (it shuts down gracefully).

### 2.2 Run against the dev stack

`make dev` uses real infrastructure. Three steps:

```bash
# 1. Bring up the external dependencies (TimescaleDB+pgvector, QuestDB).
make docker-compose          # docker compose up -d; waits for health

# 2. Apply the Postgres migrations (creates processing_state, episodes,
#    semantic_vectors, ...). REQUIRED before the first dev run.
make migrate                 # = pensieve migrate up

# 3. Start Pensieve against the stack.
make dev
```

`make dev` reads `configs/dev.env` (TimescaleDB ledger, Postgres episodes/metadata,
pgvector semantic projection, co-located in one Postgres instance for the MVP).

Tear down: `make docker-compose-down`. Roll back migrations: `make migrate-down`.

> The `migrate` command applies only the Postgres `MetadataStore` schema set
> (`migrations/NNN_*.sql`). The swappable ledger's engine-specific DDL (hypertable /
> QuestDB symbols) is bootstrapped by each ledger adapter at startup, not by
> `migrate`.

### 2.3 Health check

Both run modes expose the same health endpoints on the REST port (`:9002`). Once
Pensieve is up — in **either** mode — confirm it's serving:

```bash
curl -s -w '\n%{http_code}\n' http://localhost:9002/healthz   # -> {"status":"ok"} / 200
```

`/readyz` is also available and returns the same response.

---

## 3. Examples

With Pensieve running (local or dev), use the REST API on `:9002`. `participant_id`
and `conversation_id` must be UUIDs; `idempotency_key` is optional but recommended (a
repeat within the dedup window returns the original record instead of writing a
duplicate).

### 3.1 Ingest a short conversation

```bash
P=$(uuidgen); C=$(uuidgen)

# Turn 1
curl -s -X POST http://localhost:9002/v1/ingest -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",
       \"content\":\"let's discuss timeseries databases and hypertables\",
       \"idempotency_key\":\"t1\"}"
# -> {"record_id":"...","ts_micros":1781743128231420}

# Turn 2 (same topic)
curl -s -X POST http://localhost:9002/v1/ingest -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",
       \"content\":\"more on hypertables and chunk pruning\",\"idempotency_key\":\"t2\"}"

# Turn 3 (explicit topic switch -> new episode)
curl -s -X POST http://localhost:9002/v1/ingest -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",
       \"content\":\"ok, let's switch topics to vacation planning in italy\",
       \"idempotency_key\":\"t3\"}"
```

The response to each ingest is the record's **Anchor** — `{record_id, ts_micros}` —
the universal pointer into the timeline.

### 3.2 Replay the conversation

```bash
# Conversation replay (ordered by time):
curl -s "http://localhost:9002/v1/replay?participant_id=$P&conversation_id=$C" | jq .

# Latest N records for a participant (newest first):
curl -s "http://localhost:9002/v1/latest?participant_id=$P&n=10" | jq .
```

You'll see your `raw_turn` records **plus `episode_start` / `episode_end`** records:
those are written asynchronously by the `episoded` daemon as it detects boundaries
(the explicit "let's switch topics" marker in turn 3 starts a second episode). This
is the "store first, enrich later" model in action — ingest is synchronous; episode
detection and embedding happen in the background a moment later.

`replay` accepts optional `from` / `to` RFC3339 bounds (half-open `[from, to)`);
omitting them means unbounded.

### 3.3 What the daemons did

- **`episoded`** grouped the turns into episodes (rules-first: conversation start,
  a >30-min temporal gap, or an explicit topic-switch phrase). Episode membership is
  *derived* by time range — there is no `episode_id` stamped on raw turns.
- **`embedd`** produced a vector for each turn (a deterministic stub embedder in
  local mode) and recorded it as a pointer back to the turn's Anchor.

Both update each record's `processing_state`, so a reader can tell whether a turn has
been embedded / assigned to an episode yet (projection *freshness*).

---

## 4. Run the tests

```bash
make test              # unit tests, zero external deps (fast)
make test-integration  # engine-backed adapter tests (needs Docker; testcontainers)
make vet               # go vet
```

`make test` exercises the full pipeline against in-memory adapters, including the
shared contract suites (`timelinetest`, `metatest`, `episodetest`, `semantictest`)
that every backend must pass. `make test-integration` spins up TimescaleDB, QuestDB,
and pgvector containers to run those same suites against the real engines.

---

## 5. Configuration

All config is `PENSIEVE_`-prefixed, read from the environment. The makefile
auto-includes `.env`; `--config <file>` loads a KEY=VALUE file (explicit env still
wins). Copy `.env.example` to `.env` to override locally.

| Variable | Default | Purpose |
|----------|---------|---------|
| `PENSIEVE_GRPC_ADDR` | `:9001` | gRPC listen address |
| `PENSIEVE_HTTP_ADDR` | `:9002` | REST + health listen address |
| `PENSIEVE_LOG_LEVEL` | `info` | `debug` \| `info` \| `warn` \| `error` |
| `PENSIEVE_POSTGRES_CONNSTR` | — | Postgres/TimescaleDB DSN (required for `dev` + `migrate`) |
| `PENSIEVE_QUESTDB_CONNSTR` | — | QuestDB PG-wire DSN (scale-target ledger) |
| `PENSIEVE_EMBEDDING_DIM` | `384` | Stub embedder vector dimension |
| `PENSIEVE_EPISODE_IDLE_TIMEOUT` | `30m` | Gap that starts a new episode / makes an open episode soft-closable |

---

## 6. API reference (Phase 2)

**REST (`:9002`)** — JSON over HTTP:

| Method & path | Body / query | Returns |
|---------------|--------------|---------|
| `POST /v1/ingest` | `{participant_id, conversation_id, role, content, idempotency_key?, priority?}` | `{record_id, ts_micros}` (the Anchor) |
| `GET /v1/replay` | `?participant_id&conversation_id&from?&to?` (RFC3339) | ordered `[]record` |
| `GET /v1/latest` | `?participant_id&n?` (default 10) | newest-first `[]record` |
| `GET /healthz`, `GET /readyz` | — | `{"status":"ok"}` |

A `record` is `{anchor, participant_id, conversation_id, turn_id, record_type, role,
content, summary, timestamp_start}`.

**gRPC (`:9001`)** — service `pensieve.v1.Memory` (`proto/pensieve/v1/pensieve.proto`):
`Ingest`, `Replay`, `Latest`, and additionally `Window` (participant-scoped time
window without the conversation filter).

> Not yet over the API (by design): semantic search, episode replay, and
> read-your-writes freshness. They exist and are tested in `internal/retrieval`;
> Phase 5 formalizes them behind a bounded/cursored retrieval-primitive API.

---

## 7. Key concepts (so the output makes sense)

- **Timeline is the source of truth.** Every write is an append-only `timeline_record`.
- **Anchor** = `{record_id, ts_micros}` — the only way anything points at a record.
  It is composite (id + time) so it resolves cheaply on any time-partitioned backend.
- **Episodes are derived & provisional.** `episoded` assigns coherent spans by time
  range against a correctable `episodes` table; raw turns carry no `episode_id`.
  Boundaries can be corrected later (Phase 5) with no downstream rewrite.
- **Semantic store is a pointer system.** Vectors carry the Anchor back into the
  timeline; they never become canonical memory.
- **Store first, enrich later.** Ingest is synchronous and durable; episode detection
  and embedding are async. A just-ingested record is fully readable immediately;
  its projected fields are simply marked "not yet computed" until the daemons catch up.

---

## 8. Troubleshooting

- **`PENSIEVE_POSTGRES_CONNSTR is required`** (dev/migrate): set it (e.g. via
  `configs/dev.env`) before `make dev` / `make migrate`.
- **First `make dev` ingest fails on `processing_state`**: run `make migrate` first.
- **`extension "vector" is not available`** in a custom Postgres: use an image with
  pgvector (the bundled `tests/docker-compose.yaml` uses `timescaledb-ha:pg16`, which
  includes it).
- **Port already in use**: override `PENSIEVE_GRPC_ADDR` / `PENSIEVE_HTTP_ADDR`.
- **`make local` shows `episode_start` records in replay**: expected — those are the
  episode boundary markers the `episoded` daemon writes into the timeline.

---

## 9. Where to go next

- Architecture & domain: `docs/Pensieve design v2.md`.
- Build plan & phase status: `docs/specs/2026-06-16-implementation-plan.md`.
- Frozen identity/portability decisions: `docs/specs/2026-06-16-anchor-freshness-contract.md`.
- Phase 2 design (episodes & semantic): `docs/specs/2026-06-17-phase-2-episodes-semantic.md`.
- Run `make help` for all targets.
