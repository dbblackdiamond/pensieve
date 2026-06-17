# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Current State

This is a **greenfield repository**. The only substantive content is the architecture spec at `docs/Pensieve design v2.md`. There is **no Go code, `go.mod`, or migrations yet.**

Two sources govern all implementation work:
1. **`docs/Pensieve design v2.md`** — *what* to build (the domain: a timeseries-native episodic memory system). Read it in full; it contains the canonical schemas, table names, and invariants.
2. **The blueprint in Part 2 below** — *how* to build it: project structure, package layout, interface-driven design, local/dev mode duality, migration system, config conventions, and engineering workflow. When in doubt about layout, naming, or tooling, **follow that blueprint.**

When asked to "build"/"run"/"test" there is nothing to invoke yet — the first task is scaffolding (`go mod init github.com/dbblackdiamond/pensieve`, a `makefile`, `cmd/pensieve/pensieve.go`, `internal/cli`) following the blueprint described below.

---

## Part 1 — The Domain: What Pensieve Is

Pensieve is a **timeseries-native episodic memory system**. The defining architectural commitment, which every implementation decision must respect:

> Memory is a timeline you traverse. Semantic search, graph traversal, and consolidation are secondary projections over that timeline — they point back into it, they do not own memory.

Concretely:
- The **timeseries DB is the source of truth** (the append-only `timeline_records` ledger), not a derived index. Do not demote it into "a table with a timestamp column."
- The **vector store and graph store are projections**. They return *pointers* (`timeline_record_id`, `episode_id`, `claim_id`, time ranges) back into the timeline; they never serve as the canonical memory.
- `timeline_record_id` is the universal linking identifier across all three stores.
- **Episodes** (coherent spans of discourse) and **causal links** are first-class structures, not generic graph enrichment. Episodes are the unit of consolidation; causal links carry their own retrieval pipeline and priority.
- **Store first, decide salience later.** Avoid heavy write-time importance scoring. Ingestion is cheap append-only; long-term salience comes from consolidation, retrieval reinforcement, and causal participation.

### The four stores (design §7–§14)

| Store | Role | Key tables |
|-------|------|-----|
| **Timeseries (TimescaleDB)** | Primary substrate / append-only ledger | `timeline_records` (hypertable on `timestamp_start`), `episodes`, `assertions`, `causal_links`, `processing_state` |
| **Semantic (pgvector or Qdrant)** | Meaning-based pointers into the timeline | vector records carrying `timeline_record_id` + embedding |
| **Graph (Postgres tables or Neo4j)** | Relationship edges anchored to timeline records | nodes/edges all carry temporal anchors |
| **Processing state** | Operational control plane for async enrichment | `processing_state` — per-record status of each enrichment step |

### Cross-cutting invariants to preserve in code
- Every graph node/edge and assertion must carry temporal anchors back to the timeline. A detached graph node is a bug.
- Enrichment (causal linking, entity/claim/relation extraction, graph sync, revision tracking) shares one **enrichment substrate** (§13: `enrichment_jobs`, `extracted_entities`, `extracted_claims`, `extracted_relations`, `causal_links`, `assertion_revisions`, `graph_sync_events`). Do not build these as independent pipelines with incompatible schemas.
- `causal_links` direction convention: `source_record_id` = the *later* record creating the link; `target_record_id` = the *earlier* record referenced/continued/revised/depended-on.
- Assertions support three belief modes — historical, current, evolution. Supersession is tracked via `status` + `superseded_by_claim_id`, never by deleting rows.
- Raw turns are archived/compressed, never deleted, unless there is an explicit forgetting requirement.
- The **Query Orchestrator** owns the retrieval loop (plan → resolve pointers to timeline anchors → retrieve ordered evidence → expand via episodes/causal links → resolve belief state → check sufficiency → iterate). All retrieval paths normalize to timeline-anchored evidence; the answer-generation LLM never performs hidden retrieval.

---

## Part 2 — The Blueprint: Project Structure

Pensieve is built as a staged pipeline. The conventions below are the load-bearing ones.

### Implicit hexagonal architecture (ports & adapters)
Pensieve does not advertise it, but its layout *is* a hexagonal (ports-and-adapters) architecture, and new code must adhere to the same discipline — implicitly, without ceremony or a dedicated `ports/`/`adapters/` directory:
- **Domain / core (the hexagon):** each `internal/<stage>d/` package holds the business logic and owns its **ports** — the small Go interfaces it declares for what it needs (e.g. `Consumer`, `Embedder`, `SemanticStore`). The core depends only on these interfaces and on domain types, never on a database driver, broker client, or HTTP framework.
- **Driven adapters (outbound):** `internal/repo/<backend>/` and `internal/queue/<backend>/` implement those ports against concrete infrastructure (Postgres/TimescaleDB, pgvector, Qdrant, SQLite, Redpanda, in-memory). Swapping Qdrant for pgvector, or Redpanda for `memq`, is an adapter swap that the core never sees.
- **Driving adapters (inbound):** `internal/http/{grpc,rest}/` and the `internal/cli` subcommands translate external requests into calls on the core.
- **Composition root:** `internal/cli` is the only place that imports concrete adapters and wires them into the core at startup. Dependencies always point inward (adapters → ports → domain); a `repo` or `queue` package must never import a `*d` package's concrete logic, and a `*d` package must never import a concrete backend.

This is precisely what makes the local/dev duality and signal-first testing possible: the core is exercised against in-memory adapters in `make local` and unit tests, and against real infrastructure in `make dev`. **When adding any new capability, ask: is this domain logic (a `*d` port + core), an outbound adapter (`repo`/`queue`), or an inbound adapter (`http`/`cli`)? Put it in the matching layer.**

### Repository layout
```
cmd/pensieve/pensieve.go   # thin main() → internal/cli.Run()
internal/cli/              # cobra-style subcommand dispatch: local, dev, migrate, <service>
internal/<stage>d/         # one Go package per pipeline stage (the "*d" daemon pattern)
internal/repo/<backend>/   # store implementations behind interfaces: mem, postgres, sqlite, qdrant, ...
internal/queue/<backend>/  # queue implementations behind interfaces: memq, redpanda, redis, nats, ...
internal/http/{grpc,rest}/ # gRPC (:9001) + REST gateway (:9002)
pkg/                       # cross-cutting infra reusable across services: logging, metrics, connpool, requestid, throttle
migrations/                # golang-migrate NNN_name.{up,down}.sql + embed.go
configs/                   # *.env and *.yaml per run mode
makefile                   # help/build/test/local/dev/migrate/docker-compose targets
tests/docker-compose.yaml  # dev-mode external dependencies
```

Go module: `github.com/dbblackdiamond/pensieve`, Go 1.25.x. Protobuf definitions live in `proto/`; the generated Go code is committed under `internal/genproto/` and regenerated with `make proto`.

### The `*d` daemon pattern (the core architectural idiom)
Each pipeline stage is a self-contained package suffixed `d` (`episoded`, `embedd`, `enrichd`, `causald`, `graphd`, `consolidated`, …). Each package:
- Defines **small interfaces for its own collaborators** (e.g. `embedd` declares `Consumer`, `Resolver`, `Embedder`, `SemanticStore`, `Processing`) and depends only on those interfaces — never on concrete backends.
- Pulls work from a queue, processes a batch, writes results, and enqueues the next stage.
- Is wired together with concrete implementations in `internal/cli` at startup, so backends are swappable per run mode.

**Map Pensieve's design onto this pattern.** The synchronous ingest path writes raw turns straight to `timeline_records`; everything else is async enrichment daemons consuming from a queue and updating `processing_state`. Suggested stages (confirm exact names against the design before coding):
- `episoded` — episode boundary detection (§8)
- `embedd` — semantic projection / embeddings (§9)
- `enrichd` — shared entity/claim/relation extraction substrate (§13)
- `causald` — causal linking, kept first-class with its own priority (§11)
- `graphd` — graph sync (§10)
- `consolidated` — episode summarization & consolidation (§16)
- the **Query Orchestrator** (§17) is a request-served service, not a queue daemon, but lives under `internal/` alongside the stages.

### Local vs Dev mode duality (non-negotiable)
Pensieve runs the same pipeline against two backend sets, selected by subcommand. This must be preserved:
- **`make local`** — zero external dependencies: in-memory queue (`memq`), SQLite repo, stub embedder. Fast, used for unit tests and quick iteration.
- **`make dev`** — full stack via `make docker-compose`: Redpanda/Kafka queue, PostgreSQL (TimescaleDB + pgvector), real embedding/LLM services.

This duality is *enabled by* the interface-driven `*d` + `repo` + `queue` design — do not bypass it with hardcoded backends. Every store must have at least a `mem`/`sqlite` implementation so `make local` works without Docker.

### Migrations
golang-migrate, numbered pairs `NNN_name.up.sql` / `NNN_name.down.sql` in `migrations/`, embedded via `embed.go`, applied with `pensieve migrate up` (see the `migrate`/`migrate-down` make targets). The design's `CREATE TABLE` statements (§7.3, §8.3, §11.3, §12.2, §14.2) become the first migration.

### Configuration
Environment-variable driven with a `PENSIEVE_` prefix, loaded from `.env` and per-mode files in `configs/`. The makefile auto-includes `.env`. Provide a `.env.example`.

### Makefile & tooling
Targets: `help` (awk-parsed `##` docs), `build` (cross-compile darwin+linux), `test` (`go test ./...`), `local`, `dev`, `migrate`/`migrate-down`, `docker-compose`/`-down`, `dep`/`dep-upgrade`. Carry over CGO/build-tag handling if SQLite extensions are used.

---

## Part 3 — Engineering Workflow

These conventions define the project's operating model:

- **Planner/Executor model with beads** — task tracking via `bd` (beads), plan in a scratchpad (`.cursor/scratchpad.md`). The Planner breaks work into small, self-contained beads with `--description` and `--acceptance`; the Executor implements and closes with evidence.
- **Design docs** — for any initiative spanning 3+ beads or touching high-risk areas, write a committed spec at `docs/specs/YYYY-MM-DD-<name>.md` (architecture, data flow, trade-offs, non-goals, risks). Given Pensieve's phased build, each phase below likely warrants one.
- **Signal-first TDD** — bug beads: write a failing reproduction test first. Feature beads: turn acceptance criteria into behavioral tests, then implement. Refactors: safety-net tests first. Never write zero-signal tests (testing mocks, implementation details, or tautologies).

---

## Part 4 — Implementation Phases (design §19)

Strict build order; later phases depend on earlier structures. **Minimum viable Pensieve = Phases 1–2.**

1. **Timeline backbone & replay** — `timeline_records` hypertable, raw-turn ingestion, durable IDs, conversation replay, participant time windows, latest-N, basic `processing_state`. *(Scaffold the skeleton here: cmd/cli/repo/queue/migrations/makefile.)*
2. **Episodes & semantic projection** (`episoded`, `embedd`) — episode detector (streaming + retrospective correction), `episodes` table, episode replay, embeddings, `semantic_to_timeline` / `semantic_to_episode` retrieval. *Completes MVP.*
3. **Shared structured enrichment substrate** (`enrichd`) — `enrichment_jobs` + `extracted_*` tables, confidence scores, retry/failure handling, graph-sync event structure.
4. **Causality, graph projection, belief state** (`causald`, `graphd`) — back-reference/continuation detection, `causal_links` + `causal_chain_replay`, entity/claim/relation extraction, graph sync, assertion index, supersession, belief queries.
5. **Consolidation & advanced orchestration** (`consolidated`, Query Orchestrator) — episode summarization, pivotal-turn ID, retrieval-based promotion, retention/compression, query planner, retrieval controller, context sufficiency evaluator, evidence normalization.
