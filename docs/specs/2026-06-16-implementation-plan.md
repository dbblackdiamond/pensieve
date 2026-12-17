# Pensieve Implementation Plan

**Date:** 2026-06-16
**Status:** Draft v2 — hardened against a two-round contrarian red-team (see §11 resolution log)
**Source of truth:** `docs/Pensieve design v2.md` (the domain) + `CLAUDE.md` Part 2 (the engineering blueprint)

---

## 1. Objective & Guiding Constraints

Build Pensieve, a **timeseries-native episodic memory system**, with a staged-pipeline
project structure, interface-driven design, local/dev duality, migration system, and
engineering workflow. The non-negotiable architectural commitments (from the design doc):

1. **Timeline is the source of truth.** The `timeline_records` ledger is the append-only substrate.
   Vector and graph stores are *projections* that return pointers (the composite `Anchor`, `episode_id`,
   `claim_id`, time ranges) back into it — never canonical memory. TimescaleDB is the **initial** backend,
   not an assumption baked into the schema (see #2).
2. **The timeseries backbone is swappable — no engine-specific feature may leak into the contract.**
   TimescaleDB gets us going but won't scale far enough; the ledger must be replaceable by **QuestDB**
   (the chosen scale target) or another time-series engine without touching the domain, the companion
   stores, or the projections. Two consequences are load-bearing:
   - **The `TimelineStore` port speaks only in portable concepts** — `Anchor`, time ranges, record types,
     tags (participant/conversation/episode), ordered scans, latest-N, retention. No hypertable,
     continuous-aggregate, JSONB, SQL-join, or FK semantics in the port or domain types.
   - **The universal linking pointer is the composite `Anchor{timeline_record_id, timestamp_start}`**, not
     the bare UUID — because *every* time-partitioned engine resolves a record cheaply only when the time
     is known (Timescale chunk-exclusion, QuestDB time-partition pruning), and none of them guarantee a
     global unique index or FK on an arbitrary id. So every projection stores **both** columns and
     **referential integrity is application-enforced** (orphan-detection check in CI/migrations),
     regardless of backend. See §3.5.
3. **Relational companion stores are decoupled from the timeseries ledger.** `episodes`, `assertions`,
   `causal_links`, `processing_state`, and the enrichment substrate are relational metadata behind a
   separate `MetadataStore` (Postgres). They **never SQL-join to the ledger** (a separate ledger engine
   can't be cross-joined to Postgres) — they hold `Anchor`s and resolve through the `TimelineStore` port.
   Phase 1 physically
   co-locates them in the same Postgres/TimescaleDB instance for convenience; that is a deployment choice,
   not a logical coupling, and swapping the ledger leaves the companion stores untouched.
4. **Episodes and causal links are first-class**, not generic graph enrichment. `episode_id` is **derived,
   not denormalized** into projections: episode membership is resolved by time-range lookup against the
   *correctable* `episodes` table, so retrospective boundary correction never strands downstream anchors.
5. **Store first, decide salience later.** Ingestion is cheap append-only; salience comes from
   consolidation, retrieval reinforcement, and causal participation.
6. **Hexagonal discipline (implicit):** each `internal/<stage>d/` package owns its
   ports (small Go interfaces); `internal/repo/<backend>` and `internal/queue/<backend>` are driven
   adapters; `internal/cli` is the only composition root that imports concrete adapters. Dependencies
   point inward.
7. **Local/dev duality:** `make local` runs with zero external deps (memq + sqlite + stub embedder);
   `make dev` runs the full stack (Redpanda + TimescaleDB/pgvector + Neo4j + real services). Every store
   needs at least a `mem`/`sqlite` adapter.

Module path: `github.com/dbblackdiamond/pensieve`. Go 1.25.x. Config prefix `PENSIEVE_`.
Protobuf definitions in `proto/`; generated Go code committed under `internal/genproto/` (`make proto`).

### Scope boundary — what Pensieve is NOT

- **The Query Orchestrator is out of scope.** It is a separate, higher-level subsystem that sits *on top
  of* Pensieve and other retrieval systems (planning, iterative retrieval control, context sufficiency evaluation,
  cross-system evidence merging, answer-context building). Pensieve's job is to **expose the
  timeline-anchored retrieval primitives** that an external orchestrator composes — it does not own the
  retrieval loop, query planning, or answer-context construction. (Design §17 describes that external
  consumer; it is documented here only to fix the API contract Pensieve must satisfy.)
- **No Qdrant.** Pensieve's semantic projection is **pgvector in the PostgreSQL companion DB** (co-located
  with the `MetadataStore`, independent of whichever engine backs the ledger). A standalone vector DB is
  not a Pensieve backend.

**Named non-goals (deferred, by decision):**
- **GDPR / forgetting / hard deletion.** The design (§16.4) carves out an "explicit forgetting
  requirement," but true cross-store deletion (append-only ledger + vector + Neo4j cascade) is a
  designed feature, not a retrofit. Out of scope for Phases 0–5; tracked as a future phase. The schema
  must not *preclude* it (see participant-scoping, §3.5).
- **Query Orchestrator** (planning/iteration/sufficiency/answer-context) — external, per above.

---

## 2. Target Repository Layout

Only the load-bearing dirs shown:

```
cmd/pensieve/pensieve.go        # thin main() -> internal/cli.Run()
internal/cli/                   # cli.go (flag dispatch), local.go, dev.go, migrate.go, pensieve.go, backends.go, config.go
internal/ingestd/               # synchronous raw-turn ingest -> timeline_records (Phase 1)
internal/episoded/              # episode boundary detection (Phase 2)
internal/embedd/                # semantic projection / embeddings (Phase 2)
internal/enrichd/               # shared entity/claim/relation extraction substrate (Phase 3)
internal/causald/               # causal linking, first-class priority (Phase 4)
internal/graphd/                # graph sync (Phase 4)
internal/consolidated/          # episode summarization & consolidation (Phase 5)
internal/repo/timeline/{mem,sqlite,timescaledb,questdb}/  # TimelineStore adapters (swappable ledger; timescaledb is the P1 default, questdb proves portability)
internal/repo/meta/{mem,sqlite,postgres}/      # MetadataStore adapters: episodes, assertions, causal_links, processing_state, enrichment
internal/repo/semantic/{mem,pgvector}/         # SemanticStore adapters: mem (local), pgvector (co-located); an external ANN service is the scale-out follow-on
internal/repo/graph/{mem,neo4j}/               # GraphStore adapters (graph projection)
internal/queue/{memq,redpanda}/                # driven adapters (queue ports)
internal/http/{grpc,rest}/      # driving adapters: gRPC :9001 + REST gateway :9002 (retrieval primitives)
pkg/                            # logging, metrics, connpool, requestid, throttle
migrations/                     # NNN_name.{up,down}.sql + embed.go (golang-migrate)
configs/                        # *.env / *.yaml per run mode + .env.example
tests/docker-compose.yaml       # dev-mode deps: TimescaleDB(+pgvector), Redpanda, Neo4j
makefile                        # help/build/test/local/dev/migrate/docker-compose
.cursor/rules/*.mdc             # ported operating-model, pragmatic-tdd, design-docs, bead rules
```

**Domain types package** (`internal/memory/` or shared `pkg`): the core record/episode/assertion
Go structs, the `RecordType` enum, and the **`Anchor{RecordID uuid.UUID; TS time.Time}`** type live in a
dependency-free package the `*d` packages and adapters both import — so a port signature like
`Append(ctx, *TimelineRecord)` doesn't drag a backend in. **Every port that "points back" into the
timeline takes/returns `Anchor`, never a bare `recordID`** (§3.5).

---

## 3. Phase 0 — Scaffolding (prerequisite; not in design §19)

The repo is greenfield: no `go.mod`, no Go code. Phase 0 stands up the project skeleton so Phase 1
has somewhere to live. **Acceptance: `make local` boots a process that serves gRPC :9001 / REST :9002
with a health endpoint, and `make test` passes, with zero external dependencies.**

Beads:
- **P0-1** `go mod init github.com/dbblackdiamond/pensieve`; add core deps (cobra/flag, pgx,
  golang-migrate, sqlite driver + build tags, grpc, prometheus). Add `pkg/` (logging, metrics,
  requestid, connpool, throttle).
- **P0-2** `cmd/pensieve/pensieve.go` → `internal/cli.Run()`; `internal/cli/cli.go` with flag dispatch
  for `local | dev | migrate | pensieve`.
- **P0-3** `makefile` (awk `##` help, build darwin+linux, test, local, dev, migrate/-down,
  docker-compose/-down) + `.env.example` + `configs/{local,dev}.env`.
- **P0-4** `internal/cli/config.go`: `PENSIEVE_`-prefixed env config loader; `LoadConfig`.
- **P0-5** `internal/http/{grpc,rest}` skeleton with health/readiness; `migrations/embed.go`.
- **P0-6** Port `.cursor/rules/*.mdc` and initialize `bd` (beads) tracking + `.cursor/scratchpad.md`.

Write a one-paragraph spec confirming exact daemon/subcommand names against the design before coding.

---

## 3.5 Phase 0.5 — Anchor, Freshness & Portability Contract + Spike *(highest-leverage; do before migration 001)*

This phase is a **committed spec + one throwaway spike**, not a feature. It resolves the identity/
column-shape and **backend-portability** decisions that *every* table, adapter, and retrieval primitive
in Phases 1–5 depends on — getting them wrong means re-keying every projection table and rewriting every
adapter in Phase 4, or discovering at scale that the ledger can't be swapped off TimescaleDB. This
combination (time-series ledger + co-located vector + Neo4j) has no proven precedent, so it is
proven first.

**The decisions to fix in the spec (`docs/specs/2026-06-16-anchor-freshness-contract.md`):**

1. **Universal pointer = `Anchor{timeline_record_id, timestamp_start}`** — backend-portable by design (see
   the matrix below), carried by every projection column and every port signature. Resolution is
   time-partition-local on any engine. Referential integrity is application-enforced; the spec defines the
   **orphan-detection check** (a `causal_link` with a bogus `target` anchor must be caught by Pensieve
   code, not the DB — no engine in scope enforces a cross-store/in-store FK on the id alone).
2. **`TimelineStore` is a backend-agnostic port** (§1.2). The spec freezes the minimal operation set and
   the **portability matrix** proving each operation is expressible on TimescaleDB *and* QuestDB. No
   operation may require a feature only one engine has.

   | Required op (portable surface) | TimescaleDB | QuestDB |
   |---|---|---|
   | `Append(record)` with explicit `id`+`ts`+tags+payload | INSERT into hypertable | INSERT / ILP (WAL) |
   | `Resolve([]Anchor)` — point lookup by id **within its time partition** | chunk-excluded index scan | time-partition prune + WHERE id |
   | `Replay/Window(participant, conversation, [from,to])` ordered by ts | time + tag index scan | `WHERE ts IN (…) AND symbol=… ORDER BY ts` |
   | `Latest(participant, n)` | `ORDER BY ts DESC LIMIT n` | `LATEST ON ts PARTITION BY participant_id` |
   | `RangeAround(anchor, before, after)` | time window around `anchor.TS` | time window around `anchor.TS` |
   | retention / compression / archival of raw turns | native policies | TTL / `DROP PARTITION` |

   **Cardinality rule (the real portability trap):** bounded dimensions (`participant_id`,
   `conversation_id`, `record_type`) are the indexed dimensions — **QuestDB `SYMBOL` columns** (and
   Timescale indexed columns). High-cardinality identifiers (`timeline_record_id`, `turn_id`) must be
   **plain `VARCHAR`/`UUID` columns, never `SYMBOL`s** (unbounded symbol cardinality bloats QuestDB's
   symbol table — the same trap as InfluxDB tags, should the engine ever change). The port's filter
   surface is therefore: **time range + bounded SYMBOL dims for scans; id only as a within-time-window
   point lookup** — never "find this id across all time." `Resolve` *requires* `Anchor.TS`; this is why
   the pointer is composite. Any access pattern that needs id-without-time is a design smell and must be
   re-expressed.
3. **Relational companion data does NOT live in the ledger** (§1.3). `episodes`, `assertions`,
   `causal_links`, `processing_state`, enrichment tables are the `MetadataStore` (Postgres), never joined
   in SQL to the ledger. This is what *lets* the ledger be swapped: the swap touches one adapter, not the
   companion schema. The spec states the boundary and the "no cross-engine join" rule explicitly.
4. **`episode_id` is derived, not denormalized** into vector/`extracted_*`/causal/graph rows. Membership
   = time-range lookup (`timestamp_start ∈ [episodes.start_time, end_time)`) against the correctable
   `episodes` table. Retrospective correction (Phase 5) is then a pure `episodes` update with **zero
   downstream backfill**. Where a timeline record *physically* carries `episode_id`, correction emits an
   `episode_reassigned` audit record + a bounded backfill (not silent mutation).
5. **Projection freshness is first-class.** Every retrieval result carries a `freshness`/`projection_lag`
   derived from `processing_state`, and field absence in the normalized-evidence shape is **typed**:
   `absent-N/A-for-this-strategy` vs `absent-not-yet-computed`. Readers must distinguish "not in this
   episode" from "not yet assigned" (read-your-writes on the async tail — see §6 staleness note).
6. **Belief is bi-temporal.** `assertions` is the mutable *current view*; the append-only
   `assertion_revisions` log is the *temporal source* for historical "as-of T" reads. Historical-mode
   queries read the revision log, never the mutated `assertions.status`.

**The spike:** stand up the `TimelineStore` port with **two** adapters — TimescaleDB (the Phase-1 default)
and **QuestDB** (the scale target) — and run the *same* contract suite against both. Insert ≥10k rows
spanning ≥3 partitions; prove (a) every op passes on both engines with identical signatures, (b) `EXPLAIN`
shows pruning on the **bind-variable `Resolve`** and the **batched** shape (chunk exclusion on Timescale,
partition prune on QuestDB — no full/table scan), (c) the `Anchor` (int64 micros) round-trips
byte-identically through a pgvector stub and as a `map[Anchor]T` key, (d) idempotency holds across a
simulated restart and the orphan auditor handles tombstones. **Acceptance:** the suite is green on both
backends + the contract spec merged. **The QuestDB adapter and its engine-backed contract+pruning run are
kept in CI** (not throwaway) — they are the standing proof the ledger stays swappable as Phases 2–5 add
projections. Only the pgvector stub/scaffolding is discarded. If QuestDB can't satisfy the port, it is
fixed **before** any Phase-1 code exists.

---

## 4. Phase 1 — Timeline Backbone & Replay  *(design §7, §14, §19-P1)*

**Goal:** memory is a traversable timeline from day one.

### Schema — two stores, decoupled (contract §1–§5)
**`TimelineStore` (the swappable ledger).** `timeline_records` (§7.3) keyed by `(timeline_record_id,
timestamp_start)`. On TimescaleDB it's a hypertable on `timestamp_start`; the sqlite/mem adapters are plain
time-ordered tables. **Ledger DDL is per-adapter bootstrap, not the shared migration set** (contract §2.5):
the Postgres/Timescale DDL lives in the adapter; QuestDB's `SYMBOL`/designated-timestamp DDL lives in
`repo/timeline/questdb`. Ledger columns are **additive-only** (QuestDB ALTER limits). Modeled to the
portable surface: bounded dims (`participant_id`, `conversation_id`, `record_type`) are indexed/SYMBOL
columns; high-cardinality `timeline_record_id`/`turn_id` are plain columns, looked up only *within a time
window*.
- **Idempotency (in-ledger, time-bounded):** the dedup guard lives in the ledger row and checks a
  **pruned recent window** (`idempotency_key = $k AND timestamp_start >= now() - W`), so dedup is
  reconstructible from the ledger alone (contract §2.2, §4). **`W` = 1h** (sync API + short retries). Bulk
  backfill/replay uses a separate non-`W` idempotency path. *(P0.5 finding: a hypertable rejects a UNIQUE
  index that omits the partition column and QuestDB has no unique constraints, so **both** engines use this
  windowed read-before-write — there is no plain `UNIQUE`-index path.)*
- **Concurrent-dedup hardening (gate, P1-6a):** the windowed read-then-insert is **not atomic** — two
  concurrent `Append`s with the same key both pass the dedup read and double-write. P0.5 ingest is
  single-writer so it does not hit this, but **the concurrent ingest path must not go live until this is
  closed**: a Postgres advisory lock keyed on `hash(idempotency_key)` around the read+insert
  (TimescaleDB), and the dedup index moved to a `MetadataStore` `UNIQUE(idempotency_key)` table consulted
  before the ledger write (QuestDB, which cannot enforce it in the ledger). A concurrency stress test
  (N goroutines, same key → exactly one row) is the acceptance.
- **Tenant scoping:** `participant_id` is a hard isolation boundary, a bounded SYMBOL on every record and a
  mandatory argument on every read path.

**`MetadataStore` (Postgres, never swapped with the ledger).** `processing_state` (§14.2, minimal:
`vector_status`, `consolidation_status`, `processing_priority`, `retrieval_reinforcement_count`,
`last_error`) lives here, keyed by `Anchor`, in the shared `golang-migrate` set (`001_metadata`, Postgres
only). Not in the ledger; **never SQL-joined** to it.

### Ports (declared by `internal/ingestd` and the timeline core — backend-agnostic, contract §2)
```
TimelineStore interface {                                              // swappable: timescaledb|questdb|sqlite|mem
    Append(ctx, *TimelineRecord) (Anchor, error)                       // SYNC read-your-writes; in-ledger idempotent
    Resolve(ctx, anchors []Anchor) ([]ResolveResult, error)            // Found|Tombstoned|Missing, index-aligned
    Replay(ctx, participantID, conversationID, from, to) ([]*TimelineRecord, error)   // ordered (ts,id), half-open
    ReplayRange(ctx, participantID, from, to) ([]*TimelineRecord, error)
    Window(ctx, participantID, from, to) ([]*TimelineRecord, error)
    Latest(ctx, participantID, n) ([]*TimelineRecord, error)
    RangeAround(ctx, anchor Anchor, before, after) ([]*TimelineRecord, error)
}   // NOTE: no "lookup id without time" LEDGER method exists — unportable (contract §1.2)
MetadataStore interface {
    InitProcessing(ctx, anchor Anchor, priority) error                 // upsert (safe to repeat)
    GetProcessingState(ctx, anchors []Anchor) ([]ProcessingState, error)  // BATCH — freshness is not N+1
    OldestPending(ctx, stage) (time.Time, error)                       // backs reconciliation + lag gauge
}
Queue interface { Enqueue(ctx, *EnrichmentTask) error }                // EnrichmentTask carries the full Anchor (contract §5.3)
```
`ReplayEpisode` is **not** a `TimelineStore` method — episode replay = look up `[start_time,end_time)`
from the `episodes` `MetadataStore` (Phase 2), then `ReplayRange` on the ledger.

### Adapters
- `internal/repo/timeline/{mem,sqlite,timescaledb}` ship in P1; **`repo/timeline/questdb` is built in P0.5
  and kept in CI** (contract §7) — it is the standing proof the ledger is swappable.
- `internal/repo/meta/{mem,sqlite,postgres}` for `MetadataStore`.
- `internal/queue/memq` (local) — Redpanda deferred to Phase 2+ when there's an async consumer.

### API surface — local protos for now (decision 2026-06-17)
Phase 1's gRPC services (`Ingest`, `Replay`/`Window`/`Latest`/`RangeAround`) are defined by **in-repo
protobufs** (`proto/` + buf/protoc codegen), and the REST gateway and clients consume the
locally-generated stubs.

### Inbound — ingest is ledger-first with reconciliation (contract §4; no 2PC)
- gRPC `Ingest(turn)` writes in order: **(1)** synchronous idempotent **ledger append** (source of truth),
  **(2)** `MetadataStore.InitProcessing` (upsert, `vector_status='pending'`), **(3)** enqueue. A crash after
  (1) is healed by the generic backfill (P3-6) off `OldestPending`; a retry dedups against the ledger. No
  interleaving yields a duplicate row, a phantom Anchor, or a never-enriched record. REST mirrors it.
  - **Ordering authority:** `timestamp_start` is **server-stamped at receive time** (it is the partition
    key *and* the ordering axis on every candidate engine); client time is retained in payload/`metadata`
    for audit. Backfill uses an explicit as-of-time path, not client clocks.
- gRPC/REST replay + window + latest + range-around read endpoints.

### Observability
- **Enrichment-lag gauge** (wired via the ported `pkg/metrics`): oldest `pending` record age and
  per-stage queue depth, so "store first, enrich later" can't silently degrade into "enrichment never
  catches up." Backed by `MetadataStore.OldestPending`.

### Record types at v1 (§21.1): `raw_turn` first; reserve the enum for `episode_start`,
`episode_end`, `episode_summary`, `assertion_created`, `causal_link_created`.

**Beads (signal-first TDD). Status as of 2026-06-17: ✅ done · ◑ partial · ⏳ deferred. Reviewed
production-ready (two review rounds, verdict READY).**
P1-1 ✅ domain types + `Anchor{RecordID, TSMicros}` + `ResolveResult` + RecordType enum · P1-2 ✅
`001_metadata` migration + golang-migrate runner (`pgx5`) + per-adapter ledger DDL bootstrap + embed ·
P1-3 ◑ **shared `TimelineStore` contract suite** + mem adapter (**sqlite adapter ⏳ deferred** — mem
covers local) · P1-4 ✅ timescaledb + questdb adapters + permanent pruning EXPLAIN (kept in CI) ·
P1-5 ✅ MetadataStore + batch `GetProcessingState` (mem + postgres; shared `metatest` suite) · P1-6 ✅
ingestd **ledger-first** core (append → InitProcessing → enqueue) + idempotency + crash-recovery
(`Reconcile`) tests · P1-6a ✅ concurrent-dedup hardening — TimescaleDB advisory lock (64-bit keyspace) +
24-goroutine same-key stress test → exactly one row; **QuestDB hardening ⏳ deferred** (windowed fallback;
not the MVP ledger) · P1-7 ✅ gRPC `Memory` service + REST JSON (`/v1/ingest|replay|latest`) via local
protos (`internal/genproto`); `EnrichmentTask` carries the Anchor · P1-8 ✅ participant-isolation invariant
(contract suite + endpoints) · P1-9 ◑ enrichment-lag reporter (logs; **Prometheus gauge ⏳ follow-up**) ·
P1-10 ✅ local + dev wiring in `cli/{local,dev}.go`.

**Carried forward:** sqlite `TimelineStore` adapter; Prometheus gauge for enrichment lag; QuestDB
concurrent-dedup (MetadataStore `UNIQUE`); generic P3 ledger-scan backfill (heals an Append/InitProcessing
crash); `RangeAround` API surface (Phase 5).

**Phase exit ✅ met:** ingest a conversation over gRPC/REST, replay it turn-by-turn, pull window + latest-N
— green in `make local`; `make dev` wiring (TimescaleDB ledger + Postgres MetadataStore) in place and
unit/integration-verified per adapter. Live smoke: ingest → duplicate (same anchor) → replay (one record).
the `TimelineStore` contract suite is the gate any future ledger backend must clear.

---

## 5. Phase 2 — Episodes & Semantic Projection  *(design §8, §9, §19-P2) — completes MVP*

**Goal:** principled units for recall/consolidation + semantic search as a pointer into the timeline.

### Migration `002_episodes_semantic`
- `episodes` (§8.3) with `status` for provisional vs corrected boundaries. **Open-episode semantics:**
  `end_time`/`end_record_id` are nullable (design §8 — episodes may resume and never formally end). The
  spec defines a **soft-close watermark** (inactivity timeout) so an open episode is consolidatable and
  `episode_replay` has a bounded upper edge; resuming an episode re-opens it. "Open vs closed" is an
  explicit `status`, not an inference.
- Semantic store: two real backends behind one `SemanticStore` port. **pgvector** in the PostgreSQL
  companion DB (§21.4; co-located with the `MetadataStore`) is the **MVP default** — it stores the `Anchor`
  natively. An **external ANN vector service** (collection-scoped, hierarchical centroid/IVF ANN) is the
  **scale-out follow-on**. `make local` uses a `mem` adapter (zero-dep). Each record carries the **`Anchor`**
  (`timeline_record_id` + `timestamp_start` micros), `record_type`, `embedding`, `embedding_model_version`,
  `content`, `summary`, `topics[]`. **No `episode_id` column** — membership is derived by conversation-scoped
  time-range lookup against `episodes` (contract §6). `embedding_model_version` targets stale vectors on
  re-embed instead of a blind rebuild.
- **An external ANN service needs a dedicated document schema.** A generic chunk schema has no
  `timestamp_start` and does not whitelist `timeline_record_id`/`participant_id`/`conversation_id` as
  filter fields, so it cannot store/filter an `Anchor` natively (contract §8). A dedicated **`MemoryVector`**
  schema carries the Anchor + time/participant/conversation/record_type/model_version as first-class
  **filterable** fields. Because that work sits outside this repo, **pgvector carries the MVP and the
  external service is sequenced after** (beads P2-9..P2-12).
- **Re-embedding an IVF-indexed backend reclusters, not per-vector-updates** (contract §8.2): a model bump
  rewriting `embedding` leaves stale cluster assignments and stale centroid means → silent ANN recall
  decay. Any `embedding_model_version` bump there requires a centroid/cluster-rebuild pass. pgvector has no
  such index and is unaffected.

### `internal/episoded` (async daemon)
- Consumes enrichment tasks; runs **lightweight, rules-first streaming boundary detection** (§8.4):
  temporal gaps, explicit markers, topic shift, conversation start/end as default boundaries. LLM is a
  **fallback**, not the per-turn default (§8.4 demands *lightweight*; see the cost note in §6).
- Writes `episode_start`/`episode_end` records back into the timeline and upserts the `episodes` index
  with **provisional** `status`. Retrospective correction is deferred to Phase 5 — and because projections
  derive membership (§3.5), that correction is a pure `episodes` update with no downstream backfill.
- Ports: `EpisodeStore`, `TimelineStore` (append episode records), `BoundaryDetector` (rules impl for
  `make local`, optional LLM for `make dev`).

### `internal/embedd` (async daemon)
- Consumes embed tasks; embeds raw turns and episode summaries; writes vectors to the semantic store
  with timeline anchors; updates `processing_state.vector_status`.
- Ports: `Embedder` (stub in local, real model in dev — `embedd/embedder/stub`),
  `SemanticStore`.

### Retrieval (read paths, normalized to timeline anchors — §9, §17.7)
- `semantic_to_timeline`: query vector → `Anchor`s → `TimelineStore.Resolve` (partition-pruned).
- `semantic_to_episode`: query vector → `Anchor`s → conversation-scoped membership lookup in `episodes` →
  `ReplayRange` on the ledger.
- **Read-your-writes / freshness:** the live tail is async — a just-ingested record has no vector and no
  assigned episode until `embedd`/`episoded` catch up. Every result carries projection-freshness (§3.5),
  and "what did I just say?" falls back to a direct timeline read (which is synchronous and complete)
  rather than silently returning an incomplete episode or empty semantic hit.

**Beads (MVP = P2-1..P2-8; external ANN scale-out = P2-9..P2-12, sequenced after MVP). Status as of 2026-06-17:
✅ done · ⏳ deferred/carried-forward. Reviewed production-ready (two review rounds, verdict READY); see
`docs/specs/2026-06-17-phase-2-episodes-semantic.md`.**
P2-1 ✅ migration 002 (episodes + `+∞` `memory.MaxTime` sentinel + open-episode status + `last_activity` +
pgvector `semantic_vectors` + `embedding_model_version` + `processing_state.episode_status`; `meta.StageEpisode`)
· P2-2 ✅ `EpisodeStore` + `episodetest` suite + soft-close watermark (mem + postgres; **sqlite ⏳ deferred** —
mem covers local) · P2-3 ✅ episoded rules-first streaming detector + `BoundaryDetector` (conversation-start /
temporal-gap / explicit-marker) + per-signal tests + idempotency + synthetic-skip · P2-4 ✅ shared
`SemanticStore` contract suite (`semantictest`) + mem (local) + pgvector (default) adapters · P2-5 ✅ embedd
daemon + stub feature-hashing embedder + model-version stamping + idempotency · P2-6 ✅ semantic_to_timeline /
semantic_to_episode (conversation-scoped derived membership) + end-to-end + conversation-scoping regression
tests · P2-7 ✅ freshness types (`FieldState`/typed absence/`ProjectionFreshness`) + read-your-writes
incomplete-tail test · P2-8 ◑ queue consumer-group fan-out (`queue.Consumer` + `memq` broker) + daemons wired
in `cli/{local,dev}.go`; **redpanda adapter ⏳ carried forward** (memq runs both groups in-process; kafka-client
dep deferred until a multi-process queue is needed).
**External ANN `MemoryVector` schema ⏳ deferred (sequenced after MVP):** P2-9 `MemoryVector` message + RPCs
in the vector service's API · P2-10 vector-service reader/writer + filter whitelist (time/participant/
conversation) · P2-11 vector-service gRPC wiring · P2-12 pensieve `SemanticStore` adapter + contract suite +
recluster-on-reembed pass.

**Carried forward:** redpanda queue adapter (P2-8); sqlite `EpisodeStore`/`SemanticStore` adapters; ANN index
(fixed-dim pgvector column + ivfflat/hnsw) — MVP uses exact KNN; real embedding model in `make dev` (stub for
now; `Embedder` port makes it a drop-in swap); external ANN `MemoryVector` scale-out (P2-9..P2-12); exposing the
semantic retrieval read paths over gRPC/REST (Phase 5 bounded/cursored primitive API).

**Phase exit ✅ met:** ingest a multi-topic conversation; episodes detected with provisional boundaries; a
semantic query returns `Anchor`/episode pointers that replay in order (conversation-scoped); a read of the
just-ingested tail is complete and marked low-freshness (`AbsentPending`) for not-yet-enriched fields — green
in `make local`; `make dev` wiring (TimescaleDB ledger + Postgres episodes + pgvector + daemons) in place and
unit/integration-verified per adapter. Live smoke: ingest two turns over REST → episoded creates an episode +
`episode_start` marker (visible in `/v1/latest`); embedd projects vectors.

**Phase exit (MVP):** ingest a multi-topic conversation; episodes are detected with provisional
boundaries; a semantic query returns `Anchor`/episode pointers that replay in order; a read of the
just-ingested tail is complete and correctly marked low-freshness for not-yet-enriched fields. Green in
both modes.

---

## 6. Phase 3 — Shared Structured Enrichment Substrate  *(design §13, §19-P3)*

**Goal:** one enrichment layer so causal/graph/revision are built together, not as incompatible pipelines.

### Migration `003_enrichment_substrate`
`enrichment_jobs`, `extracted_entities`, `extracted_claims`, `extracted_relations`, `causal_links`
(§11.3 — created here, populated Phase 4; an empty-until-P4 table is the intended shared-substrate
design, §13), `assertion_revisions`, `graph_sync_events`. All carry the **`Anchor`** (`timeline_record_id`
+ `timestamp_start`) + `confidence`. **No denormalized `episode_id`** (§3.5).

### `internal/enrichd`
- Job scheduler over `enrichment_jobs` with retry/failure handling and structured-output schemas.
- Ports: `Extractor` (structured LLM extraction → entities/claims/relations, stubbed locally),
  `EnrichmentStore`, `MetadataStore` (update `entity_extraction_status`, `claim_extraction_status`).
- Emits `graph_sync_events` and `assertion_revision` candidates as data — consumers added in Phase 4.

### Backfill (generic; serves every stage added after data exists)
Each new `*d` stage (P3/P4/P5) must process records that predate it. A single generic **backfill
command** scans `timeline_records` for rows whose `processing_state.<stage>_status='pending'` and enqueues
them through the new stage's queue. Built once here, reused by every later phase.

**Beads:** P3-1 migration 003 (Anchor columns) · P3-2 enrichment_jobs scheduler + retry/failure tests ·
P3-3 EnrichmentStore (mem/sqlite/postgres) · P3-4 structured `Extractor` port + stub + confidence scoring
· P3-5 wire enrichd into local/dev as a queue consumer updating processing_state · P3-6 generic backfill
command + test (historical record flows through a newly-added stage).

**Phase exit:** a raw turn flows through enrichd producing persisted `extracted_*` rows with confidence
and a `graph_sync_event`; failures retry and surface in `processing_state.last_error`; a pre-existing
record can be backfilled through enrichd on demand.

---

## 7. Phase 4 — Causality, Graph Projection & Belief State  *(design §10, §11, §12, §19-P4)*

**Goal:** temporal dependency + structured relationships + current-vs-historical belief, timeline-anchored.

### Migration `004_assertions` (relational) + Neo4j schema/constraints (graph)
- `assertions` index (§12.2) with `status` + `superseded_by_claim_id` (supersession, never deletes) —
  in TimescaleDB/Postgres via migration 004.
- Graph projection in **Neo4j from day one** (shared with another subsystem that already runs Neo4j).
  Node/edge labels per §10.2–§10.3; every node/edge carries temporal anchors (§10.4:
  `timeline_record_id`, `episode_id`, `timestamp_start/end`, `source_turn_id`, `confidence`) — a detached
  node is a bug. Graph schema (constraints/indexes) is provisioned via a Neo4j bootstrap step in
  `cli/dev.go` / a `migrate`-equivalent for Neo4j, not the SQL migration set.

### `internal/causald` (first-class, own priority — §11.4) — NOT a forward per-item daemon
Causal linking relates a *later* record to an *earlier* one, so it violates the forward `*d` assumption
of per-item independence (no other stage needs this). `causald` is therefore a **sliding-window
poller over `timeline_records` ordered by `timestamp_start`**, not a queue of independent tasks:
- **Fast path:** for each new record, look back over a bounded recent window for explicit back-references
  + local continuations. **Cold path:** a separate pass that re-examines already-processed records for
  longer-range/cross-episode links (it must be able to revisit records the fast path already saw).
- **Out-of-order / uncommitted targets:** if B references A but A's row isn't yet visible, the link is
  deferred and retried — the window poll naturally re-converges. Tested explicitly.
- Direction convention enforced in code: `source` anchor = later record; `target` anchor = earlier.
- Writes `causal_link_created` timeline records **and** `causal_links` rows **and** graph edges.
- Read path: `causal_chain_replay` with **mandatory `max_depth`, a `confidence` threshold, and cycle
  detection** — retrospective episode correction + cross-episode `continues` links can otherwise create
  cycles and unbounded recursion. The read path is bounded + cursored (§8 API seam).

### `internal/graphd`
- Consumes `graph_sync_events` from the enrichment substrate; upserts nodes/edges (entities, claims,
  decisions, relations that participate in episodes/causal links/revisions — §10.5, §21.5). Read path:
  `graph_to_timeline` (returns `Anchor`s the caller resolves against the timeline).
- Ports: `GraphStore` (driven adapter). **Adapter-fidelity split (avoids local-green/dev-red):** the
  **Neo4j** adapter (dev/CI) owns all traversal correctness; the **`mem` GraphStore** is scoped to
  **upsert + single-hop `graph_to_timeline` + the anchor-invariant assertion only** — it does **not**
  implement Cypher traversal/pathfinding. Multi-hop/`causal_chain_replay` traversal tests are gated
  behind **testcontainers Neo4j** (run in CI and `make dev`, skipped in the zero-dep fast `make local`).
  If a multi-hop test ever passes under `mem`, that is the bug.

### Belief state (bi-temporal — consumes `extracted_claims` + `assertion_revisions`; contract §9)
- `assertions` is the mutable **current view**; the append-only **`assertion_revisions` log is the
  temporal source**. Each revision row **snapshots the asserted content** (`subject, predicate, object`)
  as of that change, so the log alone reconstructs belief *value* over time — not just status (contract
  §9.2). Supersession writes an `assertion_revised` timeline record, appends to `assertion_revisions`, and
  updates `assertions.status`/`superseded_by_claim_id`.
- **`decision_time` = the `timestamp_start` of the `assertion_revised` timeline record** (one stamp written
  to both stores — never an independent Postgres `now()`), so the log never disagrees with its anchor.
- `valid_until` (and `episodes.end_time`) use a **`+∞` sentinel**, never NULL, so a still-true belief
  matches `valid_from <= T AND T < valid_until`.
- Read paths: **current-belief** reads `assertions` (latest non-superseded); **historical as-of valid-time
  T** and **bi-temporal as-known-at decision-time K** both reconstruct from the revision log — so "what we
  believed at T1, before the T2 correction was known" is answerable.

**Beads (re-estimated bottom-up — P4 is the heaviest phase, ~15+ beads, not 7):**
P4-1 migration 004 (assertions + assertion_revisions) + Neo4j schema bootstrap · P4-2 causald
sliding-window poller skeleton + ordering/out-of-order tests · P4-3 fast-path back-ref/continuation
detection + direction tests · P4-4 causal_links repo · P4-5 causal_chain_replay (max_depth + cycle guard
+ confidence threshold + cursor) · P4-6 causald cold path (revisit pass) · P4-7 GraphStore port + mem
adapter (single-hop + invariant only) · P4-8 Neo4j adapter (traversal) · P4-9 testcontainers Neo4j
harness + traversal suite (skipped in local) · P4-10 graphd sync consumer + anchor-invariant test ·
P4-11 entity/claim/relation extraction quality + confidence calibration · P4-12 supersession detection ·
P4-13 **supersession eval harness** (labeled claim pairs, measured precision/recall — gate for P4-12) ·
P4-14 current-belief query · P4-15 historical "as-of T" query against the revision log.

**Phase exit:** "why did X" follows causal links backward (bounded, cycle-safe) and replays the chain in
time order; a superseded preference returns the current belief in current-mode and the old one in
historical-mode read from the revision log; multi-hop graph queries are correct against Neo4j in `make dev`.

---

## 8. Phase 5 — Consolidation & Retrieval-Primitive API  *(design §15, §16; §17.7–§17.9 as the consumer contract; §19-P5)*

**Goal:** compress memory without losing temporal structure, and expose a complete, timeline-anchored
retrieval surface that an *external* Query Orchestrator can compose. **The orchestrator itself is out of
scope** (see §1 scope boundary) — Pensieve builds the primitives, not the planning/iteration loop.

### `internal/consolidated` (async daemon, unit of work = episode)
- Episode summarization → `episode_summary` timeline records + `consolidated_memories`. Open episodes
  consolidate at the soft-close watermark (§5); resuming re-opens and re-consolidates.
- Pivotal-turn ID, retention/compression by age tier (§16.4); raw turns archived/compressed, never
  deleted (unless explicit forgetting). **Retrospective episode-boundary correction** — now a pure
  `episodes` update (§3.5): projections derive membership, so no cross-store backfill; where a timeline
  record physically carries `episode_id`, correction emits an `episode_reassigned` audit record.
- Retrieval-based promotion driven by `processing_state.retrieval_reinforcement_count` (§15.2).

### Retrieval-primitive API (gRPC/REST — Pensieve's contract to the external orchestrator)
Pensieve exposes each retrieval **strategy** (§17.7) as a discrete, independently callable endpoint that
returns **normalized timeline-anchored evidence** (§17.8 — the `{Anchor, source, record_type, snippet,
semantic_score, causal_role, belief_status, graph_relations, freshness}` shape). **API contract rules
(the seam to the external orchestrator that owns the iteration budget, §17.3/§21.8):**
- **Every primitive is bounded + cursored** — mandatory `limit`/`max_depth` and an opaque cursor — so an
  external caller can budget a retrieval pass. `causal_chain_replay` and `belief_state_resolution` are
  recursive/unbounded by nature and must not be callable without a depth bound.
- **Field absence is typed** — `absent-N/A-for-this-strategy` (e.g. `causal_role` on a `timeline_window`
  call) vs `absent-not-yet-computed` (projection lag, §3.5). The caller never guesses why a field is null.
- `episode_id` in results is **resolved at read time** (time-range join), never a denormalized value.

Most strategies are already implemented as read paths in Phases 1–4; Phase 5 finalizes and
formalizes them behind this stable API:
- `timeline_window`, `conversation_replay`, `episode_replay` (Phase 1–2)
- `semantic_to_timeline`, `semantic_to_episode_replay` (Phase 2)
- `graph_to_timeline` (Phase 4), `causal_chain_replay` (Phase 4), `belief_state_resolution` (Phase 4)
- `timeline_diff`, evolution-style multi-window retrieval (compose timeline + semantic)

Pensieve does **not** implement: query planning/classification (§17.2), the iterative retrieval
controller loop (§17.3), context-sufficiency evaluation (§17.4), or answer-context building (§17.5) —
those live in the external orchestrator.

### Retrieval reinforcement (§17.9) — a Pensieve-side write API
Pensieve exposes an endpoint for the external orchestrator to report which records/episodes/links/
assertions it actually used (`retrieved`, `included_in_context`, `cited_in_answer`, …). Pensieve persists
these signals (bumping `processing_state.retrieval_reinforcement_count`) to drive promotion (§15.2).

**Beads:** P5-1 consolidated summarizer + episode_summary records · P5-2 pivotal-turn + retention/age-tier
policy · P5-3 retrospective boundary correction (pure episodes update + episode_reassigned audit) ·
P5-4 retrieval-based promotion · P5-5 evidence-normalization type (bounded/cursored + typed-absence +
freshness) shared by all retrieval endpoints · P5-6 retrieval-primitive gRPC/REST endpoints (one per
§17.7 strategy) · P5-7 reinforcement-signal write API + promotion wiring.

**Phase exit:** each §17.7 retrieval strategy is callable over gRPC/REST and returns normalized
timeline-anchored evidence; the four §18 example flows are satisfiable by an external caller composing
those primitives (verified with an in-repo test harness standing in for the orchestrator), in `make dev`.

---

## 9. Cross-Cutting Strategy

- **Testing (signal-first TDD, per the cursor rules):** acceptance criteria → behavioral tests before
  implementation; bugs → failing reproduction first; refactors → safety-net first. Never test mocks,
  implementation details, or tautologies. Every store has a `mem`/`sqlite` adapter so the full pipeline
  runs in unit tests without Docker.
- **Local/dev parity:** every new capability is classified — domain (`*d` port + core), outbound adapter
  (`repo`/`queue`), or inbound adapter (`http`/`cli`) — and placed in the matching layer. `cli/local.go`
  wires in-memory/stub (incl. the `mem` GraphStore); `cli/dev.go` wires Redpanda + TimescaleDB/pgvector +
  Neo4j + real LLM/embed services.
- **LLM fan-out cost & backpressure:** the dev pipeline can fire 4–5 model calls per turn
  (episoded-fallback + embed + enrichd + causald + consolidated). This is the dominant cost and the most
  likely production failure (queue lag → unbounded `processing_state` backlog → tail staleness). Policy:
  **rules-first `episoded`** (LLM only on fallback), **batch windows** per stage, a **per-stage cost/
  latency budget**, and queue backpressure that sheds to lower priority rather than unbounded growth.
  The enrichment-lag gauge (§Phase 1) is the SLO signal.
- **Migrations:** one numbered pair per phase (001–004 above; more as tables split out), embedded via
  `migrations/embed.go`, applied with `pensieve migrate up`. The design's `CREATE TABLE`s are canonical.
  Neo4j graph schema/constraints are bootstrapped separately (not in the SQL migration set).
- **Config:** `PENSIEVE_`-prefixed env from `.env` + `configs/*.env`; `.env.example` committed.
- **Design docs:** each phase here spanning 3+ beads warrants its own committed spec at
  `docs/specs/YYYY-MM-DD-<phase>.md` before coding (architecture, data flow, trade-offs, non-goals, risks).
- **Beads workflow:** Planner breaks each phase into the small beads listed above with `--description`
  and `--acceptance`; Executor implements signal-first and closes with evidence.

---

## 10. Sequencing & Milestones

| Milestone | Phases | Deliverable |
|-----------|--------|-------------|
| **M0 Skeleton** | Phase 0 | `make local` boots; gRPC/REST health; `make test` green |
| **M0.5 Contract** | Phase 0.5 | Anchor/Freshness/Portability spec merged + spike green: same `TimelineStore` contract suite passes on TimescaleDB **and** QuestDB |
| **M1 Timeline** | Phase 1 | Idempotent ingest → replay/window/latest, participant-scoped, both run modes |
| **M2 MVP** | Phases 2 | Episodes + semantic-pointer retrieval — *minimum viable Pensieve* |
| **M3 Substrate** | Phase 3 | Shared enrichment layer producing extracted_* + graph_sync_events |
| **M4 Reasoning** | Phase 4 | Causal chains, Neo4j graph projection, current/historical belief |
| **M5 Consolidation + API** | Phase 5 | Consolidation + timeline-anchored retrieval-primitive API; §18 flows answerable by an external orchestrator |

**Build order is strict** — later phases depend on earlier structures. **M0.5 is a hard gate:** the
Anchor & Freshness Contract and the spike must land before migration 001, because every table/adapter/
primitive in M1–M5 depends on those identity decisions (getting them wrong = a Phase-4 re-key of every
projection table). The decision gate after **M2** is the natural product checkpoint: it is the smallest
system that preserves Pensieve's identity (a traversable timeline with coherent episodes and semantic
entry points).

---

## 11. Key Open Decisions to Confirm Before Coding (design §21)

1. **Exact daemon/subcommand names** vs the design (`ingestd` vs folding ingest into the gRPC handler).
2. **Causal aggressiveness** → start conservative: explicit refs + obvious continuations only (§21.3).
3. **v1 timeline record types** → `raw_turn` + the five reserved enrichment types (§21.1).
4. **Salience** → minimal write-time priority only; promotion via retrieval/consolidation (§21.6).
5. **Ordering authority** → confirm server receive-time stamps `timestamp_start` (client time kept in
   `metadata`), vs trusting client timestamps (§Phase 1).
6. **Soft-close watermark value** → the inactivity timeout that makes an open episode consolidatable (§5).

**Resolved by review (2026-06-16):** Query Orchestrator is **out of scope** (external layer over Pensieve and
other retrieval systems; Pensieve exposes retrieval primitives only). Semantic store has two real backends behind one
`SemanticStore` port — **pgvector** (default, Postgres companion DB) and an **external centroid/IVF ANN
vector service** (scale-out); `mem` for local — **no Qdrant**. Graph store is **Neo4j from day one** (shared
with another subsystem) — not Postgres tables. **The timeseries ledger is swappable** (TimescaleDB now,
**QuestDB** the scale target): the `TimelineStore` port is backend-agnostic, relational companion data
lives in a separate `MetadataStore` (Postgres) that never joins to the ledger, the `Anchor` pointer is
composite *for portability* (both engines are time-partitioned and resolve cheaply only with the time),
high-cardinality ids are plain columns not QuestDB `SYMBOL`s (cardinality rule), and a shared
`TimelineStore` contract suite (proven on TimescaleDB **and** QuestDB in the P0.5 spike) gates any future
backend.

**Resolved by contrarian red-team (2026-06-16, two rounds):**
- **Universal pointer is the composite `Anchor{timeline_record_id, timestamp_start}`**, not the bare UUID
  (hypertable PK makes the UUID non-unique / un-FK-able). App-enforced orphan detection. (§1, §3.5)
- **`episode_id` is derived, not denormalized** into projections — membership is a time-range join to the
  correctable `episodes` table, so retrospective correction needs no cross-store backfill. (§3.5)
- **`causald` is a sliding-window poller**, not a forward per-item daemon (it relates later→earlier
  records); handles out-of-order/uncommitted targets; `causal_chain_replay` is depth-bounded + cycle-safe.
- **Graph adapter fidelity is split:** `mem` GraphStore = upsert/single-hop/invariant only; all traversal
  correctness tested behind **testcontainers Neo4j** (not a hand-rolled Cypher fake). (§Phase 4)
- **Belief is bi-temporal:** historical "as-of T" reads the append-only `assertion_revisions` log, not
  the mutable `assertions.status`. (§Phase 4)
- **Retrieval primitives are bounded + cursored with typed field-absence**, so the external orchestrator
  can budget passes. (§Phase 5)
- **Added cross-cutting:** ingest idempotency key, participant-isolation boundary, `embedding_model_
  version`, generic backfill command, enrichment-lag SLO gauge, LLM fan-out cost/backpressure policy.
- **Named non-goals:** GDPR/forgetting deferred (schema must not preclude it). (§1)
- **Phase 4 re-estimated** to ~15 beads (was 7); supersession detection gets a precision/recall eval
  harness gate.

**Resolved by contract-spec red-team (2026-06-16, two rounds — `2026-06-16-anchor-freshness-contract.md` v2):**
- **`Anchor.TS` is `int64` micros-since-epoch UTC**, not `time.Time` (comparable map key; byte-identical
  round-trip). (contract §1)
- **`Append` is synchronous read-your-writes; idempotency is time-bounded and in the ledger** (QuestDB via
  PG-wire INSERT / ILP-commit-wait, never fire-and-forget). **Ingest is ledger-first with reconciliation**
  (no 2PC; backfill heals partial failures). (contract §2.2, §4)
- **`Resolve` has three outcomes** `Found|Tombstoned|Missing`; the orphan auditor fails only **above the
  retention horizon**, so age-tiering and integrity coexist. (contract §3)
- **QuestDB adapter + pruning EXPLAIN stay in CI** (not throwaway); pruning asserted on the **bind-variable
  and batched** query shapes; `Latest` uses `ORDER BY … LIMIT` (not `LATEST ON`); total order `(ts,id)`;
  half-open windows; ledger DDL per-adapter, additive-only. (contract §2.3–§2.5, §7)
- **Episode membership is conversation-scoped**; `raw_turn` derives membership, **synthetic enrichment
  records carry a write-once `episode_id`** (their processing-time stamp lies). (contract §6)
- **`assertion_revisions` snapshots content**; `decision_time` = the `assertion_revised` record's TS; `+∞`
  sentinel for open `valid_until`/`end_time`. (contract §9)
- **Semantic projection uses pgvector, with a dedicated `MemoryVector` schema for any external ANN
  service** (beads P2-9..P2-12) — a generic chunk schema can't carry an `Anchor`/time filter natively;
  **pgvector carries the MVP, the external service is the scale-out follow-on**; re-embedding an IVF index
  requires a centroid/cluster rebuild. (contract §8; §Phase 2)
- **Freshness is batched** (`GetProcessingState([]Anchor)`, lag from `Anchor.TSMicros`); `EnrichmentTask`
  carries the full `Anchor`. (contract §5)
