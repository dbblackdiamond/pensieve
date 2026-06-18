# Phase 2 — Episodes & Semantic Projection

**Date:** 2026-06-17
**Status:** Scoping spec (pre-build)
**Milestone:** M2 — *minimum viable Pensieve*
**Source of truth:** `docs/Pensieve design v2.md` §8 (episode detection), §9 (semantic projection);
`docs/specs/2026-06-16-anchor-freshness-contract.md` §5 (freshness/typed-absence), §6 (episode
membership), §8 (semantic projection); `docs/specs/2026-06-16-implementation-plan.md` §5.

---

## 1. Goal & exit criteria

Phase 1 gave us a traversable timeline. Phase 2 adds the two projections that make it *recallable*:

1. **Episodes** — principled, provisional units of discourse detected close to ingestion, so consolidation
   and narrative recall have a unit to operate on.
2. **Semantic projection** — embeddings that act as *pointers back into the timeline*, never canonical
   memory.

This completes the MVP. **Phase exit (from the plan):** ingest a multi-topic conversation; episodes are
detected with provisional boundaries; a semantic query returns `Anchor`/episode pointers that replay in
order; a read of the just-ingested tail is complete and correctly marked low-freshness for not-yet-enriched
fields. Green in `make local` (and `make dev` wiring in place, integration-gated).

### In scope (MVP beads P2-1..P2-8)
- Migration `002_episodes_semantic` (Postgres `MetadataStore`: `episodes`; pgvector vectors; an
  `episode_status` column on `processing_state`).
- `EpisodeStore` port + adapters (`mem`, `postgres`) + soft-close watermark.
- `internal/episoded` — rules-first streaming boundary detector (async daemon, first queue consumer).
- `SemanticStore` port + shared contract suite + `mem` and `pgvector` adapters.
- `internal/embedd` — embed daemon + stub embedder + `embedding_model_version` stamping.
- `semantic_to_timeline` / `semantic_to_episode` retrieval (conversation-scoped *derived* membership).
- Projection-freshness / read-your-writes types and the incomplete-tail guarantee.
- Queue evolution: a fan-out **consumer-group** model (so episoded *and* embedd each see every record),
  with `memq` (local) and a `redpanda` adapter + `make dev` wiring.

### Out of scope (deferred, by decision)
- **External ANN `MemoryVector` schema (P2-9..P2-12)** — work outside this repo, explicitly sequenced
  *after* the MVP (contract §8). pgvector carries the MVP.
- **Retrospective episode boundary correction & LLM/topic-shift detection** — Phase 5 / dev fallback.
  Rules-first MVP emits *provisional* boundaries; a long gap opens a **new** provisional episode (true
  "resume the same episode" is a correction concern, not a streaming one).
- **Exposing semantic retrieval over gRPC/REST** — like `RangeAround` in Phase 1, the read paths are
  implemented + unit-tested at the service layer now and formalized behind the bounded/cursored
  retrieval-primitive API in Phase 5. No new proto endpoints in Phase 2.

---

## 2. Architecture — where each piece lives (hexagonal)

| Concern | Layer | Package |
|---|---|---|
| Episode detection logic + its ports | domain (`*d`) | `internal/episoded` |
| Embedding logic + its ports | domain (`*d`) | `internal/embedd` |
| `EpisodeStore` port | domain | `internal/episode` (port + types) |
| `SemanticStore` port + `MemoryVector`/`SemanticHit` | domain | `internal/semantic` |
| Freshness / typed-absence types | domain | `internal/memory` (extend) |
| Retrieval read paths (`semantic_to_*`) | inbound app service | `internal/memoryapi` (extend) |
| Episode adapters | driven | `internal/repo/episode/{mem,postgres}` |
| Semantic adapters | driven | `internal/repo/semantic/{mem,pgvector}` |
| Embedder | driven | `internal/embedd/embedder/stub` (real model in dev) |
| Queue consumer-group broker | driven | `internal/queue/memq` (extend), `internal/queue/redpanda` |
| Composition | root | `internal/cli/{local,dev}.go` |

Dependencies point inward: the `*d` packages declare small ports; only `internal/cli` imports concrete
adapters. No daemon imports a concrete backend; no adapter imports a `*d` package.

---

## 3. Queue: fan-out consumer groups (the Phase-2 enabling change)

Phase 1 only *enqueued*. Phase 2 introduces the first async consumers — **and two of them**
(`episoded`, `embedd`) must each process *every* record independently. This is exactly Kafka/Redpanda
consumer-group semantics, so we model it that way now (it maps 1:1 onto the `redpanda` adapter):

- One logical stream of `EnrichmentTask` (the existing type, unchanged — carries the full `Anchor`).
- `queue.Consumer.Consume(ctx, group, max) ([]EnrichmentTask, error)` — blocks until ≥1 task is available
  for that **group**, returns up to `max`. **Each group has its own cursor**, so every group sees every
  published task (fan-out). `episoded` consumes as group `"episoded"`, `embedd` as group `"embedd"`.
- `memq` becomes a broadcast log with per-group cursors (mirrors a single-partition topic). `redpanda`
  uses native topic + consumer groups.
- **Delivery is at-least-once-ish with a backstop:** cursor advance on successful return; a consumer that
  fails a task leaves `processing_state.<stage>_status` not `done`, and the generic backfill (Phase 3) +
  `ingestd.Reconcile` re-drive it. Daemons are **idempotent against `processing_state`** (skip records
  already `done`), so redelivery is harmless. Local mode has no crash, so this is exercised by tests, not
  relied on operationally yet.

`ingestd.Enqueuer` is unchanged: it publishes one task per appended record to the single stream.

---

## 4. Schema — migration `002_episodes_semantic` (Postgres `MetadataStore`)

Per the contract, episodes and vectors live in the **Postgres companion store**, never in the swappable
ledger, and are **never SQL-joined** to it. The ledger is untouched by this migration.

### 4.1 `episodes` (design §8.3, contract §6)
```sql
CREATE TABLE episodes (
    episode_id        UUID PRIMARY KEY,
    participant_id    UUID NOT NULL,
    conversation_id   UUID NOT NULL,                 -- mandatory: membership is conversation-scoped (contract §6.1)
    start_time        TIMESTAMPTZ NOT NULL,
    end_time          TIMESTAMPTZ NOT NULL,          -- +∞ sentinel while open (never NULL; contract §6.1/§9.3)
    last_activity     TIMESTAMPTZ NOT NULL,          -- last member ts; drives gap detection + soft-close
    start_record_id   UUID,
    end_record_id     UUID,
    topic_summary     TEXT,
    status            TEXT NOT NULL,                  -- 'open' | 'closed' (provisional throughout Phase 2)
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Membership lookup: (participant, conversation, time-range) — the §6.1 predicate.
CREATE INDEX episodes_membership ON episodes (participant_id, conversation_id, start_time, end_time);
-- Open-episode lookup (find the one open episode for a conversation; soft-close sweep).
CREATE INDEX episodes_open ON episodes (participant_id, conversation_id) WHERE status = 'open';
```
**`+∞` sentinel:** a fixed far-future timestamp (`'9999-12-31T23:59:59Z'`, a `memory` constant) so the
membership predicate `start_time <= ts < end_time` matches still-open episodes without NULL-handling
branches (contract §9.3). `end_time` collapses to `last_activity` when the episode is closed.

### 4.2 pgvector vectors (contract §8, design §9)
```sql
CREATE EXTENSION IF NOT EXISTS vector;
CREATE TABLE semantic_vectors (
    timeline_record_id      UUID NOT NULL,
    ts_micros               BIGINT NOT NULL,           -- the Anchor (record id + ts_micros), stored natively
    participant_id          UUID NOT NULL,
    conversation_id         UUID NOT NULL,
    record_type             TEXT NOT NULL,
    embedding               vector NOT NULL,           -- dimension fixed by model; see §6
    embedding_model_version TEXT NOT NULL,             -- targets stale vectors on re-embed
    content                 TEXT,
    summary                 TEXT,
    topics                  TEXT[],
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (timeline_record_id, ts_micros)        -- the Anchor is the key
);
CREATE INDEX semantic_vectors_search ON semantic_vectors
    USING ivfflat (embedding vector_cosine_ops);       -- ANN; participant filter applied in WHERE
```
- **No `episode_id` column** — membership is derived at read time by the §6.1 predicate against the
  *correctable* `episodes` table, so Phase-5 boundary correction needs zero vector backfill (contract §6.2).
- The `Anchor` (`timeline_record_id` + `ts_micros`) round-trips byte-identically (the int64 micros rule).

### 4.3 `processing_state.episode_status` (extend Phase-1 table)
```sql
ALTER TABLE processing_state ADD COLUMN episode_status TEXT NOT NULL DEFAULT 'pending';
CREATE INDEX processing_state_episode_pending ON processing_state (ts_micros) WHERE episode_status = 'pending';
```
A new `meta.StageEpisode`; `ProcessingState` gains `EpisodeStatus`. Freshness (§7) reads it.

---

## 5. Daemons

### 5.1 `internal/episoded` (rules-first streaming detector — design §8.2, §8.4)
Consumes group `"episoded"`. For each task: `Resolve` the anchor → the `raw_turn` record, then apply the
**rules-first** boundary policy against the conversation's current open episode (looked up in
`EpisodeStore`, so state survives restart — no in-memory session state):

1. No open episode for `(participant, conversation)` → **open** a new provisional episode.
2. Open episode `E` exists → compute `gap = record.ts − E.last_activity`. **Boundary** if any of:
   - `gap > IdleTimeout` (temporal gap),
   - explicit marker in `content` (`BoundaryDetector` regex: "let's switch topics", "moving on",
     "back to…", "new topic", "changing subject", …),
   - *(topic-shift is the LLM/embedding fallback — `make dev` only, deferred for the MVP rules path).*
   On boundary: **close** `E` (`end_time = E.last_activity`, `end_record_id`, `status='closed'`) and open a
   new episode at `record`. Otherwise **extend** `E` (`last_activity = record.ts`, `end_record_id`).
3. On open: write an `episode_start` **synthetic** timeline record carrying a **write-once `episode_id`**
   (contract §6.2). On close: write an `episode_end` record. (Synthetics are stamped at processing time, so
   they carry an explicit `episode_id` and are excluded from derived membership.)
4. Mark `processing_state.episode_status = done` (idempotent: skip if already done).

**Soft-close watermark:** a periodic sweep closes open episodes idle beyond `IdleTimeout` (`end_time =
last_activity`, `status='closed'`) so an open episode becomes consolidatable and `episode_replay` has a
bounded upper edge. Actual consolidation is Phase 5; Phase 2 only provides the close. **Resume** (a record
for a conversation whose last episode is closed) opens a *new* provisional episode — true same-episode
resume is a Phase-5 correction / LLM concern.

Ports: `EpisodeStore`, `Ledger` (append episode records), `Resolver` (subset of `timeline.Store.Resolve`),
`Processing` (subset of `meta.Store`), `BoundaryDetector` (rules impl for local; LLM optional for dev).

### 5.2 `internal/embedd` (design §9)
Consumes group `"embedd"`. For each task: `Resolve` → record; embed `content` (and `summary` for
`episode_summary` records) via `Embedder`; `Upsert` a `MemoryVector` (the `Anchor`, dims, `model_version`,
`content`, `summary`, `topics`) into the `SemanticStore`; set `processing_state.vector_status = done`
(idempotent).

Ports: `Embedder` (stub locally — deterministic, see §6; real model in dev), `SemanticStore`, `Resolver`,
`Processing`.

---

## 6. Decisions fixed by this spec

1. **`IdleTimeout` = 30 minutes (one knob).** It is *both* the temporal-gap boundary threshold and the
   soft-close idle timeout — they are the same "inactivity" notion at MVP. Configurable via
   `PENSIEVE_EPISODE_IDLE_TIMEOUT`. (Answers plan §11 open decision #6; revisit if recall quality wants a
   longer soft-close than the gap threshold.)
2. **Embedding dimension is configurable, default 384** (`PENSIEVE_EMBEDDING_DIM`), matching common
   sentence-transformer models. The **stub embedder** produces a deterministic, L2-normalized vector from a
   hash of the content (so tests are reproducible and similar text is near in cosine space for a basic
   signal), `model_version = "stub-v1"`. pgvector's column dimension is set from config at bootstrap.
3. **Query is text, embedded by the retrieval path.** `semantic_to_*` accept query *text*, embed it with
   the same `Embedder`, then search — so the query and the corpus share an embedding space and model
   version. (A raw-vector entry point can be added later if an external caller pre-embeds.)
4. **Causal aggressiveness / topic-shift LLM** stays out (Phase 4 / dev fallback). MVP is rules-first.

---

## 7. Retrieval & freshness

### 7.1 Read paths (`internal/memoryapi`, contract §6.1, §5.3)
- **`SemanticToTimeline(ctx, participant, queryText, k)`** → embed query → `SemanticStore.Search`
  (participant-scoped) → `[]Anchor` → `TimelineStore.Resolve` → ordered evidence + freshness.
- **`SemanticToEpisode(ctx, participant, queryText, k)`** → embed query → `Search` → for each hit, resolve
  its episode by the **conversation-scoped membership predicate** (§6.1) against `EpisodeStore` →
  `ReplayRange(participant, episode.start, episode.end)` on the ledger → episode evidence + freshness.
  `episode_id` is resolved at read time, never denormalized.

### 7.2 Freshness & typed absence (contract §5.2)
Add to `internal/memory`:
```go
type FieldKind int // Present | AbsentNotApplicable | AbsentPending
type FieldState[T any] struct { Kind FieldKind; Value T }
type ProjectionFreshness struct { Vector, Episode StageStatus; LagMicros int64 } // extended as phases add stages
```
- Freshness is **batched**: one `MetadataStore.GetProcessingState([]Anchor)` for N evidence items, lag
  computed as `nowMicros − anchor.TSMicros` (no second ledger round-trip).
- Field absence is **typed**: `AbsentNotApplicable` (field not part of this strategy) vs `AbsentPending`
  (projection not yet computed for this record). Readers distinguish "not in this episode" from "not yet
  assigned."

### 7.3 Read-your-writes (the incomplete-tail guarantee — contract §5.3)
A just-ingested record has no vector and no assigned episode until `embedd`/`episoded` catch up. The
synchronous timeline read is always complete; semantic/episode fields for the live tail report
`AbsentPending`, **never a false empty**. "What did I just say?" resolves against the timeline directly.
Tested explicitly (P2-7): ingest → immediately read → record present, vector/episode fields `AbsentPending`.

---

## 8. Testing (signal-first)

- **Shared contract suites** (mirroring `timelinetest`/`metatest`): `episodetest` (every `EpisodeStore`
  adapter) and `semantictest` (every `SemanticStore` adapter — open/extend/close, membership lookup,
  upsert/search/top-k ordering, model-version filtering).
- **episoded behavioral tests** on each boundary *signal*: conversation start, temporal gap > timeout,
  explicit marker, and the *non*-boundary (within-timeout continuation extends). Out-of-order / restart:
  state lives in `EpisodeStore`, so a re-consumed task is idempotent.
- **embedd**: stub-embed → vector persisted with the Anchor + model_version; re-consume is idempotent.
- **retrieval**: `semantic_to_timeline` resolves hits to ordered timeline records; `semantic_to_episode`
  replays the right conversation-scoped span; multi-topic conversation yields ≥2 episodes whose replays
  are disjoint and ordered.
- **freshness/read-your-writes**: the incomplete-tail test above; freshness is one batched read.
- **pgvector / redpanda**: engine-backed, `//go:build integration` + testcontainers (run in
  `test-integration` / CI / `make dev`, skipped in zero-dep `make local`), mirroring the Phase-1
  timescaledb/questdb pattern.

---

## 9. Risks & mitigations

- **Two consumers, one stream.** Mitigated by consumer-group fan-out (§3) — the abstraction that makes
  local correct *and* maps onto redpanda, avoiding a local-green/dev-red split.
- **Open-episode `+∞` vs gap correctness.** While open, `end_time = +∞`, so the membership predicate could
  claim a post-gap record. In practice episoded processes that record, detects the gap, closes the prior
  episode at `last_activity`, and opens a new one — the `+∞` window only ever covers the genuinely-unprocessed
  tail, which freshness already marks low. Documented and tested.
- **pgvector dimension drift.** Dimension is config-fixed at bootstrap and stamped per vector
  (`embedding_model_version`); a model change is a re-embed targeting stale versions, not a blind rebuild.
- **At-least-once redelivery.** Daemons are idempotent against `processing_state`; the Phase-3 backfill +
  `Reconcile` are the recovery backstop.

---

## 10. Beads

MVP (this kickoff): **P2-1..P2-8**. External ANN scale-out (**P2-9..P2-12**) is deferred per §1.

- **P2-1** migration `002_episodes_semantic` (episodes + `+∞` sentinel + pgvector `semantic_vectors` +
  `processing_state.episode_status`) + `meta.StageEpisode`/`EpisodeStatus`.
- **P2-2** `EpisodeStore` port + `episodetest` suite + `mem` & `postgres` adapters + soft-close watermark.
- **P2-3** `episoded` rules-first streaming detector + `BoundaryDetector` + tests on each boundary signal.
- **P2-4** `SemanticStore` port + `semantictest` suite + `mem` & `pgvector` adapters.
- **P2-5** `embedd` daemon + stub embedder + `model_version` stamping + idempotency test.
- **P2-6** `semantic_to_timeline` / `semantic_to_episode` (conversation-scoped derived membership) + tests.
- **P2-7** freshness / read-your-writes types + incomplete-tail test.
- **P2-8** queue consumer-group model (`memq` broker + `queue.Consumer`) + `redpanda` adapter + `make dev`
  wiring (`cli/dev.go`, daemons started in `local`/`dev`).

**Build → review-loop → commit**, mirroring Phase 1.
