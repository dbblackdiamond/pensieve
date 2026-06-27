# Phase 5 — Consolidation & Retrieval-Primitive API

**Date:** 2026-06-26
**Status:** Scoping spec (pre-build) **v2 — hardened against a two-front adversarial red-team** (code-grounded
+ architecture-correctness; see §13). The final phase of the implementation plan. Completes design §19-P5.
**Milestone:** M5 — *consolidation + a complete, timeline-anchored retrieval-primitive API an external Query
Orchestrator can compose; the §18 example flows become answerable.*
**Source of truth:** `docs/Pensieve design v2.md` §15 (salience/promotion), §16 (summarizer/consolidation),
§17.7–§17.9 (retrieval strategies, evidence normalization, reinforcement) *as the consumer contract*, §18
(example flows); `docs/specs/2026-06-16-implementation-plan.md` §8; `docs/specs/2026-06-16-anchor-freshness-contract.md`
§3.5 / §6 (derived membership, **write-once-never-backfilled synthetics**), §5.2 (typed absence);
`docs/specs/2026-06-23-phase-4-causality-graph-belief.md` (ledger-first + deterministic-id + `ON CONFLICT`
idempotency, single-stamp rule, outbox single-writer).

> **The root lesson of the v1 red-team (read this first).** v1 transplanted Phase-4's "deterministic-id +
> `ON CONFLICT` + ledger-first + single-stamp" discipline onto consolidation. **That discipline was sound in
> Phase 4 only because its facts were immutable and its outputs deterministic** (a causal link's endpoints; a
> revision keyed on `claim_id+change_type`). **Consolidation breaks every one of those preconditions:** its
> unit (an episode) is *mutable* (re-opens) and *recurring* (boundaries are correctable, and corrections are
> reversible), and its output (a summary) is produced by a *non-deterministic LLM*. Carrying the Phase-4
> machinery over unexamined produced four BLOCKER-class corruption paths (§13 B1–B4). v2 replaces
> content-derived ids with a **monotonic per-episode generation**, makes the **ledger the single source of the
> summary narrative**, takes a **per-episode lease**, and **never mutates the ledger** for boundary
> correction. Every downstream decision inherits these four choices.

> **What is already built (verified in tree, 2026-06-26).** Phases 0–4 are green in `make local`. The read
> paths Phase 5 exposes exist as domain methods returning *different* types; none is wired into
> `internal/retrieval` or any RPC:
> - `retrieval.Retriever` (Phase 2): `SemanticToTimeline`/`SemanticToEpisode`/`RecentWithFreshness` →
>   `retrieval.Evidence`/`EpisodeMatch`. Collaborators are **only** `Embedder/Semantic/Timeline/Episodes/Proc`
>   (`retriever.go:46`) — **no causal/belief/graph port.**
> - `causal.Store.Chain(seed, ChainOptions{MaxDepth,MinConfidence,Limit})` → `[]causal.Link`
>   (`causal/store.go:114`) — bounded, cycle-safe, **no cursor**.
> - `belief.Store.{Current,AsOfValidTime}` → `[]belief.Assertion`; `AsKnownAt` → `[]belief.Revision`
>   (`belief/store.go:157/161/165`).
> - `graph.Store.GraphToTimeline(graph.Query)` → `[]memory.Anchor` (`graph/store.go:93` — the type is
>   **`graph.Query`**, not `GraphQuery`).
> - `timeline.Store` has `Replay/Window/Latest/RangeAround` and an **optional `Tombstoner`** retention port
>   **implemented by `mem` + `sqlledger`** (`timeline/store.go:55`; `Resolve` returns
>   `Found|Tombstoned|Missing`, `memory/resolve.go:10-15`). `RangeAround` has no RPC (Phase-1 carry-forward).
>
> **What does NOT exist (Phase 5 builds):** `internal/consolidated` (no dir); migration `005`; the
> `consolidated_memories` table; `RecordTypeConsolidatedMemory`/`RecordTypeEpisodeReassigned` (the enum stops
> at `causal_link_created`, `record.go:21`); a **reinforcement-bump** method or **consolidation writer** on
> `meta.Store` (the fields `ConsolidationStatus`/`ReinforcementCount` exist, `meta/store.go:55,57`, backed by
> SQL column **`retrieval_reinforcement_count`**, `001_metadata.up.sql:11`); an **episode boundary-correction**
> method (`episode.Store.Update` persists `end_time/last_activity/end_record_id/topic_summary/status` only —
> **not** `start_time`/`start_record_id`); a **`ConsolidatedMemory` graph projection** (`graphd.build()` is a
> **closed switch** that no-ops unknown event types, `graphd.go:147`; `graph.NodeLabel` has no
> `ConsolidatedMemory`, `graph.EdgeType` has no `belongs_to_episode`/`expands_on`, `graph/store.go:24-41`; no
> consolidation `GraphSyncEventType`, `enrichment.go:105-114`); **cursors** (nothing paginates); an
> **`AbsentTombstoned` FieldState** (`FieldKind` has only `Present/AbsentNotApplicable/AbsentPending`,
> `memory/freshness.go:17-26`); and the **retrieval RPC surface** (proto `Memory` is Ingest/Replay/Window/Latest
> only, `pensieve.proto:66`).

---

## 1. Goal & exit criteria

Phase 5 bundles two things that share a contract:

1. **Consolidation** (design §15–§16): compress episodes into durable higher-level memory *without losing
   temporal structure* — episode summaries, pivotal-turn identification, retention/age-tier policy,
   retrospective boundary correction, retrieval-based promotion — respecting "store first, decide salience
   later" (§15) and "raw turns are archived/compressed, never deleted" (§16.4).
2. **The retrieval-primitive API** (design §17.7–§17.9 *as a consumer contract*): expose every retrieval
   *strategy* as a discrete, **bounded + cursored**, independently callable gRPC/REST endpoint returning
   **normalized timeline-anchored evidence** (§17.8) with **typed field absence** (contract §5.2) — the seam
   an **external** Query Orchestrator composes.

The defining commitment (plan §1): **Pensieve builds the primitives, not the loop.** No query planning,
iterative retrieval controller, context-sufficiency evaluation, or answer-context construction (§17.2–§17.5).
The §18 flows are satisfiable by *composing* primitives; Phase 5's exit verifies that with an in-repo harness
standing in for the orchestrator — it does **not** ship the orchestrator.

**Phase exit (plan §8):** each §17.7 strategy is callable over gRPC/REST returning normalized
timeline-anchored evidence; the four §18 flows are satisfiable by an external caller composing primitives
(in-repo harness), in `make dev`. Plus: a closed (or soft-closed) episode is summarized into an
`episode_summary` timeline record + a `consolidated_memory`, **re-consolidating idempotently and
monotonically** when the episode changes; a retrospective boundary correction is a pure `episodes` update
(+ an `episode_reassigned` **append-only audit** record — **no ledger mutation**) that needs **zero projection
backfill**; a record retrieved repeatedly is promoted via `retrieval_reinforcement_count`. Green in
`make local` (stub summarizer + `mem` adapters), Postgres/Neo4j integration gated behind testcontainers in CI
/ `make dev`.

### In scope (beads P5-1..P5-10)
- Migration `005_consolidation`: `consolidated_memories` (generation-keyed, supersede-never-delete);
  `episodes` correction/lineage columns incl. `consolidation_generation` + `superseded_by_episode_id`;
  `consolidation_pending` index. (`processing_state` already has `consolidation_status` /
  `retrieval_reinforcement_count`.)
- Enum + type additions: `RecordTypeConsolidatedMemory` / `RecordTypeEpisodeReassigned`;
  **`memory.FieldAbsentTombstoned`** FieldKind (§13/M4); the graph additions
  (`LabelConsolidatedMemory`, `EdgeBelongsToEpisode`, `EdgeExpandsOn`, a `consolidated_memory_created`
  `GraphSyncEventType`) — these are **new code in `graph` + `graphd`**, *not* a free reuse (§13/CG1).
- `internal/consolidated` — episode-lease poller: `episode_summary` timeline records + `consolidated_memories`
  rows; pivotal-turn markers; retention/age-tier **recommendations**; retrospective boundary correction;
  **generation-monotonic, LLM-split-brain-free** re-consolidation.
- `meta.Store` extension: `BumpReinforcement` (dedup-windowed, §7) + a `ConsolidatedStore` writer (the
  single-tx "consolidated row + outbox event + `consolidation_status`" pattern — **new**, like Phase 4's
  per-domain writers, not Phase 3's extraction-coupled `WriteExtraction`).
- `internal/retrieval` extension: unify the Phase-4 read paths into the normalized `Evidence` shape; new
  `Causal`/`Belief`/`Graph` reader ports; first-class normalized `timeline_window`/`conversation_replay`/
  `episode_replay`; the two compositions `timeline_diff` and `iterative_evolution_retrieval`; **`Tombstoned`
  handled on every path.**
- Cursor + typed-absence machinery (§6.3) shared by every primitive.
- The retrieval-primitive gRPC/REST API (new `Retrieval` + `Reinforcement` services in the local proto), all
  bounded + cursored, **typed absence on the wire.**
- `ConsolidatedMemory` graph node/edges emitted via the outbox (graphd writes them — new `graphd` case).

### Out of scope (deferred, by decision)
- **The Query Orchestrator** (planner/controller/sufficiency/answer-context, §17.2–§17.5). External.
- **`contradiction_check` as a query** (§17.6) — needs the orchestrator's iteration; Phase 5 ships the data
  (competing active assertions + the revision log) and a primitive that returns them, not the loop.
- **Physical raw-turn compression/archival as a daemon write** (§5.4) — Phase 5 ships the age-tier *policy* +
  *recommendations* (markers + `consolidated_memories`) and exercises the optional `Tombstoner` path against
  an adapter that implements it (`mem`/`sqlledger`); engine-native compression is configured operationally.
  (§12.4 confirm.)
- **Episode merge/split as a Phase-5 boundary-correction form** — v2 scopes correction to a **boundary
  *move*** (same `episode_id`, `start`/`end` change). Merge/split (which mints *new* `episode_id`s, contract
  §6.3) needs lineage-aware consolidation retirement (§5.5, §13/M3); it is **deferred** unless §12.11 elects
  to pull it in, because it widens the blast radius of consolidation supersession.
- **GDPR / hard forgetting** — still the named non-goal (plan §1); schema must not preclude it.

---

## 2. Architecture — where each piece lives (hexagonal)

| Concern | Layer | Package |
|---|---|---|
| Consolidation orchestration + ports + lease | domain (`*d`) | `internal/consolidated` |
| Summarizer port (LLM / stub) | domain | `internal/consolidated` + `internal/consolidated/summarizer/{stub,llm}` |
| Pivotal-turn + age-tier policy | domain | `internal/consolidated` (core) |
| Retrospective boundary correction | domain | `internal/consolidated` (core) + `episode.Store` (new `MoveBoundary`) |
| `ConsolidatedStore` port + `ConsolidatedMemory` type | domain | `internal/consolidated` + `internal/memory` |
| Normalized retrieval (all strategies) + cursors | domain | `internal/retrieval` (extend) |
| New retrieval reader ports (`Causal`/`Belief`/`Graph`) | domain | `internal/retrieval` (extend) |
| Reinforcement write + promotion | domain | `internal/meta` (extend) + `internal/consolidated` (promotion) |
| `ConsolidatedMemory` graph node/edges | domain | `internal/graph` (labels/edges) + `internal/graphd` (`buildConsolidated`) |
| `consolidated_memories` adapter | driven | `internal/repo/consolidated/{mem,postgres}` |
| `meta.BumpReinforcement` / `episode.MoveBoundary` impls | driven | `internal/repo/{meta,episode}/{mem,postgres}` |
| `Retrieval`/`Reinforcement` gRPC + REST | inbound | `internal/http/{grpc,rest}` + `proto/pensieve/v1` |
| Composition | root | `internal/cli/{local,dev}.go` |

Dependencies point inward as in Phases 2–4. **No daemon imports Postgres/Neo4j/the ledger directly; no
adapter imports a `*d` package.** The `consolidated` daemon's ledger access is the existing `timeline.Store`
port (`Append`/`Resolve`/`Replay`) — and critically it uses **only those**; there is no ledger-mutate method
and Phase 5 does not add one (§5.5, §13/B3).

**Reuse boundary (the Phase-4 lesson holds, and bites again).** `consolidated` does **not** reuse
`enrichment.Store`'s job lifecycle: `JobKey` is per-`Anchor` (`enrichment.go:44`) and consolidation keys on
`episode_id` over a *recurring* unit, which the claim-once lease fights (§3.1). It uses an **episode poller +
a per-episode lease** instead. The `ConsolidatedStore` writer is **new**. And — repeating Phase-4 F1 exactly
— the claim that the graph filter "already admits `ConsolidatedMemory`" was **false**: `graphd.build()` is a
closed switch (`graphd.go:147`, `default → no-op`); projecting a consolidation needs a new event type, a new
`build` case, a new node label, and two new edge types (§13/CG1). Sized into P5-1/P5-10, not assumed free.

---

## 3. The hard part: consolidation's unit is mutable, recurring, and non-deterministically summarized

### 3.1 Idempotency via a monotonic per-episode **generation**, not a content hash (§13 B1, B2, M8)
The naïve scheme — `consolidated_memory_id = hash(episode_id, content_version)` where
`content_version = hash(members + bounds + status)` — fails three ways the v1 red-team proved:
- **B2 (non-monotonic, un-resurrectable).** Boundary corrections are *reversible* and `status` *toggles*, so a
  `content_version` **recurs**. Under supersede-never-delete + `ON CONFLICT DO NOTHING`, a recurred version's
  id already belongs to a `superseded` row, and the re-insert no-ops → the episode is left with **zero active
  consolidation** for its current state, **permanently**, and the poller churns forever.
- **B8/M8 (status thrash).** Including `status` in the version forces a second LLM run when an
  open-past-watermark episode later merely flips to `closed` with identical content.
- **B1 (intra-tx partial-unique abort).** Insert-new-active-then-supersede-old transiently holds two `active`
  rows for one `episode_id`, which the non-deferrable `consolidated_active_per_episode` partial unique index
  rejects on the INSERT statement (a partial unique index cannot be `DEFERRABLE`), and the
  `ON CONFLICT (consolidated_memory_id)` clause does **not** catch a violation on a *different* index.

**v2 scheme.** Each episode carries a monotonically-increasing `episodes.consolidation_generation`. A
**`content_signature = hash(ordered member ids + each member's `Content` as returned by `Replay` + [start,end))`**
— *excluding `status`* (§13/M8) — is used **only to decide whether a re-consolidation is needed**, never as an
id. When the current `content_signature` differs from the active consolidation's stored signature (or there is
no active consolidation), the daemon, **holding the per-episode lease** (§5.1):
1. bumps `consolidation_generation` (monotonic — a reverted content state still gets a *fresh* generation, so
   B2 cannot recur an id);
2. derives `consolidated_memory_id = DeterministicID(episode_id, generation)` — deterministic *within a
   generation attempt* so a crash-retry of the **same** generation is an `ON CONFLICT DO NOTHING` no-op (the
   heal case), but a genuine change always advances the generation;
3. writes UPDATE-old-to-`superseded` **before** INSERT-new-`active`, inside the lease, so the partial unique
   index never sees two active rows (B1).

The lease (a Postgres advisory lock / `SELECT … FOR UPDATE` on the `episodes` row) serializes concurrent
pollers (§13/M1): the prior-active row and the generation bump are read/written *inside* the lock, so two
replicas cannot both supersede `v1` into divergent `v2`/`v3`.

**Soft-close gate (unchanged, design-mandated).** Consolidation runs only on episodes that are `closed` or
open-past-the-soft-close-watermark (Phase-2 `CloseIdle` inactivity timeout, reused — §12.9). An actively
accumulating open episode is not consolidated. Because `status` is excluded from `content_signature`, the
later `closed` transition does **not** re-run the LLM unless members/bounds actually changed (§13/M8).

### 3.2 The LLM summary lives in **one** place: the ledger record (§13 B4, M2)
`content_signature` is a function of inputs; the LLM summary is **not** a function of inputs. So "same inputs"
does **not** mean "same summary" across a crash-retry. v1 stored the narrative in *both* the ledger
`episode_summary` record and `consolidated_memories.summary`, and the single-stamp rule preserved only the
*anchor*, not the *content* — yielding a split-brain (ledger has S1, projection has S2) on re-drive.

**v2: the `episode_summary` ledger record is the single source of the narrative.** The flow (§5.1) appends
the summary record ledger-first with a deterministic idempotency key; the **projection's `summary` text is
taken from the record `Append`/`Resolve` returns** (S1 on a dedup'd re-drive), **never** from this pass's
fresh LLM call. Equivalently: the summarizer runs at most once per `(episode_id, generation)`; a re-drive of
the same generation **reads the existing summary back** instead of re-running the model. Ledger and projection
cannot disagree.

### 3.3 Five heterogeneous read paths must become one normalized, bounded, cursored shape
The plan's "formalize" is **real adapter + cursor code**, not a wrapper: the paths return five different types
(`[]causal.Link`, `[]belief.Assertion`, `[]belief.Revision`, `[]memory.Anchor`, `[]*memory.TimelineRecord`),
the retriever has no causal/belief/graph collaborator (`retriever.go:46`), nothing paginates, and **every path
must now branch on `ResolveTombstoned`** (Phase 5 introduces retention tombstones that live retrieval can hit
— §13/M4). Sized as P5-6/P5-7.

---

## 4. Schema — migration `005_consolidation` (Postgres `MetadataStore`)

Every row holds the **`Anchor`** (id `TEXT`, `ts_micros` `BIGINT`), no denormalized membership `episode_id`
in projections (contract §6), no SQL-join to the ledger.

### 4.1 `consolidated_memories` — generation-keyed, supersede-never-delete (design §5.1, §16.3; §13 B1/B2)
```sql
CREATE TABLE IF NOT EXISTS consolidated_memories (
    consolidated_memory_id UUID        PRIMARY KEY,     -- DETERMINISTIC = id(episode_id, generation) — NOT content
    episode_id             UUID        NOT NULL,         -- the consolidation UNIT's identity (not a membership
                                                          -- pointer — this row IS episode E's gen-N summary; §4.1 note)
    generation             INTEGER     NOT NULL,         -- monotonic; a reverted content state still advances it
    participant_id         UUID        NOT NULL,         -- hard isolation boundary, mandatory on every read
    conversation_id        UUID        NOT NULL,
    content_signature      TEXT        NOT NULL,         -- hash(members + Content + bounds); EXCLUDES status (M8);
                                                          -- used ONLY to detect change, never as an id
    summary_record_id      TEXT        NOT NULL,         -- the episode_summary ledger record (the summary's SOLE home)
    summary_ts_micros      BIGINT      NOT NULL,
    topics                 TEXT[]      NOT NULL DEFAULT '{}',
    pivotal_record_ids     JSONB       NOT NULL DEFAULT '[]',  -- [{record_id, ts_micros}] full Anchors (§5.3)
    retention_tier         TEXT        NOT NULL DEFAULT 'recent', -- recent|medium|old (§16.4) — a RECOMMENDATION
    status                 TEXT        NOT NULL DEFAULT 'active',  -- active | superseded (never deleted, §16.4)
    superseded_by_id       UUID,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- At most one ACTIVE consolidation per episode. Non-deferrable partial unique index ⇒ uniqueness is checked
-- per-statement, so the writer MUST UPDATE old→superseded BEFORE INSERT new→active, inside the lease (§5.1/B1).
CREATE UNIQUE INDEX IF NOT EXISTS consolidated_active_per_episode
    ON consolidated_memories (episode_id) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS consolidated_by_participant
    ON consolidated_memories (participant_id, conversation_id, created_at);
CREATE INDEX IF NOT EXISTS consolidated_pending_promotion
    ON consolidated_memories (retention_tier, created_at) WHERE status = 'active';
```
`consolidated_memory_id = DeterministicID(episode_id, generation)` (namespaced UUIDv5, the Phase-4 convention).
A crash-retry of the *same* generation is `ON CONFLICT (consolidated_memory_id) DO NOTHING`; a real change
advances `generation` → a fresh id, so a reverted content state never collides with the superseded row (B2).
`content_signature` is a **wide collision-resistant hash (SHA-256, full width)**; a signature collision is
logged as an anomaly, never silently treated as "unchanged" (§13/M-a).

> **Why `consolidated_memories.episode_id` is allowed while projections may not denormalize membership.** Here
> `episode_id` is the **identity of the consolidation unit** (this row *is* episode E's gen-N summary), not a
> "which episode does record R belong to" pointer. On a boundary move the consolidation is *re-run* and a new
> generation supersedes the old; the column is never stale-but-trusted. Same exception that lets
> `episodes.episode_id` exist.

### 4.2 `episodes` correction/lineage columns (design §8.4, §21.2; contract §3.5)
```sql
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS consolidation_generation INTEGER NOT NULL DEFAULT 0;  -- §3.1 monotonic
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS corrected_at             TIMESTAMPTZ;
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS correction_count         INTEGER NOT NULL DEFAULT 0;
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS superseded_by_episode_id UUID;  -- reserved for merge/split lineage (OUT
                                                                              -- of scope this phase; column only, §5.5)
```
Boundary **move** (in scope) is a pure `episodes` UPDATE of `start_time`/`end_time`/`start_record_id`/
`end_record_id` (+ `corrected_at`, `correction_count++`). A genuinely new `episode.Store.MoveBoundary` is
needed — the existing `Update` does not persist `start_*` (verified, `episode/store.go`). Merge/split (new
`episode_id`s) is deferred (§1, §5.5).

### 4.3 New record types + FieldKind
```go
RecordTypeConsolidatedMemory RecordType = "consolidated_memory_created" // design §5.1
RecordTypeEpisodeReassigned  RecordType = "episode_reassigned"          // §5.5 append-only correction audit
// internal/memory/freshness.go — a fourth typed-absence kind (§13/M4):
FieldAbsentTombstoned FieldKind = iota+... // the field's record was retention-tiered out (≠ pending, ≠ N/A)
```

### 4.4 No `processing_state` migration; per-**episode** consolidation status (§13/M9)
`processing_state.consolidation_status` (default `not_started`) and `retrieval_reinforcement_count` (default 0)
already exist (migration 001). v2 **does not** fan-out-flip `consolidation_status` across every member record
inside the consolidation tx — for a long episode that is a thousands-row UPDATE that holds locks against
causald/beliefd's per-record writes (§13/M9). Instead consolidation status is **episode-level**: tracked on
the `consolidated_memories` row (an episode with an `active` row whose `content_signature` == the episode's
current signature is "consolidated"; otherwise "pending/stale"). The only `processing_state` change is the
partial index used by reconciliation:
```sql
CREATE INDEX IF NOT EXISTS processing_state_consolidation_pending
    ON processing_state (ts_micros) WHERE consolidation_status = 'pending';
```
Per-record `consolidation_status` is reserved for a possible future per-record consolidation signal; Phase 5
freshness for consolidation is reported at the **episode level** (§6.1).

---

## 5. `internal/consolidated` — episode-lease summarizer

### 5.1 Lifecycle — leased, generation-monotonic, UPDATE-before-INSERT, ledger-single-source
Poll `episodes` (per participant) for episodes `closed` or open-past-watermark whose current
`content_signature` ≠ the active consolidation's signature (or none). For each, **acquire the per-episode
lease** (advisory lock / `FOR UPDATE` on the `episodes` row, §13/M1) and, inside it:

1. Replay members (`TimelineStore.Replay(participant, conversation, [start,end))`, conversation-scoped),
   compute `content_signature` (members + `Content` + bounds; **status excluded**, §3.1/M8). If it equals the
   active row's signature, **release and skip** (no-op — covers the open→closed flip).
2. Bump `episodes.consolidation_generation` → `g`; `cmID = DeterministicID(episode_id, g)`.
3. **Append the `episode_summary` record ledger-first**, `IdempotencyKey = hash(episode_id, g, "summary")`,
   write-once `episode_id = E`. **Resolve the returned anchor and read its content back as the canonical
   summary** (so a dedup'd re-drive uses the original narrative, never a fresh LLM output — §3.2/B4). Run the
   LLM only when the append was *new* (not a dedup). Also append the `consolidated_memory_created` record.
4. **One Postgres tx** (new `ConsolidatedStore.WriteConsolidation`): **UPDATE the prior `active` row →
   `superseded` + `superseded_by_id = cmID` FIRST**, then **INSERT** the new row `active`
   `ON CONFLICT (consolidated_memory_id) DO NOTHING` (B1 ordering); emit the
   `consolidated_memory_created` `graph_sync_event` (§5.6). The writer owns no per-record status fan-out (§4.4).
5. Release the lease.

**Crash heal, re-open-safe (§13/B4, M2).** A crash between (3) and (4), *episode unchanged*: the re-poll reads
the same signature, the same generation is re-derivable from the unchanged `episodes.consolidation_generation`
(the bump in step 2 is committed only with the lease; on a pre-commit crash the generation didn't advance, so
the retry re-bumps to the same `g`+1 deterministically — **the generation bump and `cmID` derivation are part
of the leased, replayable prefix**), the ledger append dedups (S1 preserved), the tx completes. A crash where
the episode **re-opened** before the re-poll: the abandoned generation `g` left an orphaned `episode_summary`
record in the ledger with **no** `consolidated_memories` row. That is handled by §5.1a, not ignored.

### 5.1a Orphaned / superseded `episode_summary` records must not surface as phantom evidence (§13/M2)
Every (re-)consolidation appends a *new* `episode_summary` record (the ledger is append-only; superseded
versions are never deleted). So after *k* generations, *k* `episode_summary` records for E exist, and an
abandoned generation leaves one with no projection row. These are real timeline records inside `[start,end)`,
so a naïve `episode_replay`/`timeline_window` would surface **all** of them, with the "active" flag living only
in the projection.

**v2 rule:** `episode_replay` and any timeline read that includes `episode_summary` records **filters them to
the one `summary_record_id` named by the episode's `active` `consolidated_memories` row**; superseded and
abandoned-generation summary records are suppressed from normalized evidence (they remain in the ledger as
history, retrievable only by explicit ledger replay). A **ledger→projection reconciliation** sweep (a new
audit, symmetric to the contract's projection→ledger orphan auditor §1.3) flags abandoned-generation summary
records above the retention horizon. Raw turns are never affected.

### 5.2 Summarization (design §16.1–§16.3) — LLM, stub-first, **run at most once per generation**
The `Summarizer` port takes ordered members + the prior (superseded) consolidation + the episode's causal
links and assertions (§16.2) → `{summary, topics, pivotal_record_ids, retention_recommendation}`. `make local`
uses a **deterministic extractive stub** (zero-dep); `make dev` uses the LLM behind the same port. Per §3.2 it
runs **at most once per `(episode_id, generation)`** — a re-drive reads the existing summary back. This is the
5th model-capable stage; cost mitigation is episode-unit batching + the soft-close gate + the
status-excluded-from-signature rule (no spurious re-runs, §13/M8).

### 5.3 Pivotal-turn identification (design §15.3, §16.3)
Pivotal turns (decisions, corrections, goal completions, turns in causal links / supersessions) are stored as
`consolidated_memories.pivotal_record_ids` (full Anchors). They drive medium-tier retention (§5.4) and are
**never tombstoned** (§5.4) — including when pivotal to *any* episode, not just this one (§13/M4).

### 5.4 Retention / age-tier policy — recommendations + globally-safe tombstoning (design §16.4; §13/M4)
`retention_tier` ∈ {recent (full fidelity), medium (summary + pivotal turns), old (distilled +
consolidated)}. Phase 5 ships the **recommendation + markers** and exercises the optional
`timeline.Tombstoner` path (implemented by `mem`/`sqlledger`) as a tested capability; engine-native
compression stays operational (§1). **Tombstone eligibility is a global participation check, not
episode-local:** a raw turn is tombstone-eligible only if it is **non-pivotal in *every* episode**, **not the
`target` of any causal link**, and **not the `evidence_anchor` of any active assertion** — otherwise
tombstoning it would break `causal_chain_replay`/`belief_state_resolution`, which `Resolve` those anchors.
Raw turns are **never deleted** (§16.4). The orphan auditor's "fail only above the retention horizon" rule
(contract §3) lets tombstoning and integrity coexist.

Because tombstoned anchors *can* appear mid-result in live retrieval, **every retrieval path branches on
`ResolveTombstoned`** and emits a typed `FieldAbsentTombstoned` evidence slot (§4.3/§6.1) — the snippet is
absent-because-tiered, distinct from absent-pending (§13/M4). A path that silently dropped a tombstoned hop
(breaking a "why" chain with no signal) is a bug.

### 5.5 Retrospective boundary **move** — pure `episodes` update, **no ledger mutation** (contract §6.2; §13/B3)
A boundary move re-runs the `content_signature` check (§5.1) → re-consolidates (new generation supersedes the
prior). Membership for **raw turns is derived** (contract §3.5), so a moved boundary is reflected at read time
with **zero projection backfill** — the contract's payoff, realized.

**Synthetic records keep their write-once `episode_id` — Phase 5 does NOT mutate the ledger (§13/B3).** The
contract (§6.2) froze synthetic `episode_id` as *"explicit, write-once, never-backfilled,"* and `TimelineStore`
has no mutate method (and QuestDB cannot update-by-id). v1's "bounded backfill of synthetic records'
`episode_id`" contradicted the contract and targeted a nonexistent operation. v2 instead:
- Appends an **append-only `episode_reassigned` audit record** (`IdempotencyKey = hash(record_id, old_episode,
  new_episode)`) naming `{record, old_episode, new_episode, corrected_at}`.
- **Read-time derivation:** where a read needs a synthetic record's *current* episode (e.g. `episode_replay`
  deciding whether an old `causal_link_created` marker belongs), it consults the **reassignment log** (the
  set of `episode_reassigned` records for the conversation), exactly as raw-turn membership is derived — never
  a physical rewrite.
- Cross-episode causal links are surfaced via `causal_chain_replay`, not `episode_replay` (the Phase-4 §6.5
  stance — unchanged).

**Merge/split** (new `episode_id`s, contract §6.3) is **out of scope** (§1): consolidation supersession is
keyed per-`episode_id`, so merging E1+E2→E3 would strand E1/E2's `active` consolidations (§13/M3). The
`superseded_by_episode_id` column (§4.2) reserves the lineage hook; retiring merged-away consolidations is a
follow-on (§12.11).

### 5.6 Retrieval-based promotion (design §15.2) + graph projection (the §13/CG1 new code)
A record/episode/claim whose `retrieval_reinforcement_count` (bumped by §7) crosses a **rate-based** threshold
(§7/§13/M6) is promoted: `priority='urgent_enrichment'` (cold-path causal / deeper extraction re-examine it)
and full-fidelity retention. Promotion is bounded by a **per-cycle promotion budget** (§13/M6) so a
double-counted reinforcement storm cannot promote an unbounded batch into expensive LLM re-enrichment.

The graph gets a `ConsolidatedMemory` node + `belongs_to_episode` (to the `Episode` node) +
`expands_on` (to pivotal turns / the superseded memory) edges via the **outbox** (graphd writes it — Phase-4
single-writer §5.1). This requires **new code** (§13/CG1, not free reuse): a `consolidated_memory_created`
`GraphSyncEventType`, a `graphd.build()` case + `buildConsolidated`, a `graph.LabelConsolidatedMemory`, and
`graph.EdgeBelongsToEpisode`/`EdgeExpandsOn`.

---

## 6. The retrieval-primitive API (Pensieve's contract to the external orchestrator)

### 6.1 The normalized evidence shape (design §17.8) + the four typed-absence kinds
`retrieval.Evidence` gains the §17.8 fields, all `FieldState`-wrapped:
```go
type Evidence struct {
    // ... existing (Anchor, Source, RecordType, Snippet, SemanticScore, EpisodeID, Freshness) ...
    CausalRole     memory.FieldState[string]    // causal_chain_replay
    BeliefStatus   memory.FieldState[string]    // belief_state_resolution (mode-dependent meaning — §6.2)
    GraphRelations memory.FieldState[[]string]  // graph_to_timeline
}
```
`FieldState` now has **four** kinds: `Present`, `AbsentNotApplicable`, `AbsentPending`, **`AbsentTombstoned`**
(§4.3/§13/M4). `ProjectionFreshness` gains **`Consolidation`** — reported at the **episode level** (an episode
with newer-than-`active`-consolidation members reads `pending`, §4.4/§13/M-c), not a per-record column, since a
consolidated-memory read is a per-episode projection.

`EpisodeID` is resolved at read time; across paginated pages a concurrent boundary move can yield a different
`EpisodeID` for the same record on a later page (documented lag, §13/M-b — the cursor may stamp a
membership-as-of snapshot time to make a run self-consistent).

### 6.2 Unify the Phase-4 read paths into `retrieval` (new reader ports; `Tombstoned` handled)
```go
type CausalReader interface { Chain(ctx, seed memory.Anchor, opts causal.ChainOptions) ([]causal.Link, error) }
type BeliefReader interface {
    Current(ctx, participantID uuid.UUID, subject string) ([]belief.Assertion, error)
    AsOfValidTime(ctx, participantID uuid.UUID, subject string, t time.Time) ([]belief.Assertion, error)
    AsKnownAt(ctx, participantID uuid.UUID, subject string, k time.Time) ([]belief.Revision, error)
}
type GraphReader interface { GraphToTimeline(ctx, q graph.Query) ([]memory.Anchor, error) } // graph.Query, not GraphQuery
```
Each method resolves source anchors through `TimelineStore.Resolve`, **branching on `Found` /
`Tombstoned` / `Missing`**: `Found` → evidence; `Tombstoned` → an evidence slot with
`Snippet = AbsentTombstoned` (the anchor and its role still surface, so a chain isn't silently broken);
`Missing` → dropped (with an above-horizon orphan signal). Concretely:
- `causal_chain_replay`: `Chain` → resolve each `Link`'s `Source`+`Target`, `CausalRole = Present(linkType)`,
  ordered in time order (§18.2).
- `graph_to_timeline`: `GraphToTimeline` → resolve anchors; `GraphRelations = Present(edgeLabels)`.
- `belief_state_resolution(mode)` — **per-mode semantics are explicit (§13/M7)**, because the three modes are
  not interchangeable:
  - `current` / `historical-valid-T`: from `[]belief.Assertion`; `Snippet` = the assertion's current
    `subject/predicate/object`; `BeliefStatus = Present(assertion.status)`; **one item per active/covering
    assertion**.
  - `as-known-at-K`: from `[]belief.Revision`; `Snippet` = the revision's **snapshot triple** (the belief *as
    it was known at K*, not the now-resolved ledger turn — that would re-introduce a split-brain);
    `BeliefStatus = Present(revision.new_status as of K)`; **one item per revision** — so `limit` counts
    *revisions* in this mode, which the response documents (cardinality differs by mode, §13/M7).

`retrieval.Config` gains `Causal`/`Belief`/`Graph` (narrow read ports), keeping the retriever the composition
seam; the `*d` packages stay unaware of each other.

### 6.3 Bounded + cursored + typed-absence (the API contract — plan §8; §13/M5)
- **Bounded:** mandatory `limit`; mandatory `max_depth` on the recursive primitives (`causal.ChainOptions.MaxDepth`
  is already non-optional, `causal/store.go:88`) — the unbounded call is not expressible.
- **Cursored — two shapes, NEITHER carrying a client-held visited set (§13/M5):**
  - *Ordered scans* (`timeline_window`, `conversation_replay`, `episode_replay`, `semantic_to_*`): an opaque
    **keyset cursor on `(ts_micros, record_id)`** (total order, contract §2.4) — stable under concurrent
    appends, no dup/skip.
  - *Causal walk:* the cursor is a **small keyset** = `{seed, last-returned link's deterministic id, depth}`;
    each page **recomputes the `max_depth`-bounded walk and resumes after the cursor's link** (cost is bounded
    by `max_depth`×`limit`, the §12.8 "recompute" option, now chosen). The frontier/visited set stays
    **server-local per page**, never serialized into the token — v1's "encode the visited set in the opaque
    cursor" blows past header limits and grows O(n²) on cyclic graphs (§13/M5). The cursor is opaque and a
    cross-strategy cursor is rejected.
- **Typed absence:** `AbsentNotApplicable` (field not in this strategy) vs `AbsentPending` (projection lag) vs
  `AbsentTombstoned` (retention-tiered) — the caller never guesses why a field is null (contract §5.2 + M4).

### 6.4 Strategy → endpoint → backing read path (design §17.7)
| §17.7 strategy | Endpoint | Backing path | New in P5 |
|---|---|---|---|
| `timeline_window` | `RetrieveTimelineWindow` | `Window` / `RangeAround` + normalize | normalize + cursor |
| `conversation_replay` | `RetrieveConversationReplay` | `Replay` + normalize | normalize + cursor |
| `episode_replay` | `RetrieveEpisodeReplay` | `episodes` → `Replay` (active-summary filter §5.1a; old/compressed → summary §18.1) | normalize + cursor |
| `semantic_to_timeline` | `RetrieveSemanticToTimeline` | `SemanticToTimeline` (P2) | cursor |
| `semantic_to_episode_replay` | `RetrieveSemanticToEpisode` | `SemanticToEpisode` (P2) | cursor |
| `graph_to_timeline` | `RetrieveGraphToTimeline` | §6.2 | normalize + cursor |
| `causal_chain_replay` | `RetrieveCausalChain` | §6.2 | normalize + cursor |
| `belief_state_resolution` | `RetrieveBeliefState` | §6.2 (mode param) | normalize + cursor |
| `timeline_diff` | `RetrieveTimelineDiff` | new composition §6.5 | NEW |
| `iterative_evolution_retrieval` | `RetrieveEvolution` | new composition §6.5 | NEW |

`RangeAround` (Phase-1 carry-forward) is exposed, backing `timeline_window`'s "records around this moment".

### 6.5 The two new compositions
- **`timeline_diff`** — between two anchors/ranges for a participant/subject, return what *changed*: appended
  records (`Window` diff), assertions whose status transitioned (`belief_state_resolution(as-known-at)` at both
  K's), new causal links. Bounded/cursored.
- **`iterative_evolution_retrieval`** (design §18.4) — temporally-separated evidence windows for a topic:
  `semantic_to_episode` (chronologically ordered) + `belief_state_resolution(as-known-at)` +
  `causal_chain_replay(revision/refines)`. **One bounded pass** returning the evolution windows; Pensieve does
  **not** run the orchestrator's iterative loop (§17.3) — "iterative" names the evidence shape, not a control
  loop on Pensieve's side.

### 6.6 What Pensieve does NOT implement (the seam — plan §1, design §17.2–§17.5)
No planner/classifier, no iterative retrieval controller, no context-sufficiency evaluator, no answer-context
builder, no `contradiction_check` loop. The in-repo exit harness (§9) proves the primitives compose; it is not
shipped.

---

## 7. Reinforcement write API (design §17.9) — dedup-windowed, decay-aware, budgeted

```go
// BumpReinforcement increments retrieval_reinforcement_count for each anchor, recording the signal kind.
// It is dedup-windowed: a (anchor, signal) seen within window D is NOT re-counted, so an at-least-once retry
// of a whole answer's evidence batch does not inflate salience (§13/M6).
BumpReinforcement(ctx context.Context, anchors []memory.Anchor, signal string, atMicros int64) error
```
Signals (design §17.9): `retrieved`, `included_in_context`, `cited_in_answer`, `used_for_belief_resolution`,
`used_for_causal_chain`, `used_for_consolidation`. **v2 changes vs v1's pure at-least-once:**
- **Bounded-window dedup** on `(anchor, signal)` (window `D`, e.g. the ingest idempotency `W`=1h) absorbs
  retry storms cheaply — far cheaper than the false promotions a retried batch-bump would trigger (§13/M6).
- **Promotion is rate-based, not cumulative** (§5.6): the threshold is "retrievals per rolling window," and a
  **decay/half-life** prevents a long-lived record from inevitably crossing a fixed cumulative count and
  making `urgent_enrichment` universal (signal degradation, §13/M6).
- **Per-cycle promotion budget** caps how many records the consolidation poll promotes into LLM re-enrichment,
  breaking the promotion→re-enrich→more-participation→more-retrieval feedback loop (§13/M6).

This remains "store first, decide salience later" (design §15, §17.9) — salience emerges from *use*, now
without an unbounded cost tail.

---

## 8. gRPC/REST surface — `Retrieval` + `Reinforcement` services (local proto)

Per the Phase-1 decision (in-repo protos, migrate later), add a **`Retrieval` service** and a
**`Reinforcement`** rpc to `proto/pensieve/v1/pensieve.proto`. The wire `Evidence` mirrors §6.1 with **typed
absence on the wire**: each optional field is `oneof {present | absent_not_applicable | absent_pending |
absent_tombstoned}` (or a value + an `absence` enum) so a JSON/proto consumer sees the same four-state
distinction the Go `FieldState` carries (a null that doesn't say *why* is a contract violation). Every request
carries `participant_id`, `limit`, the relevant bound (`max_depth`), and an opaque `cursor`; every response
carries `[]Evidence` + `next_cursor` (empty when exhausted). REST mirrors each rpc (`/v1/retrieve/{strategy}`,
`/v1/reinforcement`). `RangeAround` is added (Phase-1 carry-forward).

---

## 9. Testing (signal-first)

**Shared contract suites:**
- `consolidatedtest` (`ConsolidatedStore` mem + postgres): **generation-monotonic idempotency** (re-drive of
  the same generation = no-op; a changed-then-reverted content state advances generation and does **not**
  collide with the superseded row — §13/B2 regression); **UPDATE-before-INSERT** (re-consolidation under the
  partial unique index succeeds, never aborts — §13/B1 regression, real Postgres); supersede-never-delete (old
  row stays, `status=superseded`, `superseded_by_id` set; its content unchanged); active-per-episode
  uniqueness under concurrent leased pollers (§13/M1).
- `meta`/`episode` extensions: `BumpReinforcement` dedup-window (a re-bump within `D` does not double-count —
  §13/M6); `MoveBoundary` updates `start_*`/`end_*` without touching membership-derived projections.

**`consolidated` behavioral tests:**
- Closed episode → `episode_summary` **and** `consolidated_memory_created` appended ledger-first, then the
  Postgres row + outbox event.
- **Re-open monotonicity (§13/B2):** consolidate E (gen 1, active); unchanged re-poll → no-op (same signature);
  add a turn → re-consolidate gen 2, supersede gen 1; **revert** (reassign the added turn away) → gen 3 active
  (NOT a resurrected gen-1 row), exactly one active row throughout.
- **LLM split-brain heal (§13/B4):** crash between ledger append and Postgres tx with a *non-deterministic*
  stub that returns S2≠S1 on retry → the projection's `summary` equals the ledger record's S1 (read-back), not
  S2; `summary_record_id` and the projection narrative agree.
- **Orphaned summary suppression (§13/M2):** a crash+re-open leaves a gen-1 `episode_summary` with no
  projection row; `episode_replay` surfaces only the active gen's summary; superseded/abandoned summary
  records are suppressed from normalized evidence; the ledger→projection reconciliation flags the orphan.
- **Soft-close gate**; **status-excluded signature** (open→closed flip with identical content does **not**
  re-run the LLM — §13/M8); **pivotal turns** flagged (full Anchors).
- **Boundary move (§13/B3):** a move is a pure `episodes` UPDATE; a semantic vector and an assertion whose
  source falls in the moved span are **not** backfilled (membership derived) — `semantic_to_episode` reflects
  the new boundary with **zero projection writes**; a synthetic `causal_link_created` in the moved span gets an
  **append-only `episode_reassigned`** record and **no ledger mutation**; the consolidation re-runs (new gen).
- **Tombstoning (§13/M4):** an `old`-tier consolidation marks a globally-non-participating non-pivotal raw
  turn tombstone-eligible; a turn that is a causal `target` / assertion evidence / pivotal-in-another-episode
  is **not** eligible; a `Tombstone`d anchor `Resolve`s `Tombstoned`; **no raw turn is ever deleted**.

**Retrieval-primitive tests:**
- Normalization + four-state absence: each strategy's §17.8 field `Present`, others `AbsentNotApplicable`; a
  not-yet-enriched field `AbsentPending`; **a tombstoned-anchor hop surfaces `AbsentTombstoned`, not dropped**
  (§13/M4) — asserted on `causal_chain_replay` specifically (the chain isn't silently broken).
- Bounded + cursored: `causal_chain_replay` not callable without `max_depth`; the causal cursor is a **small
  keyset** and a deep/cyclic chain's cursor stays bounded in size across pages (§13/M5); keyset scan cursor
  no-dup/no-skip under concurrent append; opaque + cross-strategy reject.
- **`belief_state_resolution` per-mode semantics (§13/M7):** `current` returns active-row content/status;
  `as-of-T` the covering immutable row; `as-known-at-K` the **snapshot triple** with as-of-K status, and
  `limit` counts **revisions** in that mode (asserted).
- **The four §18 flows** via the in-repo orchestrator stand-in (§18.1 semantic→episode_replay; §18.2
  semantic→causal_chain; §18.3 belief current; §18.4 evolution).

**Reinforcement + promotion:** dedup-windowed bump; rate-based threshold crossing flips `priority` within the
**per-cycle budget** (§13/M6); no promotion feedback runaway in a loop test.

**graphd consolidation projection (§13/CG1):** a `consolidated_memory_created` event drains into a
`ConsolidatedMemory` node + `belongs_to_episode`/`expands_on` edges carrying full anchors (a `default`-case
no-op would be a failure); multi-hop gated behind testcontainers Neo4j (skipped in `make local`).

**Postgres/Neo4j adapters:** `//go:build integration` + testcontainers (CI/`make dev`, skipped local). The
partial-unique-ordering, generation-monotonic, and single-source-summary tests run against real Postgres.
**sqlite adapters:** deferred (mem covers local), flagged.

---

## 10. Risks & mitigations

- **Consolidation idempotency over a mutable, recurring, non-deterministically-summarized unit (the defining
  risk; v1's four BLOCKERs).** Mitigated by the four v2 invariants: **monotonic generation** ids (not
  content-derived → no un-resurrectable recurrence, §13/B2), **UPDATE-before-INSERT under a lease** (no
  partial-unique abort / lost update, §13/B1+M1), **ledger-single-source summary** (no LLM split-brain,
  §13/B4+M2), **status excluded from the signature** (no thrash, §13/M8). These are mandated before P5-2/P5-3.
- **Boundary correction contradicting the frozen contract (§13/B3).** v1 mutated the append-only ledger. v2
  **never mutates the ledger**: derived membership for raw turns + an **append-only `episode_reassigned`**
  audit + read-time derivation for synthetics. Contract §6.2 stays intact.
- **Tombstoning load-bearing turns / un-typeable tombstones (§13/M4).** Mitigated by **global participation
  eligibility** + a new **`AbsentTombstoned`** FieldKind + every retrieval path branching on `Tombstoned`.
- **Unbounded causal-walk cursor (§13/M5).** v1 serialized the visited set into the client token (O(n²), header
  blow-up on cyclic graphs). v2 uses a **small keyset + per-page bounded recompute**, frontier server-local.
- **Reinforcement cost runaway (§13/M6).** Mitigated by **bounded-window dedup** + **rate-based, decaying**
  promotion + a **per-cycle promotion budget** — the counter inaccuracy is cheap, the LLM re-enrichment it
  triggers is not.
- **False graph-filter reuse (§13/CG1 — the Phase-4 F1 pattern, again).** "Admits `ConsolidatedMemory` without
  change" was false (`graphd.build()` no-ops unknown events). v2 sizes the **new** event type + `build` case +
  node label + two edge types into P5-1/P5-10.
- **LLM fan-out — consolidation is the 5th model stage (plan §9).** Mitigated by episode-unit batching (one
  call per generation, read-back on re-drive), the soft-close gate, status-excluded signature, and a per-stage
  cost budget; `make local` runs a deterministic stub.
- **Retention vs never-delete (§16.4).** Recommendations + tombstones, not daemon deletion; pivotal/global
  turns never tombstoned; orphan auditor fails only above the retention horizon (contract §3).
- **Merge/split lineage (§13/M3) deferred.** Boundary *move* only this phase; the `superseded_by_episode_id`
  column reserves the hook so pulling merge/split in later doesn't re-migrate (§12.11).

---

## 11. Beads (signal-first TDD)

- **P5-1** migration `005` (`consolidated_memories` **generation-keyed** + supersede columns; `episodes`
  `consolidation_generation`/`corrected_at`/`correction_count`/`superseded_by_episode_id`;
  `consolidation_pending` index) + `RecordTypeConsolidatedMemory`/`RecordTypeEpisodeReassigned` +
  **`memory.FieldAbsentTombstoned`** + the **graph additions** (`LabelConsolidatedMemory`,
  `EdgeBelongsToEpisode`, `EdgeExpandsOn`, `consolidated_memory_created` event type).
- **P5-2** `ConsolidatedStore` (`WriteConsolidation` — **UPDATE-old-before-INSERT-new**, deterministic
  `id(episode_id, generation)` + `ON CONFLICT`, supersede-never-delete) + `consolidatedtest` + mem & postgres;
  the **partial-unique-ordering** and **generation-monotonic** regressions (§13/B1, B2).
- **P5-3** `internal/consolidated` daemon: **episode-lease poller** + soft-close gate + `content_signature`
  (status-excluded) + generation bump + `Summarizer` port + **extractive stub** + pivotal extraction +
  **ledger-single-source summary** (read-back on re-drive) + re-open/revert + split-brain heal tests (§13/B4, M1, M8).
- **P5-3a** orphaned/superseded `episode_summary` suppression in `episode_replay` + ledger→projection
  reconciliation (§13/M2).
- **P5-4** boundary **move**: `episode.Store.MoveBoundary` + pure `episodes` UPDATE + **append-only
  `episode_reassigned`** audit + read-time synthetic-membership derivation (**no ledger mutation**) +
  re-consolidation; the **no-projection-write** + **no-ledger-mutation** regressions (§13/B3).
- **P5-5** retention/age-tier: `retention_tier` recommendation + **global** tombstone eligibility +
  pivotal/causal-target/assertion-evidence exclusions + `Tombstoner` exercised (never-delete tests).
- **P5-6** retrieval normalization: `Evidence` §17.8 fields + episode-level `Consolidation` freshness +
  `Causal`/`Belief`/`Graph` reader ports + the normalized methods + **`Tombstoned` branch + `AbsentTombstoned`**
  + **per-mode belief semantics** (§13/M4, M7) + per-strategy typed-absence tests.
- **P5-7** cursor + bound machinery: keyset cursor (scans) + **small-keyset bounded-recompute** causal cursor
  (§13/M5) + mandatory `limit`/`max_depth`; concurrent-append + deep-cyclic-chain cursor-size + opaque/reject
  tests.
- **P5-8** compositions: `timeline_diff` + `iterative_evolution_retrieval` + the four §18-flow end-to-ends via
  the in-repo orchestrator stand-in.
- **P5-9** API surface: `Retrieval` + `Reinforcement` services (wire four-state absence) + gRPC handlers + REST
  gateway + `RangeAround` RPC + `cli/{local,dev}.go` wiring of `consolidated`.
- **P5-10** reinforcement + promotion + graph projection: `meta.BumpReinforcement` (dedup-windowed) +
  rate-based/decaying/budgeted promotion (§13/M6) + `graphd.buildConsolidated` + the consolidation-projection
  test (§13/CG1).

**Build → review-loop → commit.** Correctness gates: P5-2 (partial-unique ordering + generation monotonicity),
P5-3 (split-brain heal + lease), P5-4 (no ledger mutation), P5-7 (cursor bounds). Phase-exit gate: P5-8.

---

## 12. Open decisions to confirm before coding

1. **Episode-lease poller, not an `enrichment_jobs` consumer** (§2/§3.1) — confirm the per-episode advisory
   lock + monotonic generation over reusing the per-record job ledger.
2. **Consolidation freshness is episode-level, not a per-record `consolidation_status` fan-out** (§4.4/§13/M9)
   — confirm (avoids a thousands-row UPDATE contending with causald/beliefd).
3. **`belief_state_resolution` is one endpoint with a `mode` param and explicit per-mode `Snippet`/
   `BeliefStatus`/cardinality** (§6.2/§13/M7) — confirm vs three separate endpoints.
4. **Physical compression is operational, not a daemon write** (§5.4/§1) — confirm.
5. **Reinforcement is dedup-windowed + rate-based + budgeted** (§7/§13/M6) — confirm vs v1's pure
   at-least-once (which had an unbounded cost tail).
6. **`consolidated_memories.episode_id` is the unit's identity, not denormalized membership** (§4.1) — confirm.
7. **Consolidation graph edges via the outbox (graphd-written), and they are NEW code** (§5.6/§13/CG1) —
   confirm the single-writer routing and that "admit without change" is dropped.
8. **`content_signature` excludes `status` and hashes `Replay`'d `Content`** (§3.1/§13/M8, M-a) — confirm
   (no stored per-record content hash exists; SHA-256 full width; collision logged).
9. **Soft-close watermark reused from Phase 2** (§3.1) — confirm no separate consolidation watermark.
10. **In-repo orchestrator stand-in is a test harness, not a shipped component** (§6.6/§9) — confirm.
11. **Merge/split deferred; only boundary *move* in scope this phase** (§1/§5.5/§13/M3) — confirm, or pull
    merge/split (lineage-aware consolidation retirement via `superseded_by_episode_id`) into scope.
12. **A new `AbsentTombstoned` FieldKind + `Tombstoned` handling on every retrieval path** (§4.3/§5.4/§6.2/
    §13/M4) — confirm extending the contract's typed-absence vocabulary (it has three kinds today).

---

## 13. Red-team resolution log (2026-06-26)

Two adversarial reviewers ran against the v1 draft: one **grounded in the implemented Phase 0–4 code**
(verifying every "reuses X" / "X already exists" claim), one attacking **architecture correctness** (concrete
crash/duplication/ordering/consistency interleavings). The unifying root cause: **v1 carried Phase-4's
immutable-fact/deterministic-output idempotency discipline onto a mutable, recurring, LLM-summarized unit.**
Resolutions are folded in above.

**Code-grounded front:**
- **CG1 — MAJOR (Phase-4 F1 repeat: false graph-filter reuse).** v1 claimed the Phase-4 participation filter
  "already admits `ConsolidatedMemory` without change." `graphd.build()` is a **closed switch**
  (`graphd.go:147`, `default → nil,nil,nil`); there is no `ConsolidatedMemory` node label, no
  `belongs_to_episode`/`expands_on` edges, and no consolidation `GraphSyncEventType`. **Fixed:** §1/§5.6/§2 +
  P5-1/P5-10 size the new event type + `build` case + label + edges as new code; "without change" deleted.
- **CG2 — MINOR.** `graph.GraphQuery` → the real type is **`graph.Query`** (`graph/store.go:93`). Fixed in §6.2.
- **CG3 — MINOR.** Column is **`retrieval_reinforcement_count`** (`001_metadata.up.sql:11`), not
  `reinforcement_count`. Fixed in §4.4/§7.
- **CG4 — MINOR.** `content_version`'s "member content hashes" implied a stored hash; none exists
  (`record.go`). Fixed: §3.1 hashes the `Content` returned by `Replay` (computable, deterministic on append-only
  raw turns). Verified-OK claims: retriever has no causal/belief/graph port; the Phase-4 read-path signatures;
  `meta`/`episode`/enum gaps; **`Tombstoner` is implemented** (`mem`+`sqlledger`) so §5.4's "tested capability"
  holds; proto surface; `JobKey` is per-Anchor.

**Architecture-correctness front:**
- **B1 — BLOCKER (partial-unique intra-tx abort).** Insert-new-active-then-supersede-old transiently holds two
  `active` rows for one `episode_id`; the non-deferrable partial unique index aborts on the INSERT, and
  `ON CONFLICT (consolidated_memory_id)` doesn't catch a violation on the `(episode_id)` index. **Fixed (§4.1/
  §5.1):** UPDATE-old→`superseded` **before** INSERT-new→`active`, inside the lease.
- **B2 — BLOCKER (non-monotonic, un-resurrectable id).** `content_version` recurs (reversible corrections,
  status toggles); a recurred id belongs to a `superseded` row and `ON CONFLICT DO NOTHING` can't resurrect it
  → permanent zero-active state + poll churn. **Fixed (§3.1/§4.1):** id keyed on a **monotonic
  `consolidation_generation`**, never on content; `content_signature` only detects change.
- **B3 — BLOCKER (ledger-mutating backfill violates the frozen contract).** v1's "bounded backfill of
  synthetic `episode_id`" contradicts contract §6.2 (synthetics are **write-once, never-backfilled**) and
  targets a nonexistent `TimelineStore` mutate method (QuestDB can't update-by-id). **Fixed (§5.5):** no ledger
  mutation — append-only `episode_reassigned` audit + read-time derivation; merge/split deferred.
- **B4 — BLOCKER (LLM split-brain).** `content_version` is input-derived; the LLM summary is not, so a
  crash-retry writes S2 to the projection while the dedup'd ledger record keeps S1. **Fixed (§3.2/§5.1):** the
  **ledger record is the single source** of the narrative; the projection takes the summary from the resolved
  record; the LLM runs at most once per generation (read-back on re-drive).
- **M1 — MAJOR (unmanaged concurrent pollers).** Dropping the `ClaimJob` lease removed single-writer safety;
  two replicas can lost-update the lineage pointer + hit B1. **Fixed:** per-episode lease (§5.1).
- **M2 — MAJOR (orphan/phantom summary records).** Abandoned-generation + superseded `episode_summary` records
  are real ledger rows that `episode_replay` would surface; the "active" flag lives only in the projection.
  **Fixed (§5.1a):** filter to the active `summary_record_id` + a ledger→projection reconciliation. New bead
  P5-3a.
- **M3 — MAJOR (merge/split strands consolidations).** Supersession is per-`episode_id`; merge/split mints new
  ids. **Resolved by scoping:** merge/split **deferred** (§1/§5.5); boundary move only; lineage column reserved.
- **M4 — MAJOR (tombstone safety + un-typeable tombstones).** Episode-local "non-pivotal" tombstones globally
  load-bearing turns; retrieval paths don't branch on `Tombstoned`; `FieldKind` has no tombstoned state.
  **Fixed (§5.4/§6.2):** global eligibility + new `AbsentTombstoned` kind + `Tombstoned` branch on every path.
- **M5 — MAJOR (unbounded causal cursor).** Encoding the visited set in the opaque client token → O(n²) +
  header blow-up on cyclic graphs. **Fixed (§6.3):** small keyset + per-page bounded recompute; frontier
  server-local.
- **M6 — MAJOR (reinforcement cost runaway).** At-least-once double-counting triggers expensive false
  promotions; no decay → universal `urgent_enrichment`; promotion→re-enrich feedback loop. **Fixed (§7/§5.6):**
  bounded-window dedup + rate-based decaying threshold + per-cycle promotion budget.
- **M7 — MAJOR (belief-mode collapse mixes semantics).** `AsKnownAt` (snapshots, N-per-claim) vs `Current`/
  `AsOfValidTime` (current rows) don't share `Snippet`/`BeliefStatus`/cardinality meaning. **Fixed (§6.2):**
  explicit per-mode semantics; `limit` counts revisions in as-known-at mode.
- **M8 — MAJOR (status in version → double-consolidation).** Open→closed flip re-ran the LLM on identical
  content. **Fixed (§3.1):** `status` excluded from `content_signature`.
- **M9 — MAJOR (per-member fan-out flip contends).** A thousands-row `processing_state` UPDATE in the
  consolidation tx locks rows causald/beliefd write. **Fixed (§4.4):** episode-level consolidation status, no
  per-record fan-out.
- **M-a / M-b / M-c — MINOR.** Wide collision-resistant `content_signature` + logged collisions (§4.1);
  documented cross-page `EpisodeID` lag, optional membership-as-of snapshot in the cursor (§6.1); episode-level
  consolidation freshness so a re-opened episode's stale `active` memory is visible (§6.1/§4.4).

**Net effect:** v1's "formalize existing paths + reuse Phase-4 idempotency" framing was the source of every
finding. v2 adds beads **P5-3a** (orphan suppression) and **P5-10** (reinforcement/promotion/graph projection
split out), reworks the consolidation id/summary/lease/correction model end-to-end, extends the typed-absence
vocabulary, and bounds the cursor and reinforcement cost. The four BLOCKERs were corruption/stuck-state paths
on the core consolidation flow; all are resolved before P5-2/P5-3 are codable.
