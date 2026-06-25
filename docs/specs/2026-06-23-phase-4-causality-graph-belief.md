# Phase 4 — Causality, Graph Projection & Belief State

**Date:** 2026-06-23
**Status:** Scoping spec (pre-build) v2 — *hardened against a two-front adversarial red-team grounded in the
now-implemented Phase 3 code (see §13)*; the heaviest phase, ~15 beads
**Milestone:** M4 — *causal chains, Neo4j graph projection, current/historical belief*
**Source of truth:** `docs/Pensieve design v2.md` §10 (graph), §11 (causal linker), §12 (assertions/
revision), §21.3 / §21.5 (causal aggressiveness, graph scope);
`docs/specs/2026-06-16-anchor-freshness-contract.md` §6 (derived episode membership), §9 (bi-temporal
belief); `docs/specs/2026-06-18-phase-3-enrichment-substrate.md` (the substrate this phase consumes);
`docs/specs/2026-06-16-implementation-plan.md` §7.

> **Implementation status (2026-06-25 — `make local` path complete & green).** Built and unit-tested:
> migration 004 + meta stages/columns + constants + freshness fields (P4-1); the `causal` store + `causaltest`
> + `causald` (fast-path rules detector, ledger-first deterministic-id writes, cold-path Revisit healing
> out-of-order targets, bounded/cycle-safe chain replay — P4-2..P4-6, mem); the `belief` store +
> `assertiontest` + `beliefd` (extraction-gated promotion, functional-predicate supersession, bi-temporal
> reads — P4-11a/P4-12/P4-14/P4-15, mem); the `graph` store + `graphtest` + the shared `graphsync` outbox +
> `graphd` drainer (anchor invariant, §5.2a payload contract, aggregate `graph_sync_status` flip — P4-7/P4-10,
> mem). All three daemons are wired into `cli/local.go` and verified end-to-end (ingest → causal_link_created
> over REST). **Deferred (integration-gated / follow-on):** Postgres adapters for `causal`/`belief` + a
> Postgres `graphsync` outbox reader, `cli/dev.go` Phase-4 wiring (P4-1 dev); the **Neo4j** `GraphStore`
> adapter + testcontainers multi-hop suite (P4-8/P4-9); the real **LLM** causal/supersession detectors (P4-11);
> the **supersession precision/recall eval harness** (P4-13). Entity-resolution for supersession is an MVP
> string-normalization stand-in (§7.2).

> **Dependency note (corrected against implemented Phase 3 — §13/F1).** Phase 4 is the first set of
> *consumers* of the Phase 3 shared enrichment substrate (migration `003_enrichment_substrate`:
> `enrichment_jobs`, `extracted_*`, the `graph_sync_events` outbox, the empty-until-now `causal_links`). The
> red-team established the **precise reuse boundary**, because the spec's first draft overclaimed it:
> - **Genuinely reused (stage-agnostic):** the job lease/poll trio on `enrichment.Store` — `ClaimJob(JobKey{
>   Anchor, Type, ModelVersion}, …)`, `DueJobs(jobType, …)`, `ReapStaleJobs(jobType, …)`. All three already
>   take a varying job type, so `job_type='causal'`/`'revision'` ride the existing scheduler and reaper.
> - **NOT reused — must be written new:** the transactional *write* path. `enrichment.Store.WriteExtraction`
>   and `FailJob` are **hardwired to the `extracted_*` tables and to `processing_state.extraction_status`**
>   (`enrichment.go:139-160`) — they cannot write `causal_links`/`assertions`/`assertion_revisions` and they
>   flip the *extraction* freshness column. So `causald` and `beliefd` ship **new `CausalStore`/
>   `AssertionStore` adapters that re-implement the single-tx "domain rows + outbox event + correct
>   `*_status` flip + job completion" pattern** themselves. This is new plumbing modeled on Phase 3, not free
>   reuse.
>
> The honest payoff of Phase 3 is therefore: **the job lifecycle (lease/backoff/reaper/idempotent claim) and
> the outbox *table* are reused; the per-domain transactional writers are new code following the proven
> shape.** Every later "reuses Phase 3" claim in this spec means that, and only that.

---

## 1. Goal & exit criteria

Phase 3 produced one enrichment layer that *emits* structured data (`extracted_*`) and *queues* graph work
(`graph_sync_events`) but reads none of it back. Phase 4 closes the loop: it adds **temporal dependency**
(causal links), **structured relationships** (the Neo4j graph projection), and **current-vs-historical
belief** (the bi-temporal assertion index) — all three built *together* on the shared substrate, every one
of them anchored back into the timeline.

The three capabilities and their defining commitments:

1. **Causal linking is first-class** (design §11), not generic graph enrichment. It has its own retrieval
   path (`causal_chain_replay`), its own priority, and — uniquely — it relates a *later* record to an
   *earlier* one, which **breaks the forward per-item independence** every other `*d` daemon relies on
   (§3). Start conservative (§21.3): explicit back-references + obvious local continuations first; longer-
   range inference is the cold path.
2. **The graph is a projection that points back into the timeline** (design §10). Every node and edge
   carries temporal anchors (`Anchor`, `episode_id`, `timestamp_start/end`, `source_turn_id`, `confidence`)
   — **a detached node is a bug** (§10.4), enforced by an invariant test. Neo4j from day one (shared with
   another subsystem). The graph **consumes the substrate's outbox**; it does not own its own extraction
   pipeline (§10.5). Only entities/claims/decisions/relations that *participate* in episodes, causal links,
   revisions, or consolidated memories are pushed (§10.5, §21.5).
3. **Belief is bi-temporal** (contract §9). `assertions` is the mutable *current view*; the append-only
   `assertion_revisions` log is the *temporal source*, snapshotting content so the log alone reconstructs
   belief *value* over time. Supersession is tracked via `status` + `superseded_by_claim_id`, **never by
   deleting rows** (§12). `decision_time` = the `assertion_revised` timeline record's `timestamp_start`
   (one stamp, two stores).

**Phase exit (from the plan §7):** "why did X" follows causal links backward (bounded, cycle-safe) and
replays the chain in time order; a superseded preference returns the current belief in current-mode and the
old one in historical-mode read from the revision log; multi-hop graph queries are correct against Neo4j in
`make dev`. Green in `make local` (mem GraphStore single-hop + rules-only causal fast path + stub
extractor) with the Neo4j traversal suite and Postgres integration tests gated behind testcontainers in CI /
`make dev`.

### In scope (beads P4-1..P4-15)
- Migration `004_assertions`: `assertions` + `assertion_revisions`; `processing_state` extension
  (`causal_link_status`, `belief_status`; `graph_sync_status` now has a consumer).
- Neo4j schema/constraints **bootstrap** (a `migrate`-equivalent for Neo4j, **not** the SQL migration set).
- `internal/causald` — fast-path (event-driven per-record back-ref/continuation) + cold-path (time-driven
  revisit sweep), reusing `enrichment_jobs` (`job_type='causal'`); writes `causal_links` rows +
  `causal_link_created` timeline records + a `graph_sync_event`; the `causal_chain_replay` read path
  (mandatory `max_depth`, confidence threshold, cycle detection, cursored).
- `internal/graphd` — drains the `graph_sync_events` outbox into Neo4j; the `graph_to_timeline` read path;
  the **anchor invariant** (no detached node/edge); the graph-scope participation filter (§21.5).
- `GraphStore` port with the **adapter-fidelity split**: `mem` (upsert + single-hop + invariant only) vs
  `neo4j` (all traversal correctness, behind testcontainers).
- Belief writing — promote qualifying `extracted_claims` → `assertions`; supersession detection (reusing
  `enrichment_jobs` `job_type='revision'`), with a **precision/recall eval harness gate** (P4-13).
- Belief read paths: current-belief (`assertions WHERE status='active'`), historical as-of-valid-time T and
  bi-temporal as-known-at K (both from `assertion_revisions`).

### Out of scope (deferred, by decision)
- **Consolidation & the retrieval-primitive gRPC/REST API** (Phase 5). Phase 4 implements the new read
  paths as **internal read paths** in `internal/retrieval`, mirroring how Phase 2's `semantic_to_*` paths
  were built; Phase 5 formalizes them behind the bounded/cursored public API and adds `timeline_diff` /
  evolution composition. Phase 4 does *not* build the Query Orchestrator (external, per plan §1).
- **`consolidated_memories` graph nodes / `ConsolidatedMemory` participation** — that node type and its
  participation in the graph-scope filter arrive with Phase 5 consolidation. The filter is written to *admit*
  it without change.
- **Contradiction-check query** (design §17.6 `contradiction_check`) — needs the orchestrator's iteration;
  Phase 4 ships the data (competing assertions + revision log) it would read, not the query.
- **Real causal-inference / extraction *quality*.** The fast path is rules-based and ships complete; the
  cold path's long-range inference and the real extraction model are dev-only drop-ins behind the existing
  `Extractor` port (P3) — Phase 4 calibrates confidence (P4-11) but does not chase recall.

---

## 2. Architecture — where each piece lives (hexagonal)

| Concern | Layer | Package |
|---|---|---|
| Causal detection orchestration + its ports | domain (`*d`) | `internal/causald` |
| Fast-path rules (back-ref/continuation detectors) | domain | `internal/causald/detector/rules` |
| `causal_chain_replay` traversal (depth/cycle/confidence) | domain | `internal/causald` (core) |
| Graph sync orchestration + `GraphStore` port | domain | `internal/graphd` + `internal/graph` (port + node/edge types) |
| Belief promotion + supersession + bi-temporal reads | domain | `internal/beliefd` + `internal/belief` (port + types) |
| `CausalStore` / `AssertionStore` ports + substrate types | domain | `internal/causal`, `internal/belief` |
| New `meta.Stage` constants + status fields | domain | `internal/meta` (extend) |
| `assertions`/`assertion_revisions`/`causal_links` adapters | driven | `internal/repo/{causal,belief}/{mem,postgres}` |
| `GraphStore` adapters | driven | `internal/repo/graph/{mem,neo4j}` |
| Neo4j schema bootstrap | inbound | `internal/cli` (`migrate` Neo4j path) + `cli/dev.go` |
| New retrieval read paths | domain | `internal/retrieval` (extend) |
| Composition | root | `internal/cli/{local,dev}.go` |

Dependencies point inward exactly as in Phases 2–3: each new daemon declares small ports (`Consumer`,
`Resolver`, `CausalStore`, `GraphStore`, `AssertionStore`); only `internal/cli` imports concrete adapters.
**No daemon imports Neo4j, Postgres, or the ledger directly; no adapter imports a `*d` package.** Same
discipline as `enrichd`/`embedd`/`episoded`.

**What is shared with Phase 3 vs. new (the corrected reuse boundary, §13/F1).** causald/beliefd reuse the
**job lifecycle** on `enrichment.Store` — `ClaimJob` / `DueJobs` / `ReapStaleJobs`, which are stage-agnostic
(they key on `JobKey.Type` / a `jobType` arg). They do **not** reuse `WriteExtraction` / `FailJob` (hardwired
to the `extracted_*` tables + `extraction_status`, `enrichment.go:139-160`). So `CausalStore` and
`AssertionStore` are **new ports with their own single-tx write/complete/retry methods** (`WriteLinks`,
`CompleteJob`, `RetryJob`; `PromoteClaim`, `Supersede`) that own their *own* `*_status` column. New
constants to add: `enrichment.JobCausal`/`JobRevision` (`JobType` today has only `JobExtract`),
`GraphSyncEventType` values `causal_link_created`/`supersedes`/`revises` (today only the three `*_extracted`),
and the `meta.StageCausal`/`StageBelief` stages with their `statusColumn` switch arms.

> **Daemon-count decision (open, §11):** the spec proposes **three** new daemons — `causald`, `graphd`,
> `beliefd` — because they have genuinely different drive models (causald is a backward-window worker,
> graphd is an outbox drainer, beliefd is a claim-promotion worker). `beliefd` *could* fold into `enrichd`
> (it consumes `extracted_claims` and reuses `enrichment_jobs`), but its supersession step is non-local
> (compares across records) like causald, so it is cleaner standalone. Flagged for confirmation.

---

## 3. The hard part: `causald` is not a forward per-item daemon

This is the central architectural tension of Phase 4 and the reason it is the heaviest phase. Every prior
`*d` daemon (`episoded`, `embedd`, `enrichd`) processes record *R* using only *R* — forward, independent,
one queue task per record. **Causal linking relates a *later* record to an *earlier* one** (design §11.3
direction convention: `source` = later record creating the link, `target` = earlier record referenced), so
processing *R* requires reading records *before* *R*. No earlier stage needs this. The resolution
reuses the Phase 3 two-drive model rather than inventing new plumbing:

**Fast path — event-driven, per new record (low latency).** `causald` consumes the Phase-2/3 consumer-group
stream as group `"causald"` (fan-out: it sees every record alongside the others). On consume it
`Resolve`s *R*, then looks **backward** over a bounded recent window — `RangeAround(R.anchor, before=W, after=0)`
scoped to *R*'s conversation — for **explicit back-references** ("as I said earlier", quoted text, explicit
markers) and **local continuations** (topic/thread resume). This is rules-first and ships complete; an LLM
detector is a dev-only fallback behind a `BoundaryDetector`-style port, mirroring `episoded` (plan §9: LLM
only on fallback, never the per-turn default).

**Cold path — time-driven revisit sweep.** Longer-range and cross-episode links require *re-examining
records the fast path already processed* (the fast path's window cannot see them). A periodic poller sweeps
`timeline_records` in time order over a wider horizon and schedules cold-path causal jobs. This is the
"sliding-window poller" the plan describes; it is the analogue of Phase 3's `DueJobs` retry poll, but for
*new* longer-range work rather than retries.

**Out-of-order / uncommitted targets (the correctness trap — §13/F6, narrowed).** Deferral is only
well-defined when the detector resolves a reference to a **specific target Anchor that comes back `Missing`**
from `TimelineStore.Resolve` (an explicit pointer: quoted-text exact match, an embedded id). In that case the
causal job is set `pending` with backoff and re-run later, by which point *A* has landed. **A purely textual
back-reference ("as I said earlier") that names no resolvable target is NOT a deferral case** — the detector
sees no candidate in the window and legitimately concludes "no link"; there is nothing to defer against. The
B-before-A regression test therefore covers only the resolvable-pointer case, and the spec states plainly
that a textual back-reference to a record **older than the fast-path window `W`** is found by the *cold path*
(bounded horizon, §6.4), or not at all — it is not magically healed.

**The re-trigger is the `DueJobs('causal')` backoff poll, not a "window poll."** When *A* lands it is consumed
*forward* by `causald` and looks backward; it never re-examines the later *B*. The only thing that re-drives
*B*'s deferred job is the scheduler poll over `enrichment_jobs` — the same mechanism `enrichd` uses for retries
(`DueJobs`/`ReapStaleJobs`). (The v1 draft's "the window poll naturally re-converges" named a mechanism that
does not exist; corrected.)

**What is reused vs. new (§13/F1):** `causald`'s job lifecycle is `enrichment_jobs` with `job_type='causal'`,
claimed via the existing `ClaimJob`, recovered by the existing `ReapStaleJobs`, retried via the existing
`DueJobs` — those transfer unchanged. **New code:** the backward-window detector, *and* a new `CausalStore`
adapter that writes `causal_links` + the outbox event + the `causal_link_status` flip + job completion in one
transaction (Phase 3's `WriteExtraction`/`FailJob` cannot — they write the `extracted_*` tables and the
extraction status, §13/F1–F2).

---

## 4. Schema — migration `004_assertions` (Postgres `MetadataStore`)

`causal_links` is **not** recreated here — it was created empty in migration 003 (Phase 3 §4.5) and Phase 4
is its first writer. The falsifiable claim from Phase 3 — *"Phase 4 writes `causal_links` without altering
its shape"* — is **confirmed by this spec**: §4.3 writes the 003 columns unchanged. Migration 004 adds the
two belief tables and extends `processing_state`. Per the contract: every row holds the **`Anchor`** (id as
`TEXT` to match `processing_state` / 003, §4.6 of the P3 spec; `ts_micros` int64), no denormalized
`episode_id` (membership derived, contract §6), no SQL-join to the ledger.

### 4.1 `assertions` — the mutable current view (design §12.2, contract §9.2)
```sql
CREATE TABLE IF NOT EXISTS assertions (
    claim_id              UUID        PRIMARY KEY,
    timeline_record_id    TEXT        NOT NULL,        -- the Anchor id of the source record (TEXT, §4.6/P3)
    ts_micros             BIGINT      NOT NULL,        -- full source Anchor
    participant_id        UUID        NOT NULL,        -- hard isolation boundary, mandatory on every read
    -- NOTE: no episode_id column. §12.2's example denormalizes it; we DERIVE membership at read time
    -- (contract §6, Phase-3 precedent) so retrospective boundary correction needs no backfill.
    subject               TEXT        NOT NULL,
    predicate             TEXT        NOT NULL,
    object                TEXT        NOT NULL,
    confidence            NUMERIC,
    valid_from            TIMESTAMPTZ NOT NULL,        -- when the belief became true in the world
    valid_until           TIMESTAMPTZ NOT NULL,        -- +∞ sentinel (memory.MaxTime) while still true; never NULL
    status                TEXT        NOT NULL DEFAULT 'active',  -- active | superseded | invalidated
    superseded_by_claim_id UUID,                       -- set on supersession; the row is never deleted
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Current-belief lookup by entity/topic: active assertions for a (participant, subject).
CREATE INDEX IF NOT EXISTS assertions_current
    ON assertions (participant_id, subject) WHERE status = 'active';
-- Valid-time range scan for historical "as-of T".
CREATE INDEX IF NOT EXISTS assertions_valid_time
    ON assertions (participant_id, subject, valid_from, valid_until);
```
**`+∞` sentinel = `memory.MaxTime`** (the concrete `9999-12-31` timestamp already used by `episodes.end_time`
in migration 002), *not* `'infinity'::timestamptz` — for consistency with the existing episode
implementation and the single membership-predicate convention (`valid_from <= T AND T < valid_until` matches
the open case with no NULL branch, identically across stores). The contract names `'infinity'`/`max_micros`
as alternatives; we pick the one already in the repo.

**No in-place content mutation — every belief change is a NEW `assertions` row (§13/F5).** `subject`/
`predicate`/`object` on an `assertions` row are **immutable after insert**; the only columns ever UPDATEd are
`status`, `superseded_by_claim_id`, and `valid_until` (to close the interval). A `revised` belief is modeled
exactly like a `superseded` one: the old row's `valid_until` is closed, a **new** row carries the new content
with its own `[valid_from, valid_until)`. This is what makes the table-based historical read (§7.3) *always*
correct — a row's content is the content that held over its own valid interval, never a later overwrite — and
lets us delete the v1 draft's unimplementable "read the table OR reconstruct from the log depending on whether
it was mutated" disjunction (a reader had no signal to choose the branch). The `assertion_revisions` log
remains the bi-temporal *as-known-at-K* source; the `assertions` rows are a correct *as-of-valid-T* source on
their own.

### 4.2 `assertion_revisions` — the append-only temporal source (contract §9.2)
```sql
CREATE TABLE IF NOT EXISTS assertion_revisions (
    revision_id           UUID        PRIMARY KEY,
    claim_id              UUID        NOT NULL,         -- the assertion this revises (no FK needed; same store)
    participant_id        UUID        NOT NULL,
    change_type           TEXT        NOT NULL,         -- created | revised | superseded | invalidated
    -- Content snapshot AS OF this change: the log ALONE reconstructs belief VALUE over time (FD-4).
    subject               TEXT        NOT NULL,
    predicate             TEXT        NOT NULL,
    object                TEXT        NOT NULL,
    prior_status          TEXT,
    new_status            TEXT        NOT NULL,
    valid_from            TIMESTAMPTZ NOT NULL,
    valid_until           TIMESTAMPTZ NOT NULL,         -- +∞ sentinel while open
    decision_time         TIMESTAMPTZ NOT NULL,         -- = the assertion_revised timeline record's timestamp_start (§4.4)
    evidence_record_id    TEXT        NOT NULL,         -- evidence Anchor id (TEXT)
    evidence_ts_micros    BIGINT      NOT NULL,         -- evidence Anchor ts
    confidence            NUMERIC,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Bi-temporal replay: "as known at K" reads revisions with decision_time <= K, newest-relevant per claim.
CREATE INDEX IF NOT EXISTS assertion_revisions_bitemporal
    ON assertion_revisions (participant_id, subject, decision_time);
CREATE INDEX IF NOT EXISTS assertion_revisions_claim
    ON assertion_revisions (claim_id, decision_time);
```

### 4.3 `causal_links` — written here, shape unchanged from 003
Columns (created in migration 003): `causal_link_id`, `source_record_id`/`source_ts_micros` (later, full
Anchor), `target_record_id`/`target_ts_micros` (earlier, full Anchor), `participant_id`, `link_type`
(`back_reference|continuation|consequence|revision|supersession|support`), `confidence`, `evidence`,
`created_at`. Phase 4 inserts rows; the `causal_links_source` / `causal_links_target` indexes (003) back the
forward/backward chain walk. **No migration change.**

### 4.4 `processing_state` extension (rolled-up freshness)
```sql
ALTER TABLE processing_state ADD COLUMN IF NOT EXISTS causal_link_status TEXT NOT NULL DEFAULT 'pending';
ALTER TABLE processing_state ADD COLUMN IF NOT EXISTS belief_status      TEXT NOT NULL DEFAULT 'pending';
CREATE INDEX IF NOT EXISTS processing_state_causal_pending
    ON processing_state (ts_micros) WHERE causal_link_status = 'pending';
CREATE INDEX IF NOT EXISTS processing_state_belief_pending
    ON processing_state (ts_micros) WHERE belief_status = 'pending';
```
New `meta.StageCausal` / `meta.StageBelief`; `meta.ProcessingState` gains `CausalLinkStatus` / `BeliefStatus`.
**Freshness fields (§13/F13):** `retrieval.ProjectionFreshness` today carries **only** `Vector`/`Episode`/
`LagMicros` (`retrieval/evidence.go:21`) — Phase 3 never extended it. Phase 4 therefore adds **four** fields,
not three: `Extraction` and `GraphSync` (the Phase-3 leftover) plus `Causal` and `Belief`, and `freshnessFor`
is extended to read the matching `ps.*Status`. `graph_sync_status` (added empty in 003, always `pending`
through Phase 3) only starts being flipped now that `graphd` exists.

Each stage's status is owned by **one writer in one transaction**, the Phase-3 single-writer rule: the
`CausalStore` writer flips `causal_link_status` in the same tx as the `causal_links` rows + outbox event; the
`AssertionStore` writer flips `belief_status` in the same tx as the assertion/revision rows + outbox event. No
daemon makes a second `meta.Store.SetStageStatus` call for a stage it owns transactionally (the §4.4/§5.3 fix
from the Phase-3 spec — a split write strands a stage `pending` forever).

**`graph_sync_status` is per-record but a record emits *many* outbox events (§13/F8 — the freshness-lie bug).**
`enrichd` already emits up to three events per record (`entities/claims/relations_extracted`,
`enrichd.go:255`); `causald` adds a `causal_link_created` event for the *same* source record; `beliefd` adds
more. `graph_sync_status` is a single per-record column. graphd must therefore **flip it `done` only when
*no* `pending` `graph_sync_events` remain for that anchor** — an aggregate check at drain time, *not* a flip
after each event — otherwise freshness reports a record fully projected while other events for it are still
queued. graphd marks each individual outbox row `consumed` as it processes it; the per-record stage flip is a
separate "any-pending-for-anchor?" check after the upsert.

### 4.5 The single-stamp rule for `decision_time` + revision idempotency (contract §9.3 — load-bearing)
A supersession/revision is, conceptually, **one timestamp written to both stores** — but naïvely
"stamp `ts=now()`, append, then write Postgres" **double-writes on re-drive** and uses the wrong stamp
(§13/F2 BLOCKER). The corrected, ledger-first, idempotent flow:

1. **Compute a deterministic revision identity** *before* touching either store:
   `revision_key = hash(claim_id, superseding_claim_id, change_type)`. This is both the ledger
   `IdempotencyKey` of the `assertion_revised` record and the deterministic `assertion_revisions.revision_id`
   (and the `enrichment_jobs` model-version-keyed job already dedups the work itself).
2. **Append the `assertion_revised` timeline record first** (ledger-first, contract N1) with
   `IdempotencyKey = revision_key`. **Use the Anchor that `Append` *returns* as the single stamp** — on a
   dedup'd re-drive `Append` returns the *original* Anchor, so `decision_time` must be
   **`returnedAnchor.TSMicros`, not a freshly stamped local `now()`** (§13/F2). The record carries a
   write-once `episode_id` set to the **triggering (source/evidence) record's episode** — see §6.5.
3. **One Postgres tx**, all idempotent: insert the `assertion_revisions` row with that
   `revision_id`/`decision_time` **`ON CONFLICT (revision_id) DO NOTHING`**; UPDATE
   `assertions.status`/`superseded_by_claim_id`/`valid_until` for the superseded row and INSERT the new-content
   `assertions` row (deterministic `claim_id`, `ON CONFLICT DO NOTHING`, §4.1 no-in-place-mutation); emit the
   `graph_sync_event`; flip `belief_status`.

So `decision_time` is **never** an independent `now()` (it would let the log disagree with its anchor), and a
crash between the ledger append and the Postgres tx is healed by backfill **without duplication**: the
re-driven job re-appends nothing (idempotency key dedups the record), re-derives the *same* `decision_time`
from the returned Anchor, and the `ON CONFLICT DO NOTHING` inserts make the Postgres side a no-op the second
time. **The ledger's 1-hour dedup window is not the durability boundary** (§13/F2): a backfill/dead-letter
replay after the window must still not duplicate, which the deterministic `revision_id`/`claim_id` + `ON
CONFLICT` guarantee independently of the ledger window. The same deterministic-id + `ON CONFLICT` discipline
applies to `causald` (§6.1) and claim promotion (§7.1).

---

## 5. `internal/graphd` — outbox drainer, Neo4j single-writer

### 5.1 Drive model
`graphd` does **not** consume the queue. It polls the Phase-3 `graph_sync_events` outbox
(`status='pending'`, `created_at` order, its 003 partial index), upserts the described nodes/edges into the
graph, and marks each event `consumed` — the textbook transactional-outbox consumer. The outbox is populated
by *three* producers, all writing the event atomically with their own rows: `enrichd` (entities/claims/
relations from P3), `causald` (causal edges, §6), `beliefd` (claim/assertion nodes + supersedes/revises
edges, §7). `graphd` is the **single writer to Neo4j**, which is why causal links and beliefs go *through*
the outbox rather than each daemon writing Cypher — it keeps all graph-write logic, retry, and the anchor
invariant in one place and avoids three daemons holding Neo4j connections.

> **Decision (deviates from plan §7's literal "causald writes graph edges"):** causal and belief edges are
> emitted as `graph_sync_events` and written by `graphd`, **not** written to Neo4j directly by causald/
> beliefd. Rationale: single graph writer, no cross-store atomicity in causald/beliefd (they touch only
> Postgres + the ledger), reuse of the P3 outbox + its retry. Cost: a causal edge appears in the graph only
> after `graphd` drains it (projection lag, surfaced as `graph_sync` freshness) — acceptable because the
> graph is a projection and `causal_chain_replay` reads `causal_links` (Postgres), not Neo4j (§6.3).

### 5.2 The anchor invariant (design §10.4 — "a detached node is a bug")
Every node and edge `graphd` writes **must** carry `{Anchor (id + ts_micros), episode_id, timestamp_start,
timestamp_end, source_turn_id, confidence}`. The invariant is a hard assertion in `GraphStore.Upsert`: a
node/edge missing an Anchor is rejected, and the test suite asserts it on **both** adapters (the one
correctness property the `mem` adapter *does* enforce, §5.4).

**graphd cannot synthesize the invariant fields from an Anchor alone (§13/F4 — the placeholder-node trap).**
The §6.1 episode-membership predicate needs `participant_id` **and `conversation_id`** plus the timestamp; a
causal edge's endpoint arrives as just an `Anchor` (`record_id` + `ts_micros`), which carries none of those,
nor `source_turn_id`. A pure outbox-drainer has no `Resolver` and no `episodes` access (§2). So the v1 risk
note "edges create placeholder anchored nodes" was unsatisfiable — the placeholder would *be* the detached
node §10.4 forbids. **Resolution: the producing daemon puts the full invariant into the event payload.**
Because `causald`/`beliefd` have already `Resolve`d the records they link (and resolved `episode_id` via §6.1
while the records are in hand), they stamp each endpoint's `{conversation_id, turn_id, timestamp_start/end,
episode_id, confidence}` into the `graph_sync_event` payload. graphd writes nodes/edges straight from the
payload — never resolving, never doing membership — staying a pure drainer. (`episode_id` is captured at sync
time and correct for stable boundaries; Phase-5 boundary correction re-emits affected edges, the same posture
as every other projection.) The rejected alternative — give graphd its own `Resolver` + `EpisodeStore` — turns
the single-purpose drainer into a second resolver and duplicates membership logic.

### 5.2a Outbox event payload contract (per `event_type` — §13/F4)
A `graph_sync_events` row holds a *single* `(timeline_record_id, ts_micros, participant_id)` and an opaque
`payload`; `GraphSyncEvent{Type, Payload}` (`enrichment.go:111`). enrichd's payload today is only
`{"count": n}` (`enrichd.go:269`) — fine, because graphd joins enrichd's `extracted_*` rows by
`source_job_id`. But a **causal edge has two endpoints and only one fits the row's anchor**, so Phase-4 events
carry a self-sufficient payload:
- `entities_extracted` / `claims_extracted` / `relations_extracted` (enrichd, unchanged): `{"count": n}`;
  graphd resolves rows via `source_job_id`. Node label per row type; anchor = the event's single anchor.
- `causal_link_created` (causald): event anchor = the **source** (later) record; payload carries the **target
  Anchor + both endpoints' full invariant fields** (`conversation_id`, `turn_id`, `ts` span, `episode_id`) +
  `link_type` + `confidence`. Both endpoint nodes are label `TimelineRecordReference` (§10.2) — record nodes
  are **not** covered by the §5.3 entity/claim participation filter; they participate by virtue of the link.
- `supersedes` / `revises` (beliefd): claim/assertion node ids + both endpoints' invariant fields + edge type.

Every Phase-4 event is written inside the producer's job transaction, so it always has a backing
`enrichment_jobs` row to satisfy the 003 `source_job_id NOT NULL` FK.

### 5.3 Graph-scope participation filter (design §10.5, §21.5)
Not every `extracted_*` row becomes a graph node. `graphd` admits only entities/claims/decisions/relations
that **participate** in an episode, a causal link, a revision, or (Phase 5) a consolidated memory. The filter
is applied when draining the outbox; non-participating extractions stay in Postgres as `extracted_*` rows and
are simply not projected. The filter is written to admit `ConsolidatedMemory` participation without change
when Phase 5 lands.

### 5.4 `GraphStore` port + the adapter-fidelity split (plan §7 — avoids local-green/dev-red)
```go
GraphStore interface {
    Upsert(ctx, []Node, []Edge) error                     // enforces the anchor invariant on every node/edge
    GraphToTimeline(ctx, GraphQuery) ([]memory.Anchor, error)  // returns Anchors; caller Resolves against the ledger
}
```
- **`neo4j` adapter (dev/CI)** owns *all* traversal correctness: multi-hop pathfinding, `graph_to_timeline`
  over arbitrary edge patterns, Cypher. Schema/constraints (uniqueness on the Anchor key per node label,
  traversal indexes) are provisioned by a **Neo4j bootstrap step** — a `pensieve migrate` Neo4j path (and
  `cli/dev.go` startup), explicitly **not** the SQL `migrations/` set (plan §7; the SQL migration runner and
  the graph DDL are different engines).
- **`mem` adapter (local)** is scoped to **upsert + single-hop `graph_to_timeline` + the anchor invariant
  only**. It does **not** implement multi-hop traversal/pathfinding. Multi-hop and `causal_chain_replay`-
  over-graph tests are gated behind **testcontainers Neo4j** (CI + `make dev`, skipped in zero-dep
  `make local`). **If a multi-hop test ever passes under `mem`, that is the bug** — the `mem` adapter must
  not grow a hand-rolled Cypher fake that drifts from Neo4j semantics.

**Honest scope: Phase 4 *populates* the graph but has no in-phase multi-hop *reader* (§13/F10 — YAGNI risk,
accepted).** `causal_chain_replay` reads `causal_links` in Postgres (§6.3), belief reads Postgres (§7.3); the
only Phase-4 graph read is **single-hop** `graph_to_timeline`. Multi-hop traversal's first real consumer is
the Phase-5/external orchestrator. We **keep building graphd + the Neo4j adapter + the testcontainers
multi-hop suite in Phase 4 anyway**, deliberately, for three reasons: (1) the design mandates the graph
projection be *populated* and correctly anchored from this phase (§10); (2) Neo4j is shared with another
subsystem already running it, so the adapter is not speculative infrastructure; (3) the multi-hop suite is a
**readiness gate** proving the projection is traversable before the orchestrator depends on it. This is the
same accepted-YAGNI shape as Phase 3's empty `causal_links` table, and it is called out here so the
"traversal tests with no product consumer" is a *recorded decision*, not an oversight. **Alternative on the
table (§12):** defer multi-hop + the testcontainers suite to Phase 5 and ship only outbox-drain +
anchor-invariant + single-hop in Phase 4.

---

## 6. `internal/causald` — first-class causal linking

### 6.1 Lifecycle (fast path, per record) — **ledger-first, idempotent (§13/F3 + F2 BLOCKERs)**
Consumes group `"causald"`. For each task: `Resolve` *R* (skip non-`raw_turn` synthetics); `ClaimJob(JobKey{
R.anchor, JobCausal, detector_version}, …)` (reusing the P3 lease-aware CAS — idempotent redelivery and
concurrent-consumer safety come for free); run the rules detector over the backward window. For each detected
link, the write order is **ledger-first, then Postgres** — the contract's frozen N1 rule, *not* the reverse
the v1 draft coded:

1. **Append the `causal_link_created` timeline record first** (design §11.3 historical trail), with a
   **deterministic `IdempotencyKey` = `causal_link_id` = `hash(source_anchor, target_anchor, link_type,
   detector_version)`**. Re-drive after a crash re-appends nothing (dedup), and the deterministic id is also
   the `causal_links` PK.
2. **Then one Postgres tx** (a **new `CausalStore.WriteLinks` method — Phase 3's `WriteExtraction` writes the
   `extracted_*` tables and flips `extraction_status`, so it is unusable here; §13/F1**): INSERT the
   `causal_links` row(s) **`ON CONFLICT (causal_link_id) DO NOTHING`** (idempotent — 003 has no unique
   constraint beyond the PK, so the deterministic id *is* the dedup, §13/F12), INSERT the `graph_sync_event`
   (`event_type='causal_link_created'`, self-sufficient payload per §5.2a), and flip `causal_link_status='done'`
   — all owned by the `CausalStore` writer, one tx.

On **no link found** the job is still completed `done` (processed, zero links) and `causal_link_status='done'`
— `causald` owns its own job-completion write (a `CausalStore.CompleteJob`), **not** Phase 3's `FailJob`,
which flips `extraction_status` (§13/F1). On a **deferred target** (the §3 narrowed case: the reference
resolves to a specific Anchor that returns `Missing`) the job is set `pending` with backoff via a
`CausalStore.RetryJob` (again owning `causal_link_status`, not the extraction column) and re-driven by
`DueJobs('causal')`. A crash *between* step 1 and step 2 leaves an orphan `causal_link_created` record with no
`causal_links` row; it is healed because the job stays non-`done` and is re-driven (the re-append dedups, the
INSERT `ON CONFLICT` completes) — the ledger and the projection converge, never permanently disagree.

### 6.2 Direction convention (enforced in code, design §11.3)
`source` Anchor = the **later** record (the one creating the link); `target` Anchor = the **earlier** record
referenced/continued/revised/depended-on. A unit test asserts `source.ts_micros >= target.ts_micros` on
every written link — a backwards link is rejected, not silently stored.

### 6.3 `causal_chain_replay` read path (the bounded, cycle-safe walk)
Reads `causal_links` (Postgres, not the graph — §5.1 decision), walking `target ← source` backward from a
seed Anchor. **Mandatory guards, all non-optional in the signature:**
- **`max_depth`** — the walk is not callable without a depth bound (recursive/unbounded by nature).
- **`confidence` threshold** — links below it are not traversed.
- **cycle detection** — a visited-Anchor set; retrospective episode correction + cross-episode `continues`
  links can otherwise form cycles and unbounded recursion.
- **cursor + `limit`** — the result is bounded and cursored (the Phase-5 API seam; built bounded from day one).

The walk resolves each chain Anchor through `TimelineStore.Resolve` and returns ordered, timeline-anchored
evidence (`causal_role` populated, e.g. `consequence`/`revision`), so the chain replays in time order. This
is the data behind design §18.2 ("why did we decide X").

### 6.4 Cold path (revisit sweep) — **bounded back-horizon (§13/F6)**
A periodic poller sweeps `timeline_records` (per participant, the only ledger scan shape there is) over a
**bounded back-horizon `H` (`H ≫ W`, both configurable; e.g. `W` = last ~20 records, `H` = last ~7 days)**,
re-examining already-fast-path-processed records for longer-range / cross-episode `continuation` and
`consequence` links — including the textual back-references the count-bounded fast window `W` cannot reach
(§3). It must be able to **revisit** records the fast path already saw. **References older than `H` are
explicitly out of scope** — the spec does not promise to find them; this is the conservative-aggressiveness
stance (§21.3), stated as a bound rather than left as an unbounded "wider horizon." Cold-path links are
written the same ledger-first, deterministic-id, `ON CONFLICT` way as the fast path (§6.1), so a fast-path and
a cold-path detection of the *same* link collapse to one row.

### 6.5 `episode_id` on synthetic causal/belief records — *which* episode (§13/F11)
Contract §6.2 requires synthetic records carry a write-once `episode_id`, but `memory.TimelineRecord.EpisodeID`
is a **single** `*uuid.UUID`, while a `causal_link_created` record relates a *source* (episode E2) to a
*target* in a possibly **different** episode E1 (the whole point of cross-episode links). The single field
cannot name both. **Rule:** a synthetic causal/belief record takes the **source/triggering record's episode**
(the discourse that *created* the link/revision — E2 for a causal link, the evidence record's episode for an
`assertion_revised`). The consequence is accepted explicitly: such a record appears in the *source* episode's
`episode_replay` but **not** the target's; **cross-episode links are surfaced via `causal_chain_replay`
(§6.3), not via `episode_replay`** — which is correct, since episode replay is single-episode discourse and
the causal walk is the cross-episode primitive. (The alternative — exclude synthetic record types from
`episode_replay` entirely — is noted but not chosen, since the source-episode appearance is useful.)

---

## 7. `internal/beliefd` — bi-temporal belief writing

### 7.1 Promotion: `extracted_claims` → `assertions` — **with a defined trigger (§13/F9)**
**Seeding the work (the v1 gap): nothing produces `job_type='revision'` jobs automatically** — `enrichment_
jobs` rows are minted by a daemon's own `ClaimJob`, and `EnrichmentTask` is per-record, not per-claim. So
`beliefd` consumes group `"beliefd"` on the same fan-out stream, and per record **gates on
`extraction_status='done'`** (it needs `enrichd`'s `extracted_claims` to exist — the two daemons run
independently on the fan-out, so there is no ordering guarantee): if extraction is not yet done, beliefd
**re-defers** via its own backoff job (`DueJobs('revision')`) rather than reading an empty claim set. Once
extraction is done, beliefd `ClaimJob(JobKey{R.anchor, JobRevision, matcher_version})`, reads the record's
`extracted_claims`, and promotes the qualifying ones.

A qualifying `extracted_claim` (confidence over threshold; §15.1 `urgent_enrichment` prioritized) is promoted
to an `assertion` (`status='active'`, `valid_from` = the source record's `timestamp_start`,
`valid_until = MaxTime`, **deterministic `claim_id` = `hash(participant_id, subject, predicate, object,
source_anchor)`** so re-drive is `ON CONFLICT DO NOTHING`, §4.5), with a `created` row appended to
`assertion_revisions` and a self-sufficient `graph_sync_event` (claim node + edges) emitted — one Postgres tx
in a new `AssertionStore` writer (not Phase 3's extraction-coupled `WriteExtraction`), `belief_status='done'`.

### 7.2 Supersession detection — **scoped to functional predicates (§13/F7)**
Supersession only makes sense for **functional (single-valued) predicates** — `lives_in`, `current_status`,
`default_preference`, `prefers_for` — where a new value *replaces* the old. The v1 draft's "same
`(participant_id, subject)`, changed `(predicate, object)`" rule **wrongly supersedes multi-valued beliefs**:
"I like tea" then "I like coffee" share `(subject=I, predicate=like)` but the user likes *both* — closing the
first assertion's `valid_until` is a silent false rewrite. And raw free-text `subject` ("I"/"the user"/"it")
collides across unrelated referents. Two constraints, both required:
- **A curated functional-predicate allow-list gates supersession.** A claim whose predicate is not on the
  list is promoted as a **new, additive** active assertion and **never supersedes** anything. Default = do not
  supersede.
- **The match keys on a resolved entity, not raw `subject` text.** Subject must be entity-resolved/normalized
  (against the `extracted_entities`/graph entities) before the `(entity, functional_predicate)` lookup, so
  "Paris"/"the city"/"paris" and "I"/"the user" don't cause cross-claim contamination.

On a genuine match, the **single-stamp ledger-first transaction (§4.5)** runs: append the `assertion_revised`
record (deterministic key, `decision_time` from the returned Anchor), then one Postgres tx — mark the old
assertion `status='superseded'`, set `superseded_by_claim_id`, close `valid_until` to the stamp, INSERT the
**new-content active assertion row** (§4.1 no in-place mutation), append a `superseded` revision row with the
prior content snapshot, emit the edge event, flip `belief_status`. The old row is **never deleted** (§12).

**P4-13 gates P4-12, but only over the well-posed task.** The precision/recall harness's labeled claim pairs
are drawn **exclusively from the functional-predicate allow-list** — otherwise it measures an ill-posed target
(no ground truth for "does liking coffee supersede liking tea?") and the "number not a vibe" is false comfort.
The matcher is rules-first (exact functional predicate + entity match + value change) with an optional
LLM/embedding equivalence path on the dev side; conservative by default, mirroring causal aggressiveness
(§21.3).

### 7.3 Belief read paths (contract §9.3 — three modes)
- **current-belief:** `assertions WHERE participant_id=? AND subject=? AND status='active'` (the
  `assertions_current` partial index). Design §18.3.
- **historical as-of valid-time T:** the assertion row whose `[valid_from, valid_until)` contains T
  (`assertions_valid_time`). This is **unconditionally correct off the `assertions` table** because §4.1
  forbids in-place content mutation — a row's content is exactly what held over its own interval, so there is
  no "was it since mutated?" branch to decide (the v1 draft's undetectable disjunction is deleted, §13/F5).
- **bi-temporal as-known-at decision-time K:** replay `assertion_revisions WHERE decision_time <= K`,
  reconstructing the triple from the content snapshot — answering *"what we believed at T1, before the T2
  correction was known"* (`valid_time ≈ T1 AND decision_time < T2`). This is why revisions snapshot content
  and why historical mode reads the **log**, never the mutated `assertions.status`. Design §18.4 (evolution)
  composes this with the timeline.

All three return timeline-anchored evidence with `belief_status` populated; absence of a belief field on a
non-belief strategy is `AbsentNotApplicable`, a not-yet-promoted claim is `AbsentPending` (the typed-absence
guarantee, contract §5.2).

---

## 8. Retrieval read paths added this phase (internal; formalized in Phase 5)

Extend `internal/retrieval` (mirroring how Phase 2 added `semantic_to_timeline`/`semantic_to_episode`):
- `graph_to_timeline` — `GraphQuery` → Anchors (graphd) → `TimelineStore.Resolve`.
- `causal_chain_replay` — §6.3 (bounded/cycle-safe/cursored).
- `belief_state_resolution` — current / historical-valid-T / bi-temporal-as-known-K (§7.3).

`retrieval.Evidence` gains the §17.8 fields these populate: `CausalRole`, `BeliefStatus`, `GraphRelations`
(all `FieldState`-wrapped so absence is typed). `ProjectionFreshness` gains `Causal`/`GraphSync`/`Belief`.
These are **internal read paths** in Phase 4; **Phase 5** wraps them in the bounded/cursored gRPC/REST
primitive API and adds `timeline_diff` / evolution composition. Keeping them internal now avoids freezing the
public API before consolidation informs its shape, while still letting the Phase-4 exit criteria be tested
end-to-end.

---

## 9. Testing (signal-first)

**Shared contract suites** (mirroring `metatest`/`enrichtest`), run against every adapter:
- `causaltest` (`CausalStore` mem + postgres): direction invariant (`source.ts >= target.ts`); **deterministic-
  id idempotency** (re-`WriteLinks` of the same `(source, target, link_type, detector_version)` leaves exactly
  one row via `ON CONFLICT` — the §13/F12 regression, since 003 has no unique constraint to lean on);
  **own-status ownership** (`CompleteJob`/`RetryJob` flip `causal_link_status`, **never** `extraction_status`
  — §13/F1); `causal_chain_replay` depth bound / confidence cutoff / **cycle termination** (a hand-built
  A→B→A set terminates, not recurse), cursor pagination.
- `assertiontest` (`AssertionStore` mem + postgres): supersession never deletes (old row stays, `status=
  superseded`, `superseded_by` set); **no in-place content mutation** (a `revised` belief creates a *new* row;
  the old row's `subject/predicate/object` are unchanged — §13/F5); **deterministic-id idempotency** (re-drive
  of a promotion/supersession is a no-op, no duplicate assertion or revision — §13/F2); **single-stamp
  invariant** (`assertion_revisions.decision_time` == the `assertion_revised` record's `timestamp_start`, and
  on a **dedup'd re-append** still equals the *original* Anchor's TS — real Postgres only); content-snapshot
  replay; the bi-temporal `valid_time≈T1 AND decision_time<T2` query returns the *pre-correction* belief;
  **functional-predicate gate** (a multi-valued claim — "likes tea" then "likes coffee" — does **not**
  supersede; both stay active — §13/F7).
- `graphtest`: the **anchor invariant** on both adapters (a node/edge missing any invariant field — including
  the §5.2a payload-derived `conversation_id`/`turn_id`/`episode_id` for causal endpoints — is rejected);
  upsert idempotency; single-hop `graph_to_timeline` on `mem`.

**`causald` behavioral tests:** explicit back-reference detected → one `back_reference` link, correct
direction, `causal_link_created` record appended **before** the Postgres row (ledger-first, §6.1), self-
sufficient `graph_sync_event` emitted; local continuation detected; **resolvable out-of-order target** (B with
an explicit pointer to A, B ingested first → target `Missing` → job deferred → link after `DueJobs('causal')`
re-drive — the §3 narrowed regression); **crash between ledger append and Postgres tx** → re-drive produces no
duplicate record and exactly one link (§13/F3); synthetic-skip; cold-path revisit links a record beyond `W`
but within `H` that the fast path left unlinked.

**`graphd` behavioral tests:** a `causal_link_created` event drains into a two-endpoint edge whose **both**
`TimelineRecordReference` nodes carry full anchors from the payload (no Resolve by graphd — §13/F4); the
**participation filter** drops a non-participating extracted entity but admits record-endpoint nodes; **multi-
event freshness** — a record with two pending events keeps `graph_sync_status='pending'` until the *last*
event drains, only then `done` (§13/F8). **Multi-hop / traversal correctness gated behind testcontainers
Neo4j** (CI + `make dev`, skipped in `make local`) — a multi-hop test passing under `mem` is itself a failure.

**`beliefd` behavioral tests:** **seeding gate** — a record whose `extraction_status` is not yet `done` is
re-deferred, not promoted against an empty claim set (§13/F9); claim promotion → active assertion + `created`
revision; supersession of a **functional** predicate → old superseded + new active row + `superseded` revision
+ supersedes edge; **current vs historical divergence** (current-mode returns the new belief, historical-as-of-T
returns the old, off the immutable rows). Supersession quality is measured by the **P4-13 eval harness over the
functional-predicate allow-list** (labeled pairs, precision/recall) and gates P4-12 (§13/F7).

**Freshness:** a just-ingested record reports `causal=AbsentPending`, `belief=AbsentPending`, `graph_sync=
AbsentPending`; post-enrichment each flips to `Present` — typed-absence extended to the new stages.

**Postgres / Neo4j adapters:** engine-backed, `//go:build integration` + testcontainers, run in
`test-integration` / CI / `make dev`, skipped in zero-dep `make local` (the Phase-1/2/3 pattern). The single-
stamp and outbox-atomicity tests must run against real Postgres; the traversal suite against real Neo4j.

**sqlite adapters:** deferred, consistent with P1–P3 (`mem` covers local). Flagged, not silently dropped.

---

## 10. Risks & mitigations

- **`causald` breaks per-item independence (the defining risk).** A later→earlier daemon has no
  precedent in the earlier stages. Mitigated by the fast/cold split (§3) reusing the P3 substrate, and by the **out-of-order
  deferral test** as the regression. The cold path's revisit semantics (it *must* re-see processed records)
  are an explicit design property, not an accident.
- **`causal_chain_replay` cycles / unbounded recursion.** Retrospective episode correction + cross-episode
  `continues` links create real cycles. Mitigated by mandatory `max_depth` + visited-set + confidence cutoff
  in the signature (§6.3) — the unbounded call is not expressible. Cycle-termination is a contract-suite test.
- **`mem` GraphStore fidelity gap → local-green/dev-red.** A hand-rolled Cypher fake would pass locally and
  diverge from Neo4j. Mitigated by the **adapter-fidelity split** (§5.4): `mem` is upsert+single-hop+invariant
  only; all traversal correctness is testcontainers-Neo4j-gated; a multi-hop test passing under `mem` is a bug.
- **Detached graph node (design §10.4).** Mitigated by the anchor invariant enforced in `Upsert` on both
  adapters and asserted in `graphtest` (§5.2). `episode_id` resolved at sync time, never denormalized.
- **Supersession precision/recall.** False supersession silently rewrites belief; missed supersession leaves
  stale "current" beliefs. Mitigated by the **P4-13 eval-harness gate** (measured P/R) and a conservative
  rules-first matcher (§7.2).
- **Bi-temporal correctness (two-clock skew).** If `decision_time` were an independent `now()`, the revision
  log would disagree with its timeline anchor and historical reads would be wrong. Mitigated by the
  **single-stamp rule** (§4.5) and a real-Postgres invariant test.
- **The reuse boundary is narrower than it looks — write idempotency does NOT transfer (the root cause behind
  three red-team findings, §13/F1–F2 + F12).** Phase 3's idempotency lives entirely in `WriteExtraction`'s
  "delete-prior-by-jobID + replace" against the `extracted_*` tables; causald/beliefd write the ledger +
  `causal_links`/`assertions`/`assertion_revisions`, none of which have that path or a unique key beyond a PK.
  Mitigated by giving **every re-drivable Phase-4 writer a deterministic id + `ON CONFLICT DO NOTHING`** (link
  id = hash of endpoints+type+detector; claim/revision id = hash of identity) and ledger `IdempotencyKey` =
  that id, so re-drive is a true no-op. This is mandated before coding, not discovered during it.
- **Cross-store atomicity for causald/beliefd writes.** Each touches the ledger (append a synthetic record)
  *and* Postgres (links/assertions + outbox). Mitigated by **ledger-first-then-reconcile** (no 2PC; §4.5/§6.1):
  ledger append first (idempotent), then one Postgres tx; a crash between is healed by backfill off
  `enrichment_jobs` (the job stays non-`done`, the re-drive dedups). Graph writes are deferred to graphd via
  the outbox (§5.1), so no daemon holds a ledger + Postgres + Neo4j three-store write.
- **LLM fan-out cost (plan §9).** Phase 4 adds two more model-capable stages (cold-path causal inference,
  supersession matching). Mitigated by **rules-first everywhere** (LLM is the cold-path/dev fallback only),
  per-stage cost budgets, and the enrichment-lag gauge as the SLO signal. The fast paths are LLM-free.
- **Per-record `graph_sync_status` over N outbox events (§13/F8).** Three producers emit multiple events per
  record; flipping the single per-record status `done` after one event lies about freshness. Mitigated by the
  **aggregate flip** — `done` only when no `pending` event remains for the anchor (§4.4), tested.
- **graphd needs invariant fields it doesn't have (§13/F4).** The "placeholder anchored node" idea was
  unsatisfiable (an Anchor lacks `conversation_id`/`turn_id`/`episode_id`). Mitigated by the **producer-stamps-
  the-payload** contract (§5.2/§5.2a): graphd writes from a self-sufficient payload and never resolves.
- **Graph populated but unread in-phase (§13/F10 YAGNI).** Multi-hop traversal has no Phase-4 consumer; only
  single-hop `graph_to_timeline` is exercised. Accepted (design mandates populating the projection; Neo4j is
  shared infra; the suite is a readiness gate) and **recorded as a decision** (§5.4), with deferral to Phase 5
  as the standing alternative (§12).

---

## 11. Beads (re-estimated bottom-up; ~15)

- **P4-1** migration `004_assertions` (`assertions` **content-immutable** + `assertion_revisions`, `MaxTime`
  sentinel, Anchor ids `TEXT`) + `processing_state.causal_link_status`/`belief_status` +
  `meta.StageCausal`/`StageBelief` + `statusColumn` arms; **`enrichment.JobCausal`/`JobRevision` +
  `GraphSyncEventType` `causal_link_created`/`supersedes`/`revises` constants**; `ProjectionFreshness`
  extension (**+`Extraction`/`GraphSync`** leftover **+`Causal`/`Belief`**, §13/F13); Neo4j schema/constraints
  bootstrap (the `migrate` Neo4j path).
- **P4-2** `causald` skeleton: consumer group `"causald"` + backward-window read + `ClaimJob`/`DueJobs`/
  `ReapStaleJobs` reuse with `JobCausal`; **resolvable** out-of-order-target deferral via `DueJobs` + tests.
- **P4-3** fast-path detectors (explicit back-reference + local continuation, rules) + direction invariant
  tests.
- **P4-4** `CausalStore` port (**`WriteLinks`/`CompleteJob`/`RetryJob` — new single-tx writers, NOT P3's
  `WriteExtraction`/`FailJob`; own `causal_link_status`**) + `causaltest` suite + mem & postgres adapters;
  **ledger-first write order + deterministic `causal_link_id` + `ON CONFLICT` idempotency** (§13/F3, F12).
- **P4-5** `causal_chain_replay` (mandatory `max_depth` + cycle guard + confidence threshold + cursor) + the
  cycle-termination test.
- **P4-6** `causald` cold-path revisit sweep over the **bounded `H` horizon** (re-examine processed records;
  longer-range/cross-episode links; references > H explicitly out of scope).
- **P4-7** `GraphStore` port + `graph` node/edge types + **mem adapter (upsert + single-hop + anchor
  invariant only)** + `graphtest` invariant suite (incl. payload-derived endpoint fields).
- **P4-8** `neo4j` `GraphStore` adapter (traversal, Cypher) + schema bootstrap wiring.
- **P4-9** testcontainers-Neo4j harness + multi-hop traversal suite (skipped in `make local`; the `mem`-must-
  not-pass-multi-hop guard). *(Deferrable to Phase 5 — §12 decision.)*
- **P4-10** `graphd` outbox drainer + **§5.2a payload contract** + participation filter (§21.5, admits
  record-endpoint nodes) + **aggregate `graph_sync_status` flip (last-event-wins, §13/F8)** + anchor-invariant-
  on-sync test.
- **P4-11** entity/claim/relation extraction quality + confidence calibration (the real `Extractor` dev swap;
  the local stub stays).
- **P4-11a** **`beliefd` seeding** — consumer group `"beliefd"` gating on `extraction_status='done'`, re-defer
  otherwise (§13/F9); claim promotion (`extracted_claims` → `assertions`) via a new `AssertionStore.PromoteClaim`
  with deterministic `claim_id` + `ON CONFLICT`.
- **P4-12** supersession detection — **functional-predicate allow-list + entity-resolved subject match**
  (§13/F7) + the single-stamp ledger-first transaction (`AssertionStore.Supersede`; `decision_time` from the
  returned Anchor, §13/F2).
- **P4-13** **supersession eval harness over the functional-predicate set** (labeled pairs, measured
  precision/recall) — **gates P4-12** (§13/F7).
- **P4-14** current-belief read path (`assertions WHERE status='active'`).
- **P4-15** historical "as-of T" (off the immutable rows) + bi-temporal "as-known-at K" read paths against
  `assertion_revisions` (content-snapshot reconstruction; the `valid_time≈T1 AND decision_time<T2` query).

**Build → review-loop → commit**, mirroring Phases 1–3 (now ~16 beads with P4-11a). P4-13 gates P4-12; P4-9
gates the graph traversal claim; the single-stamp + deterministic-id idempotency (P4-4/P4-11a/P4-12) and cycle
guard (P4-5) are the correctness gates.

---

## 12. Open decisions to confirm before coding

1. **Three new daemons vs folding `beliefd` into `enrichd`** (§2) — spec proposes standalone `causald` /
   `graphd` / `beliefd` for distinct drive models; confirm, or fold belief promotion into `enrichd`.
2. **Causal/belief graph edges via the outbox (graphd-written) vs written directly by causald/beliefd**
   (§5.1) — spec routes them through the outbox (single Neo4j writer, no cross-store atomicity); this
   *deviates from plan §7's literal "causald writes graph edges."* Confirm the outbox routing.
3. **`assertions` has no `episode_id` column** (§4.1) — spec drops §12.2's denormalized `episode_id` per the
   derived-membership contract. Confirm (it makes retrospective correction backfill-free).
4. **`+∞` sentinel = `memory.MaxTime`** (the `9999-12-31` timestamp from migration 002) vs
   `'infinity'::timestamptz` (§4.1) — spec reuses the in-repo `MaxTime` for consistency. Confirm.
5. **Fast-path backward-window size `W`** (§3/§6.1) and the **cold-path horizon** — the conservative defaults
   for "explicit refs + obvious continuations" (§21.3); tune against the cost budget.
6. **Supersession matcher: rules-only vs rules+LLM/embedding** (§7.2) — spec ships rules-first with an
   optional dev LLM/similarity path, gated by the P4-13 P/R numbers. Confirm the conservative default.
7. **`causal_chain_replay` reads `causal_links` (Postgres), not Neo4j** (§6.3) — confirm; the graph is for
   relationship traversal, the Postgres table is the causal source of truth.
8. **`detector_version` / `model_version` in the causal job key** — confirm causald stamps a version into the
   `enrichment_jobs` key (mirroring extraction `model_version`) so a detector bump re-drives cleanly.
9. **Defer the Neo4j multi-hop traversal + testcontainers suite to Phase 5?** (§5.4/§13/F10) — spec keeps
   building it in Phase 4 as a readiness gate (graph must be populated; Neo4j is shared infra), but it has no
   in-phase reader. Confirm "build now," or defer P4-8/P4-9 to Phase 5 and ship only outbox-drain + invariant +
   single-hop in Phase 4.
10. **No in-place content mutation on `assertions`** (§4.1/§13/F5) — spec makes `subject/predicate/object`
    immutable; a `revised` belief is a new row. Confirm (it is what makes the as-of-valid-T table read
    correct without a log fallback).
11. **The functional-predicate allow-list for supersession** (§7.2/§13/F7) — confirm the initial set
    (`lives_in`, `current_status`, `default_preference`, …) and that non-functional predicates are additive-
    only (never supersede). This also defines the P4-13 eval label space.
12. **`beliefd` gates on `extraction_status='done'` and re-defers** (§7.1/§13/F9) — confirm this cross-daemon
    ordering (enrichd→beliefd on the fan-out) rather than a dedicated claim-level event from enrichd.
13. **Outbox payload carries each endpoint's full anchor-invariant fields** (§5.2a/§13/F4) — confirm graphd
    never `Resolve`s/does membership itself (stays a pure drainer), at the cost of fatter event payloads.

---

## 13. Red-team resolution log (2026-06-25)

Two adversarial reviewers ran against the v1 draft: one grounded in the **now-implemented Phase 3 code**
(verifying every "reuses the substrate" claim against the real `enrichment.Store` / `graph_sync_events` /
`enrichd`), one attacking **architecture correctness** (concrete crash/duplication/ordering scenarios). The
v1 draft's confident "no new plumbing / healed by backfill / reuses Phase 3 wholesale" framing was the source
of most findings. Resolutions folded in above.

**F1 — BLOCKER (reuse overclaim).** v1 said "the only genuinely new code is the backward-window read and the
link detectors." The implemented `enrichment.Store` has **no generic write method**: `WriteExtraction`/`FailJob`
are hardwired to the `extracted_*` tables and `extraction_status` (`enrichment.go:139-160`). causald/beliefd
**cannot** write `causal_links`/`assertions` through the port. **Fixed:** dependency note + §2 + §3 + §6.1 +
§7.1 now state the precise boundary — only the lease/poll trio (`ClaimJob`/`DueJobs`/`ReapStaleJobs`) and the
outbox *table* are reused; new `CausalStore`/`AssertionStore` adapters carry their own single-tx writers.

**F2 — BLOCKER (belief duplication + wrong stamp).** v1 had no idempotency key for the `assertion_revised`
record and set `decision_time = ts` (local stamp). On crash-then-backfill, beliefd re-stamped a *new* `ts'`,
appended a **second** `assertion_revised` record, and double-counted supersession; the 1h ledger dedup window
is not a durability boundary. **Fixed (§4.5):** deterministic `revision_key`/`revision_id`/`claim_id` +
ledger `IdempotencyKey` = that key + `ON CONFLICT DO NOTHING`; `decision_time` taken from **the Anchor `Append`
returns**, so a dedup'd re-drive reuses the original stamp; ledger-first ordering.

**F3 — BLOCKER (causald wrote Postgres-first).** v1 §6.1 wrote the Postgres tx (status `done`) *then* the
ledger record — the reverse of the contract's ledger-first rule. A crash between **permanently** lost the
`causal_link_created` record (status `done` ⇒ never re-driven) while `causal_links` claimed the link existed.
**Fixed:** §6.1 is ledger-first; status stays non-`done` until both sides land; backfill re-drives and dedups.

**F4 — MAJOR (placeholder node can't satisfy the invariant).** v1 said "edges create placeholder anchored
nodes," but an `Anchor` carries no `conversation_id`/`turn_id`/`episode_id`, and graphd has no resolver — the
placeholder *is* the detached node §10.4 forbids. **Fixed (§5.2/§5.2a):** the producing daemon stamps each
endpoint's full invariant fields into a typed event payload; graphd writes from the payload, never resolves.

**F5 — MAJOR (bi-temporal as-of-T undecidable + in-place mutation).** v1 §7.3 read "the table OR the log if
the view was since mutated" — a reader has no signal to pick the branch, and an in-place `revised` update
makes the table return the post-correction value for a pre-correction T. **Fixed (§4.1/§7.3):** content is
**immutable**; every change is a new row; the table read is unconditionally correct and the disjunction is
deleted.

**F6 — MAJOR (out-of-order deferral over-claimed; wrong re-trigger).** `RangeAround` is count-bounded, and a
textual back-ref names no target — the detector can't distinguish "target missing" from "no link," so deferral
only applies when a reference resolves to a specific `Missing` Anchor; and the re-trigger is `DueJobs('causal')`,
not a nonexistent "window poll." Far-back refs need the cold path. **Fixed (§3/§6.4):** deferral narrowed to
the resolvable case, re-trigger corrected, cold-path horizon `H` bounded, refs > H out of scope.

**F7 — MAJOR (supersession ill-posed).** v1 superseded on `(participant_id, subject)` + changed object — wrong
for multi-valued predicates ("likes tea"→"likes coffee" supersedes nothing) and for free-text subject
collisions; the P4-13 eval would measure a task with no ground truth. **Fixed (§7.2):** supersession gated to a
**functional-predicate allow-list** + **entity-resolved subject**; non-functional claims are additive; the
eval label space is the allow-list only.

**F8 — MAJOR (graph_sync_status freshness lie).** A record emits *many* outbox events (enrichd: up to 3;
+causald; +beliefd), but `graph_sync_status` is per-record; flipping `done` after one event misreports. **Fixed
(§4.4):** flip only when **no `pending` event remains for the anchor** (aggregate check), tested.

**F9 — MAJOR (job_type='revision' had no producer).** Nothing minted revision jobs; `EnrichmentTask` is
per-record, and enrichd/beliefd run independently on the fan-out with no ordering. **Fixed (§7.1):** beliefd
consumes group `"beliefd"`, gates on `extraction_status='done'`, re-defers via its own backoff otherwise.

**F10 — MAJOR (graph multi-hop has no in-phase consumer).** Same smell Phase 3's review raised about empty
`causal_links`: P4-8/P4-9 build+test Neo4j traversal that nothing in Phase 4 reads (`causal_chain_replay` and
belief read Postgres; only single-hop graph_to_timeline is used). **Resolved (§5.4):** kept as a deliberate,
*recorded* readiness-gate decision (design mandates populating the projection; Neo4j is shared infra), with
deferral to Phase 5 as the standing alternative (§12.9) — not silently shipped as dead weight.

**F11 — MINOR (synthetic episode_id underspecified).** `TimelineRecord.EpisodeID` is a single pointer, but a
cross-episode `causal_link_created` spans two. **Fixed (§6.5):** synthetic records take the *source/triggering*
record's episode; cross-episode links surface via `causal_chain_replay`, not `episode_replay`.

**F12 — MINOR (causal_links write idempotency unspecified).** 003 `causal_links` has no unique constraint
beyond the PK; the reaper/retry will re-invoke the write. **Fixed (§6.1):** deterministic `causal_link_id` +
`ON CONFLICT DO NOTHING` (the F2 discipline, applied to links).

**F13 — MINOR (missing constants + freshness fields).** `JobType` has only `JobExtract`; `GraphSyncEventType`
only the three `*_extracted`; `ProjectionFreshness` only `Vector`/`Episode` (not even `Extraction`/`GraphSync`).
**Fixed:** P4-1 explicitly adds `JobCausal`/`JobRevision`, the three new event types, and **four** freshness
fields.

**Net effect on plan §7:** Phase 4 is heavier than the plan's "~15 beads" implied — the reuse boundary is
narrower (new per-domain writers, F1), and a `beliefd`-seeding bead (P4-11a) is added (F9), bringing it to
~16. The headline deviation from plan §7 — **causal/belief edges go through the outbox, written by graphd, not
written to Neo4j directly by causald/beliefd** — is now justified by F3/F4 (single writer, no three-store
atomicity), not just preference, and remains an explicit confirm in §12.2.
