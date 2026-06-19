# Phase 3 — Shared Structured Enrichment Substrate

**Date:** 2026-06-18
**Status:** Scoping spec (pre-build) — *hardened against an adversarial red-team (see §11)*
**Milestone:** M3 — *shared enrichment layer producing `extracted_*` + `graph_sync_events`*
**Source of truth:** `docs/Pensieve design v2.md` §13 (shared substrate), §14 (processing state),
§11.3 (causal_links schema), §12 (assertions/revisions), §15.1 (write-time priority);
`docs/specs/2026-06-16-anchor-freshness-contract.md` §3 (Resolve outcomes), §5 (freshness/typed-absence),
§6 (derived episode membership); `docs/specs/2026-06-16-implementation-plan.md` §6.

---

## 1. Goal & exit criteria

Phases 1–2 gave us a traversable timeline with two projections (episodes, semantic vectors). Phase 3
adds the **one enrichment layer** on which causal linking, graph projection, and belief/revision tracking
are all built in Phase 4 — *together*, on a shared schema and a shared async-job substrate, rather than as
three incompatible pipelines (design §13). Phase 3 builds the substrate and proves it end-to-end with a
**structured `Extractor`** (entities, claims, relations + confidence); the Phase-4 consumers of that data
(`causald`, `graphd`, belief state) are out of scope here.

The defining commitment of this phase: **the substrate is shared infrastructure, not a feature.** Getting
the table shapes, the Anchor convention, the job/retry model, and the graph-sync *outbox* right now means
Phase 4 adds *consumers and writers*, not new plumbing.

**Phase exit (from the plan):** a raw turn flows through `enrichd` producing persisted `extracted_*` rows
with confidence and a `graph_sync_event`; failures retry with backoff and surface in
`processing_state.last_error`; a pre-existing record can be backfilled through `enrichd` on demand. Green in
`make local` (stub extractor, mem/`memq`), with `make dev` wiring (Postgres substrate) integration-gated.

### In scope (beads P3-1..P3-6)
- Migration `003_enrichment_substrate` (Postgres `MetadataStore`): `enrichment_jobs`,
  `extracted_entities`, `extracted_claims`, `extracted_relations`, `graph_sync_events`, the **empty-until-P4**
  `causal_links`; plus `processing_state.extraction_status` / `graph_sync_status`.
- `EnrichmentStore` port + shared `enrichtest` contract suite + `mem` & `postgres` adapters.
- `internal/enrichd` — async extraction daemon: queue-triggered first attempt + an `enrichment_jobs`
  scheduler for time-driven retry/backoff, writing `extracted_*` + `graph_sync_events` transactionally.
- `Extractor` port + deterministic local **stub** + confidence scoring + `model_version` stamping.
- Generic **backfill command** (`pensieve backfill --stage=<stage>`) — built once here, reused by every
  later stage; covers both *re-drive of pending records* and *heal of records missing a `processing_state`
  row* (the carried-forward P1 Append/InitProcessing-crash gap).
- `make local` + `make dev` wiring (`cli/{local,dev}.go`): `enrichd` started as a third consumer group.

### Out of scope (deferred, by decision)
- **All Phase-4 substrate *consumers*:** `causald` (populates `causal_links`), `graphd` (consumes
  `graph_sync_events`), assertion index / supersession / belief-state reads. Phase 3 *emits the data* these
  read; it does not read it back.
- **`assertions` + `assertion_revisions` tables.** Deferred to migration `004` with the belief-state work
  (see §4.4 — this resolves a plan inconsistency). The substrate's job/extraction tables stand alone.
- **Real LLM extraction quality / confidence calibration** (P4-11/P4-13). Phase 3 ships a deterministic
  stub behind the `Extractor` port; the real model is a drop-in dev swap, exactly like `embedd`'s embedder.
- **Writing enrichment results back into the timeline as records** (`causal_link_created`,
  `assertion_revised`). Those are Phase-4 writer concerns; Phase-3 `enrichd` writes only `MetadataStore`
  rows. This is what keeps Phase 3 free of any cross-store / ledger-write atomicity problem (§5.3).

---

## 2. Architecture — where each piece lives (hexagonal)

| Concern | Layer | Package |
|---|---|---|
| Extraction orchestration + its ports | domain (`*d`) | `internal/enrichd` |
| Job scheduler / retry-backoff policy | domain | `internal/enrichd` (core) |
| `EnrichmentStore` port + substrate types | domain | `internal/enrichment` (port + types) |
| `Extractor` port + `Entity`/`Claim`/`Relation` | domain | `internal/enrichment` |
| New `meta.Stage` constants + status fields | domain | `internal/meta` (extend) |
| Enrichment adapters | driven | `internal/repo/enrichment/{mem,postgres}` |
| Extractor stub (real model in dev) | driven | `internal/enrichd/extractor/stub` |
| Backfill command | inbound | `internal/cli` (`backfill` subcommand) |
| Composition | root | `internal/cli/{local,dev}.go` |

Dependencies point inward: `enrichd` declares small ports (`Consumer`, `Resolver`, `Extractor`,
`EnrichmentStore` — the last owns the `processing_state.extraction_status` write, §4.4, so `enrichd` needs no
separate `meta.Store` port for the extraction stage); only `internal/cli` imports concrete adapters. No daemon
imports a concrete backend; no adapter imports a `*d` package. This mirrors `embedd`/`episoded` exactly.

---

## 3. The model that makes the substrate "shared": jobs vs. processing_state

The single most important design question of Phase 3 is **why `enrichment_jobs` exists at all when
`processing_state` already tracks per-stage status.** They are not redundant; they hold different things:

- **`processing_state` is the rolled-up control-plane summary** (design §14.3 — "should not become the
  philosophical center of memory"). One flat status per stage per record (`extraction_status = pending |
  done | failed`), a partial index for the pending-sweep, `last_error` for the human. It backs **freshness**
  and **backfill**. It carries no attempt counts, no backoff schedule, no per-extraction-type breakdown.
- **`enrichment_jobs` is the durable retry/scheduling ledger** for work that is *not* a single boolean.
  Extraction is multi-part (entities, claims, relations) and **fails partially and retries with backoff** —
  state that a flat status column cannot hold. Each job row carries `attempts`, `max_attempts`,
  `next_attempt_at`, `status`, `last_error`, and `job_type`. This is the substrate's reusable spine: Phase-4
  causal/graph/revision work schedules *its* async jobs the same way.

**The two drive mechanisms, cleanly separated:**

1. **First attempt is event-driven (low latency).** `enrichd` consumes the Phase-2 consumer-group stream as
   group `"enrichd"` (fan-out: it sees every record alongside `episoded`/`embedd`). On consume it creates
   the `enrichment_jobs` row(s) and runs the extraction immediately.
2. **Retry is time-driven (backoff).** A periodic scheduler poll selects jobs that are *due*
   (`status='pending' AND next_attempt_at <= now`) and re-runs them. Retries are **not** re-published to the
   queue — that keeps the queue a pure new-work trigger and puts backoff where the durable state already
   lives.

This separation is the answer to "is `enrichd` a queue consumer or a DB-job scheduler?" — **both, by
design**, each owning the phase of the lifecycle it is good at. Backfill (P3-6) feeds the *first-attempt*
path by enqueuing onto the same stream, so a backfilled record is indistinguishable from a freshly-ingested
one.

---

## 4. Schema — migration `003_enrichment_substrate` (Postgres `MetadataStore`)

Per the contract, every substrate table lives in the Postgres companion store, **never** in the swappable
ledger and **never** SQL-joined to it; each row holds the **`Anchor`** (`timeline_record_id` + `ts_micros`,
int64 micros, byte-identical round-trip) and a **`confidence`**, and carries **no denormalized `episode_id`**
(membership is derived at read time — contract §6.2). The ledger is untouched by this migration.

### 4.1 `enrichment_jobs` — the durable retry/scheduling ledger
```sql
CREATE TABLE IF NOT EXISTS enrichment_jobs (
    job_id             UUID        PRIMARY KEY,
    timeline_record_id TEXT        NOT NULL,        -- the Anchor id; TEXT to match processing_state (§4.6)
    ts_micros          BIGINT      NOT NULL,        -- the Anchor (id + ts_micros)
    participant_id     UUID        NOT NULL,        -- hard isolation boundary, carried on every row
    job_type           TEXT        NOT NULL,        -- 'extract' in P3; 'causal'/'graph_sync'/'revision' in P4
    model_version      TEXT        NOT NULL,        -- the extractor version; scopes idempotent replacement (§5.2)
    status             TEXT        NOT NULL DEFAULT 'pending',  -- pending | running | done | failed(terminal)
    attempts           INTEGER     NOT NULL DEFAULT 0,
    max_attempts       INTEGER     NOT NULL DEFAULT 5,
    next_attempt_at    TIMESTAMPTZ NOT NULL DEFAULT now(),      -- backoff schedule (retry path)
    lease_expires_at   TIMESTAMPTZ,                             -- set when status='running'; NULL otherwise (§5.1, §8)
    last_error         TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Idempotency: one logical job per (record, type, model version). A re-consume or
    -- backfill of the same record finds the existing job instead of forking a duplicate.
    UNIQUE (timeline_record_id, ts_micros, job_type, model_version)
);
-- The scheduler's due-jobs poll (retry path): pending jobs whose backoff has elapsed.
CREATE INDEX IF NOT EXISTS enrichment_jobs_due
    ON enrichment_jobs (next_attempt_at)
    WHERE status = 'pending';
-- The reaper poll (crash recovery): running jobs whose lease has expired. Distinct
-- index because a crashed in-flight job is NOT 'pending' and DueJobs would never see it.
CREATE INDEX IF NOT EXISTS enrichment_jobs_stale_running
    ON enrichment_jobs (lease_expires_at)
    WHERE status = 'running';
```

### 4.2 `extracted_entities` / `extracted_claims` / `extracted_relations`
```sql
CREATE TABLE IF NOT EXISTS extracted_entities (
    entity_id          UUID        PRIMARY KEY,
    source_job_id      UUID        NOT NULL REFERENCES enrichment_jobs(job_id) ON DELETE CASCADE,
    timeline_record_id TEXT        NOT NULL,        -- the Anchor id (TEXT, matches processing_state; §4.6)
    ts_micros          BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    name               TEXT        NOT NULL,
    entity_type        TEXT,
    confidence         NUMERIC     NOT NULL,
    model_version      TEXT        NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS extracted_entities_anchor
    ON extracted_entities (timeline_record_id, ts_micros);

CREATE TABLE IF NOT EXISTS extracted_claims (
    claim_id           UUID        PRIMARY KEY,
    source_job_id      UUID        NOT NULL REFERENCES enrichment_jobs(job_id) ON DELETE CASCADE,
    timeline_record_id TEXT        NOT NULL,        -- the Anchor id (TEXT, matches processing_state; §4.6)
    ts_micros          BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    subject            TEXT        NOT NULL,        -- mirrors assertions (§12.2) so P4 promotes cleanly
    predicate          TEXT        NOT NULL,
    object             TEXT        NOT NULL,
    confidence         NUMERIC     NOT NULL,
    model_version      TEXT        NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS extracted_claims_anchor
    ON extracted_claims (timeline_record_id, ts_micros);

CREATE TABLE IF NOT EXISTS extracted_relations (
    relation_id        UUID        PRIMARY KEY,
    source_job_id      UUID        NOT NULL REFERENCES enrichment_jobs(job_id) ON DELETE CASCADE,
    timeline_record_id TEXT        NOT NULL,        -- the Anchor id (TEXT, matches processing_state; §4.6)
    ts_micros          BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    subject_entity     TEXT        NOT NULL,
    relation_type      TEXT        NOT NULL,
    object_entity      TEXT        NOT NULL,
    confidence         NUMERIC     NOT NULL,
    model_version      TEXT        NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS extracted_relations_anchor
    ON extracted_relations (timeline_record_id, ts_micros);
```
**`source_job_id` + `ON DELETE CASCADE` is the idempotency mechanism** (§5.2): a re-run replaces a job's
outputs by deleting-by-job and re-inserting, never appending duplicates. The intra-companion-DB `REFERENCES`
is allowed — this FK is *within* the Postgres `MetadataStore`, not the forbidden cross-engine join to the
ledger (contract §1.3). The Anchor link back to the ledger remains **application-enforced** (the orphan
auditor), never an FK.

### 4.3 `graph_sync_events` — the transactional outbox
```sql
CREATE TABLE IF NOT EXISTS graph_sync_events (
    event_id           UUID        PRIMARY KEY,
    source_job_id      UUID        NOT NULL REFERENCES enrichment_jobs(job_id) ON DELETE CASCADE,
    timeline_record_id TEXT        NOT NULL,        -- the Anchor id (TEXT, matches processing_state; §4.6)
    ts_micros          BIGINT      NOT NULL,
    participant_id     UUID        NOT NULL,
    event_type         TEXT        NOT NULL,        -- 'entities_extracted' | 'claims_extracted' | 'relations_extracted'
    payload            JSONB       NOT NULL,        -- the extracted rows' ids, for graphd to upsert (P4)
    status             TEXT        NOT NULL DEFAULT 'pending',  -- pending | consumed (set by graphd, P4)
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS graph_sync_events_pending
    ON graph_sync_events (created_at)
    WHERE status = 'pending';
```
This is a **transactional outbox**: `enrichd` writes the `extracted_*` rows **and** the `graph_sync_events`
row **and** the job-status update in **one Postgres transaction** (all in the same companion DB — no 2PC,
no cross-store coordination; §5.3). Phase-4 `graphd` polls `status='pending'`, upserts the graph, and marks
`consumed`. Until then the table fills and is read by no one — that is the intended state, not an oversight.
The outbox carries **no `episode_id`**: `graphd` (P4) resolves episode membership at sync time via the §6.1
predicate, so retrospective boundary correction needs no event backfill.

### 4.4 `processing_state` extension (rolled-up freshness)
```sql
ALTER TABLE processing_state ADD COLUMN IF NOT EXISTS extraction_status TEXT NOT NULL DEFAULT 'pending';
ALTER TABLE processing_state ADD COLUMN IF NOT EXISTS graph_sync_status TEXT NOT NULL DEFAULT 'pending';
CREATE INDEX IF NOT EXISTS processing_state_extraction_pending
    ON processing_state (ts_micros) WHERE extraction_status = 'pending';
CREATE INDEX IF NOT EXISTS processing_state_graph_sync_pending
    ON processing_state (ts_micros) WHERE graph_sync_status = 'pending';
```
New `meta.StageExtraction` / `meta.StageGraphSync`; `meta.ProcessingState` gains `ExtractionStatus` /
`GraphSyncStatus`; `ProjectionFreshness` (Phase 2) is extended with both.

**Single writer, written atomically with the job (the fix that makes §5.3's atomicity real).**
`extraction_status` is **owned by the `EnrichmentStore` writer** and flipped **inside the same Postgres
transaction** that writes the `extracted_*` rows + outbox + job status — *not* by a second
`meta.Store.SetStageStatus` call. This is mandatory: two separate ports/adapters cannot share one
transaction, so a split write (rows committed, then status committed) could crash in between and strand
`extraction_status='pending'` forever while the job is durably `done` — and backfill would re-skip the
`done` job without ever repairing the status. Because `processing_state` lives in the same Postgres
companion DB, the `postgres` `EnrichmentStore` adapter writes that one column in its own tx (sharing the
`pgx` pool); the `mem` adapter is constructed with a reference to the shared in-memory processing-state map
so its "transaction" is one mutex-guarded critical section. `enrichd` therefore does **not** call
`SetStageStatus` for the extraction stage at all (success *or* failure) — `WriteExtraction`/`FailJob` own
both transitions. `graph_sync_status` is left `pending` (graphd flips it in P4), so Phase 3 correctly reports
`graph_sync` as `AbsentPending` — freshness tells the truth about a stage whose consumer doesn't exist yet.

**Granularity decision (deviating from design §14.2's example):** §14.2 illustrates *separate*
`entity_extraction_status` and `claim_extraction_status` columns. Phase 3 uses **one `extraction_status`**
because the stub runs entities+claims+relations as a single atomic job; per-type retry granularity, where
needed, lives in `enrichment_jobs.job_type` (split into per-type jobs without touching `processing_state`).
`processing_state` is the *summary* (§14.3), not the place to duplicate job-level breakdown. Revisit if a
later phase needs entities and claims to fail independently at the freshness layer.

### 4.5 `causal_links` — created empty, owned by Phase 4
```sql
CREATE TABLE IF NOT EXISTS causal_links (
    causal_link_id     UUID        PRIMARY KEY,
    -- Direction (design §11.3): source = LATER record creating the link; target = EARLIER record referenced.
    source_record_id   TEXT        NOT NULL,        -- the Anchor id (TEXT, matches processing_state; §4.6)
    source_ts_micros   BIGINT      NOT NULL,        -- full source Anchor
    target_record_id   TEXT        NOT NULL,        -- the Anchor id (TEXT, matches processing_state; §4.6)
    target_ts_micros   BIGINT      NOT NULL,        -- full target Anchor
    participant_id     UUID        NOT NULL,
    link_type          TEXT        NOT NULL,        -- back_reference|continuation|consequence|revision|supersession|support
    confidence         NUMERIC,
    evidence           TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS causal_links_source ON causal_links (source_record_id, source_ts_micros);
CREATE INDEX IF NOT EXISTS causal_links_target ON causal_links (target_record_id, target_ts_micros);
```
**Why create a table Phase 3 never writes?** Honest reasons (the "settles the column shape / avoids a
re-key" argument is *not* one of them — an empty table has nothing to re-key, and creating it in 004 with
the same composite Anchors would cost the same):
1. **It is anchor-self-contained**, so it *can* stand alone here. Its `source`/`target` are app-enforced
   composite Anchors (note: §11.3's example keys on bare ids; we deliberately store **both** ends as full
   Anchors per the contract §1 portability rule the design example predates) — it depends on no other
   Phase-4 table. That is precisely what lets it land in 003 as the canonical, runnable proof that causal
   linking *shares the substrate* (§13: "one structured enrichment layer"), rather than as a forward
   reference.
2. **`assertion_revisions` is deliberately *not* treated the same** (§4.4 out-of-scope), and the asymmetry
   is principled, not arbitrary: revisions are half of a bi-temporal *pair* with `assertions` (contract §9),
   reference a claim's lifecycle in `assertions`, and belong with it in 004. `causal_links` has no such
   pairing. So "both are empty P4 tables, treat them identically" is the wrong frame — one is self-contained,
   the other is half of a unit whose other half is in 004.

This is still the spec's highest-uncertainty call; the cost is one empty table and the falsifiable claim is
"Phase 4 writes it without altering its shape." If that turns out false, move it to 004 (see §8).

### 4.6 Identifier-type convention: `timeline_record_id` is `TEXT`, not `UUID`
The repo is already split: `processing_state` (migration 001) keys the Anchor id as **`TEXT`**, while
`semantic_vectors`/`episodes` (002) use `UUID`. **Migration 003 uses `TEXT` for every `timeline_record_id`
(and the causal `source/target_record_id`).** Rationale (verified against the adapters, not aesthetics): the
Go type is `uuid.UUID` (`internal/memory/anchor.go`), but the **postgres `meta` adapter binds it as
`anchor.RecordID.String()` against the `TEXT` column** and parses it back with `uuid.Parse`. The substrate's
*correlated* table is `processing_state` — §4.4's atomic `extraction_status` write and §8's
freshness-derivation both touch `enrichment_jobs`/`extracted_*` alongside `processing_state` on the same id —
so `003` must match **`processing_state`'s `TEXT`**, not `semantic_vectors`' `UUID` (nothing joins
`semantic_vectors`). Matching the wrong precedent would force a `::text`/`::uuid` cast in exactly the
statements §4.4/§8 rely on. The genuine in-Postgres PKs/FKs (`job_id`, `source_job_id`, `event_id`,
`entity_id`/`claim_id`/`relation_id`) stay real `UUID` — only the ledger-Anchor id is `TEXT`. (`participant_id`
follows the companion-table `UUID` convention; it is never correlated with `processing_state`, which has no
participant column.)

---

## 5. `internal/enrichd` (async extraction daemon)

### 5.1 Lifecycle (per record)
Consumes group `"enrichd"`. For each task:
1. `Resolve` the Anchor → the `raw_turn` record (skip non-`raw_turn` synthetic records — `episode_start`
   etc. are not extraction inputs).
2. **Read the extractor version, then claim the job atomically.** Read `model_version` from
   `Extractor.Version()` (§5.4 — it must be readable *without* running an extraction, since it is part of the
   job key). Call `ClaimJob(JobKey{anchor, 'extract', model_version})`, which is a single atomic
   compare-and-set on the `enrichment_jobs` row, returning `(job, claimed)`:
   - existing `status='done'` → `claimed=false`, **skip** (read-your-writes / backfill redelivery is harmless);
   - existing `status='running'` with a **live `lease_expires_at`** → `claimed=false`, **skip** (another
     worker — a concurrent consumer *or* the reaper — owns it; this is what prevents consumer-vs-consumer and
     consumer-vs-backfill double-runs);
   - no row, `status='pending'` due, or `status='running'` with an **expired lease** → claim it: set
     `status='running'`, `lease_expires_at = now + LeaseTTL`, `attempts += 1`, `claimed=true`.
3. Call `Extractor.Extract(ctx, record)` → `[]Entity, []Claim, []Relation` each with `confidence`.
4. **One transaction** (`EnrichmentStore.WriteExtraction`): delete any prior outputs for this `source_job_id`
   (replace, not append), insert the new `extracted_*` rows, insert the `graph_sync_events` row(s), set the
   job `status='done'` + clear `lease_expires_at`, **and set `processing_state.extraction_status='done'` in
   the same tx** (§4.4 — the EnrichmentStore writer owns that column; it is *not* a separate
   `SetStageStatus` call). Commit.
5. On extractor error (`EnrichmentStore.FailJob`, also one tx): `attempts < max_attempts` → job
   `status='pending'`, `next_attempt_at = now + backoff(attempts)`, clear `lease_expires_at`, store
   `last_error`, and set `processing_state.extraction_status='pending'`. At `attempts >= max_attempts` → job
   `status='failed'` (terminal/dead-letter) + `processing_state.extraction_status='failed'` + `last_error`
   (surfaced to the human, §14) — all in the same tx, same single-writer rule as step 4.

### 5.2 Idempotency & re-extraction (the duplicate-rows trap)
Re-consuming a task, backfilling, or a model bump must never append duplicate entities/claims. The guard is
**`source_job_id` + replace-by-job**: the job row is unique on `(anchor, job_type, model_version)`, and
`WriteExtraction` deletes the job's prior `extracted_*`/`graph_sync_events` (the `ON DELETE CASCADE`) before
inserting. A model-version bump creates a *new* job (new `model_version`), leaving the old outputs intact
until a deliberate sweep removes superseded versions — mirroring `embedd`'s `embedding_model_version`
targeting rather than a blind rebuild.

### 5.3 Why Phase 3 needs no 2PC / no cross-store atomicity
`enrichd` writes **only** to the Postgres `MetadataStore` (jobs, `extracted_*`, `graph_sync_events`, **and**
the one `processing_state.extraction_status` column) — all reachable in **one** local transaction owned by
the single `EnrichmentStore` writer (§4.4). It does **not** append timeline records (the Phase-4 writers' job)
and does **not** write the graph directly (graphd consumes the outbox). So the two failures the naïve design
invites are both closed:
- *"extracted rows committed but freshness lies forever"* — impossible, because `extraction_status` flips in
  the same tx as the rows + job=`done` (this is the §4.4 single-writer rule; an earlier draft split it into a
  second `SetStageStatus` call and *did* have this bug).
- *"rows committed but graph never synced"* — impossible, because the outbox event commits atomically with
  the rows it describes; graph sync is a separate, independently-retried Phase-4 step off `status='pending'`.

The one remaining at-least-once seam is consume → **crash before commit**: the job is left `status='running'`
with a `lease_expires_at`. It is recovered by the **reaper** (§5.4), which reclaims jobs whose lease has
expired — *not* by `DueJobs` (a crashed job is `running`, never `pending`) and *not* by the queue (the task
was consumed). `extraction_status` stays `pending` throughout, so freshness stays honest and backfill (§6)
is a belt-and-suspenders re-drive on top.

### 5.4 Ports (declared by `enrichd`)
```go
Consumer  interface { Consume(ctx, group string, max int) ([]queue.EnrichmentTask, error) }
Resolver  interface { Resolve(ctx, []memory.Anchor) ([]timeline.ResolveResult, error) } // subset of timeline.Store
Extractor interface {
    Version() string                                             // job-key component; readable WITHOUT extracting (§5.1 step 2)
    Extract(ctx, *memory.TimelineRecord) (Extraction, error)     // entities/claims/relations + confidence
}
EnrichmentStore interface {                                      // the substrate adapter — owns extraction_status (§4.4)
    ClaimJob(ctx, JobKey, leaseTTL time.Duration) (Job, claimed bool, err error)  // atomic CAS; false if done OR live-leased running
    WriteExtraction(ctx, jobID uuid.UUID, Extraction, events []GraphSyncEvent) error // ONE tx: rows+outbox+job=done+extraction_status=done
    FailJob(ctx, jobID uuid.UUID, attempts int, nextAttempt time.Time, errMsg string, terminal bool) error // ONE tx: job+extraction_status
    DueJobs(ctx, jobType string, now time.Time, limit int) ([]Job, error)         // RETRY poll: status='pending' AND next_attempt_at<=now
    ReapStaleJobs(ctx, jobType string, now time.Time, limit int) ([]Job, error)   // CRASH poll: status='running' AND lease_expires_at<now
}
```
The daemon runs **two** background polls (no queue involvement, no `meta.Store` for the extraction stage —
`EnrichmentStore` owns the status column):
- the **retry scheduler** calls `DueJobs("extract", now, batch)` and re-runs steps 3–5 per job;
- the **reaper** calls `ReapStaleJobs("extract", now, batch)` (its own partial index, §4.1) and re-claims
  each — a crashed `running` job is invisible to `DueJobs`, so it needs its own poll. Both paths re-enter the
  same `ClaimJob`-guarded critical section, so a job in flight under a live lease is never double-run.

### 5.5 The stub `Extractor` (local) — design §13, mirror `embedd`'s stub
Deterministic, no LLM: tokenizes `content`, emits capitalized tokens as `extracted_entities`, simple
`subject/predicate/object` heuristics (e.g. "I prefer X" → claim) as `extracted_claims`, co-occurrence pairs
as `extracted_relations`, each with a deterministic `confidence`. `Version()` returns the constant
`"stub-extract-v1"` (cheap and side-effect-free, as the job-key contract in §5.1 requires); the real model
(P4-11) returns its own model id from the same method. The goal is reproducible tests and a non-trivial
graph-sync payload, **not** extraction quality — the real model is a dev-only drop-in behind the same port.
Determinism makes idempotency/replace-by-job testable.

---

## 6. Generic backfill command (P3-6 — built once, reused by every later stage)

Each `*d` stage added after data already exists must process records that predate it. One generic command
serves all of them:

```
pensieve backfill --stage=<vector|episode|extraction|graph_sync|...> [--from=…] [--limit=…]   # re-drive: all-tenant
pensieve backfill --heal --participant=<id> [--from=…] [--limit=…]                              # heal: REQUIRES --participant
```

It does **two** distinct jobs with **different tenancy**, because the two stores have different scan surfaces:

1. **Re-drive pending records (all-tenant).** `meta.Store.ListPending(stage, limit)` (already exists from P1)
   → `Queue.Enqueue` one `EnrichmentTask` per anchor → the stage's normal first-attempt path runs. Idempotent:
   a stage that already finished a record skips it. This is global because `processing_state`'s pending index
   is participant-agnostic, so `--participant` is **optional** here (a filter, not a requirement).
2. **Heal records missing a `processing_state` row (per-tenant, `--participant` MANDATORY).** If
   `InitProcessing` crashed after the ledger append, a record exists in the ledger with no control-plane row,
   so it appears in *no* `ListPending` result and is invisible to (1). Healing must therefore scan the
   **ledger**, and the `TimelineStore` port has **no all-participant scan by design** — `Window`/`ReplayRange`
   *require* a `participantID` (contract §2; the tenant boundary is mandatory on every ledger read). So
   `--heal` is **per-participant** and `--participant` is required; an operator heals tenant-by-tenant (the
   participant roster comes from the operator / an external directory, not the ledger). For each participant:
   scan the ledger window over `--from`, batch-check via `GetProcessingState`, and for `Missing` control-plane
   rows call `InitProcessing` + enqueue. This reconciles the two stores **in application code via the ports** —
   never a SQL join (contract §1.3) — generalizing `ingestd.Reconcile` from Phase 1.

   *(Follow-up, not P3:* a `MetadataStore.ListParticipants()` helper would let `--heal` iterate all tenants
   without an external roster; deferred because the ledger deliberately won't enumerate them and Phase 3 has
   no all-tenant heal requirement.)*

`--stage` makes (1) reusable; Phase 4/5 stages get backfill for free. The lag gauge (`OldestPending`) tells an
operator *when* to run it.

---

## 7. Testing (signal-first)

- **`enrichtest` shared contract suite** (mirroring `metatest`/`episodetest`/`semantictest`): run against
  every `EnrichmentStore` adapter (`mem`, `postgres`). Covers claim-idempotency (second `ClaimJob` returns
  `claimed=false` once done), **replace-by-job** (re-`WriteExtraction` for a job leaves exactly one set of
  rows — the duplicate-rows regression), outbox atomicity (rows + event appear together or not at all), and
  `DueJobs` ordering/backoff selection.
- **`enrichd` behavioral tests:** raw turn → `extracted_*` rows + a `graph_sync_event` + `extraction_status
  =done`; **retry path** (extractor fails N<max times → job goes `pending` with a later `next_attempt_at`,
  then succeeds on a due re-run); **failure path** (fails `max_attempts` → job `failed`, terminal,
  `processing_state.last_error` set, `extraction_status=failed`); **idempotent redelivery** (re-consume of a
  `done` record is a no-op); **synthetic skip** (`episode_start` record is not extracted).
- **Concurrency / crash-recovery (the red-team regressions):**
  - **`ClaimJob` lease guard** — two concurrent `ClaimJob`s (consumer-vs-consumer, and consumer-vs-backfill)
    for the same key → exactly one `claimed=true`, one `Extract` run (mirrors the P1-6a same-key stress test).
  - **Reaper** — a job left `status='running'` with an expired lease (simulated crash) is reclaimed by
    `ReapStaleJobs` and completed; a job with a *live* lease is **not** stolen.
  - **Atomic status (no-stranded-pending)** — there is no observable state where the job is `done` but
    `extraction_status='pending'` (the §4.4 single-writer invariant); the test asserts they flip together.
    Must run against real Postgres — a `mem` adapter can't disprove a split-tx bug.
- **Backfill tests:** (1) a pre-existing record with `extraction_status=pending` flows through `enrichd`
  when backfilled; (2) a record in the ledger with **no** `processing_state` row is healed for a given
  `--participant` (row created + enriched) — the explicit P1-crash regression; (3) `--heal` without
  `--participant` is a usage error (not a silent all-tenant no-op).
- **Freshness:** a record mid-enrichment reports `extraction=AbsentPending`; post-enrich `extraction=Present`,
  `graph_sync=AbsentPending` (no consumer yet) — the typed-absence guarantee extended to the new stages.
- **Postgres adapter:** engine-backed, `//go:build integration` + testcontainers (run in `test-integration`
  / CI / `make dev`, skipped in zero-dep `make local`), mirroring the Phase-1/2 pattern. The outbox-atomicity
  test must run against real Postgres (a `mem` adapter can fake transactionality; only Postgres proves it).

**sqlite adapter:** deferred, consistent with P1/P2 (`mem` covers local; the plan lists sqlite for parity but
no `make local` path needs it). Flagged, not silently dropped.

---

## 8. Risks & mitigations

- **`enrichment_jobs` vs `processing_state` redundancy (the "two status stores" smell).** Mitigated by the
  clean split in §3 *and* a single-writer rule: jobs hold attempt/backoff/lease state; `processing_state`
  holds the rolled-up summary; and `extraction_status` is written **only** by the `EnrichmentStore` writer,
  **in the same tx** as `job.status` (§4.4) — so the two can never disagree. (They are not derived-on-read:
  that was considered but rejected because freshness reads `processing_state` via the batched
  `GetProcessingState` and we don't want freshness to fan out into `enrichment_jobs`.)
- **Empty `causal_links` is speculative (YAGNI).** The highest-uncertainty call (§4.5). Accepted because the
  table is anchor-self-contained (it can stand alone) and serves as the runnable shared-substrate proof; the
  cost is one empty table. Falsifiable claim: *Phase 4 writes it without altering its shape.* If false, move
  to 004. (Note: this is **not** justified by "avoids a re-key" — an empty table has nothing to re-key.)
- **Two drive mechanisms (queue + scheduler + reaper) double-processing a job.** Mitigated by the
  lease-aware `ClaimJob` CAS (§5.1 step 2), not a bare `running`/`done` check: a job under a **live lease**
  returns `claimed=false` to *every* caller (second consumer, backfill-triggered consumer, retry scheduler,
  reaper), so only one `Extract` runs. A crashed `running` job (lease expired) is recovered by the **reaper**
  via its own `enrichment_jobs_stale_running` partial index (§4.1) and `ReapStaleJobs` poll (§5.4) — *not*
  folded into `DueJobs`, because a `running` job is never `pending` and `DueJobs`/its index would never see
  it. (An earlier draft made both of these errors: a `done`-only `ClaimJob` and a reaper "folded into
  `DueJobs`" that could not fire.)
- **Outbox grows unbounded until Phase 4.** `graph_sync_events` accumulates with no consumer through Phase 3.
  Acceptable (it is the intended pre-consumer state) and bounded by ingest volume; a retention/compaction
  pass is a Phase-4 concern once `graphd` drains it. Documented so it is not mistaken for a leak.
- **At-least-once redelivery** (consume→crash before commit). Same seam as Phase 2; idempotency
  (replace-by-job) + backfill are the backstop. Local mode has no crash, so this is exercised by tests.

---

## 9. Beads

- **P3-1** migration `003_enrichment_substrate` (`enrichment_jobs` **with `lease_expires_at` + its
  stale-running index**, `extracted_*`, `graph_sync_events`, empty `causal_links`,
  `processing_state.extraction_status`/`graph_sync_status`; **all Anchor ids `TEXT`** per §4.6) +
  `meta.StageExtraction`/`StageGraphSync` + `ProcessingState`/`ProjectionFreshness` field extensions.
- **P3-2** `enrichd` job lifecycle: **lease-aware `ClaimJob` CAS**, `DueJobs` (retry) + `ReapStaleJobs`
  (reaper), backoff + retry-path & failure-path (dead-letter) tests + the same-key claim stress test.
- **P3-3** `EnrichmentStore` port + `enrichtest` contract suite + `mem` & `postgres` adapters — replace-by-job,
  **single-tx `extraction_status` ownership** (no-stranded-pending), and outbox-atomicity coverage.
- **P3-4** structured `Extractor` port (**`Version()` + `Extract()`**) + deterministic stub + confidence
  scoring + `model_version` stamping.
- **P3-5** wire `enrichd` into `cli/{local,dev}.go` as the third consumer group (`"enrichd"`) + start the
  retry + reaper polls; end-to-end raw-turn → `extracted_*` + `graph_sync_event`.
- **P3-6** generic `backfill` command + tests: all-tenant pending re-drive **and** per-`--participant`
  missing-`processing_state` heal (with the `--heal` requires-`--participant` guard).

**Build → review-loop → commit**, mirroring Phases 1–2.

---

## 10. Open decisions to confirm before coding

1. **`extraction` as one stage vs. split entity/claim/relation status** (§4.4) — spec picks one rolled-up
   `extraction_status`; confirm we don't need independent per-type *freshness* in Phase 3.
2. **`causal_links` in migration 003 vs. 004** (§4.5) — spec keeps it in 003 (shared-substrate proof);
   confirm, or defer to 004 if Phase-4 scoping wants the table next to `assertions`.
3. **`assertion_revisions` placement** — spec **defers it to migration 004** (with `assertions`), resolving
   the plan's listing it in both §6 and §7. Confirm: the revisions log has no Phase-3 writer or reader, and
   belongs with the bi-temporal belief work, so 003 stays extraction-only. (If we'd rather keep all of
   design §13's table list physically in 003, move the empty `assertion_revisions` here too — same
   empty-table rationale as `causal_links`.)
4. **`max_attempts` / backoff schedule** defaults (5 attempts, exponential) — confirm or tune against the
   per-stage cost budget (plan §9 LLM fan-out policy).
5. **`LeaseTTL` (the reaper's stale-`running` threshold)** — confirm a default (e.g. 5× expected extraction
   latency, configurable via `PENSIEVE_ENRICH_LEASE_TTL`). Too short → a slow-but-live extraction is stolen
   and double-run (wasteful, not incorrect — replace-by-job dedups the rows); too long → a crashed job idles
   before recovery.
6. **Identifier type = `TEXT`** for `timeline_record_id` (§4.6) — confirmed by adapter binding; flagged here
   only because it diverges from `semantic_vectors`' `UUID`. Worth a one-line note that the repo's id-column
   convention is now formally "match `processing_state` (`TEXT`) for any table correlated with it."

---

## 11. Red-team resolution log (2026-06-18)

An adversarial reviewer ran two rounds against the v1 draft, grounded in the contract, the plan §6, and the
actual `meta`/`queue`/migration code. Resolutions folded in above:

- **BLOCKER — "one transaction" atomicity was false.** v1 split the write across `EnrichmentStore.WriteExtraction`
  and `meta.Store.SetStageStatus` — two ports, two txns — so a crash between them stranded
  `extraction_status='pending'` while the job was `done`, *and* backfill re-skipped the `done` job without
  repairing it. **Fixed:** `EnrichmentStore` owns `extraction_status` and flips it in the same tx as the rows +
  job status (§4.4, §5.1 step 4–5, §5.3); §8's contradictory "derive it instead" mitigation was removed.
- **MAJOR — stale-`running` reaper was unimplementable.** v1 "folded the reaper into `DueJobs`," but a crashed
  `running` job is never `pending` and the only retry index was `WHERE status='pending'`, so it would never
  fire; there was no lease column. **Fixed:** added `lease_expires_at` + an `enrichment_jobs_stale_running`
  partial index + a dedicated `ReapStaleJobs` poll, and made `ClaimJob` lease-aware (§4.1, §5.1, §5.4, §8).
- **MAJOR — idempotency key needed `model_version` the `Extractor` port couldn't supply.** The job key includes
  `model_version`, claimed *before* extraction, but v1's `Extractor` exposed only `Extract`. **Fixed:** added
  `Extractor.Version()`, read before `ClaimJob` (§5.1 step 2, §5.4, §5.5).
- **MAJOR — backfill "heal" couldn't enumerate the ledger.** The heal scans the ledger, but `Window`/`ReplayRange`
  require `participantID` by design, and v1 listed `--participant` optional. **Fixed:** `--heal` is per-tenant
  and `--participant` is mandatory; all-tenant *re-drive* (the `processing_state` path) stays global; a
  `ListParticipants()` helper is noted as a deferred follow-up (§6).
- **MINOR — id type.** v1 used `UUID timeline_record_id` (matching `semantic_vectors`); the correlated table is
  `processing_state` (`TEXT`), and the adapter binds `RecordID.String()`. **Fixed:** all Anchor ids are `TEXT`
  (§4.6); real in-Postgres PKs/FKs stay `UUID`.
- **Withdrawn (spec was right).** The intra-Postgres FK `extracted_*.source_job_id → enrichment_jobs(job_id)`
  does **not** violate the contract — the no-join rule is scoped to the *ledger* boundary, and both tables live
  wholly in the `MetadataStore` (contract §1.2/§5.1). Kept as-is.
- **Reworded (structure was right, rationale was wrong).** Keeping empty `causal_links` in 003 while deferring
  `assertion_revisions` to 004 is a coherent self-contained-vs-paired distinction, but the v1 "avoids a Phase-4
  re-key" justification was hollow for an empty table. **Fixed:** §4.5 now states the honest reason.
