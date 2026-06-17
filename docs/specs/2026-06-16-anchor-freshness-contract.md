# Anchor, Freshness & Portability Contract

**Date:** 2026-06-16
**Status:** Draft v2 — hardened against a two-round adversarial red-team (see §12 resolution log). **Hard gate** before migration `001` / any Phase-1 code.
**Owners:** Pensieve core
**Related:** `docs/specs/2026-06-16-implementation-plan.md` §3.5; `docs/Pensieve design v2.md` §6, §7, §9, §12, §13, §14, §16, §17

---

## 0. Why this spec gates everything

The decisions here fix the **identity, column shape, store boundaries, write atomicity, and freshness
semantics** that every table, adapter, daemon, and retrieval primitive in Phases 1–5 depends on. They are
cheap to state now and ruinous to change later. The contract is **frozen** by this spec plus a spike that
proves the `TimelineStore` port on **TimescaleDB and QuestDB** with one suite — and, critically, the
QuestDB adapter + its engine-backed suite are **kept in CI**, not thrown away (§7).

Frozen decisions:

1. The pointer is `Anchor{RecordID uuid.UUID, TSMicros int64}` — integer micros, not `time.Time` (FD-1).
2. `TimelineStore` is backend-agnostic; `Append` is synchronous read-your-writes; idempotency is
   time-bounded and **in the ledger** (FD-2).
3. `Resolve` has **three outcomes** — `Found` / `Tombstoned` / `Missing`; the orphan auditor fails only
   above the retention horizon (FD-3).
4. Ingest is **ledger-first with reconciliation**; there is no cross-store 2PC (N1).
5. Relational companion data lives in `MetadataStore` (Postgres) and never SQL-joins the ledger.
6. `episode_id` is **derived** for `raw_turn`; **write-once** for synthetic records; conversation-scoped (FD/C7).
7. Freshness is first-class, batched, and computed from the Anchor (N4); field absence is typed.
8. Belief is bi-temporal; revisions **snapshot content**; open intervals use a `+∞` sentinel (FD-4).
9. The semantic projection uses pgvector, or a **dedicated document schema** in an external ANN vector service (N2/N3).

---

## 1. Decision 1 — The `Anchor` pointer (FD-1)

### 1.1 The type (frozen)

```go
// Package: internal/memory (dependency-free domain types)

// Anchor is the universal pointer into the timeline — the ONLY way any projection
// references a timeline record. It is a comparable value (valid Go map key).
type Anchor struct {
    RecordID uuid.UUID // timeline_record_id — unique only WITH the timestamp
    TSMicros int64     // timestamp_start as microseconds since Unix epoch, UTC
}
```

**`TSMicros`, not `time.Time`.** A Go `time.Time` carries a monotonic-clock reading, a `*time.Location`,
and a nanosecond field; `==` on two `time.Time`s for the same instant routinely returns false, and it is
unsafe as a map key. The contract requires the Anchor to be **byte-identical** across the ledger,
pgvector / the ANN vector service, the wire, and Go map keys used to align batched `Resolve` results — only an integer micros
value satisfies that. Stamp via `t.UTC().UnixMicro()`; never store nanoseconds.

### 1.2 Why composite, not the bare UUID

`timeline_record_id` alone is **not a sufficient pointer**: the ledger PK is `(timeline_record_id,
timestamp_start)` (§7.3); every candidate engine partitions by time and **none guarantee a global unique
index or FK on an arbitrary id**:
- TimescaleDB: a unique/PK on a hypertable must include the partition column; FKs referencing a hypertable
  are unsupported.
- QuestDB: no unique constraints or FKs at all; lookups are efficient only when they prune to a partition.

**The rule that makes everything portable:** there is **no ledger operation that looks up a record by id
without its time.** `Resolve` *requires* `Anchor.TSMicros`. (This rule is scoped to the **ledger**;
`MetadataStore` rows keyed by Anchor are fine — see §5.) Any access pattern wanting id-without-time is a
design smell and must carry the Anchor.

### 1.3 Referential integrity is application-enforced

No engine enforces a cross-store or in-store FK on the id, so Pensieve enforces it:
- **Construction:** projections obtain an `Anchor` only from `Append`'s return value or another valid
  Anchor — never fabricated.
- **Orphan auditor (CI + background):** sample projection rows, batch their anchors into `Resolve`, and
  fail on a `Missing` outcome **only when `anchor.TSMicros >= retention_horizon`** (§3 reconciles this
  with retention). A bogus anchor above the horizon MUST be caught.

### 1.4 Serialization (portability-critical)

Wire form: `{ "record_id": "<uuid>", "ts": "<RFC3339 with microseconds, Z>" }`; in memory the canonical
form is the `int64`. The pair always travels together; a serializer that drops `ts` is a bug. Round-trip
is verified by contract test #1 (§2.4), including use as a `map[Anchor]T` key.

---

## 2. Decision 2 — `TimelineStore`, the backend-agnostic ledger port (FD-2, FD-3)

### 2.1 The port (frozen surface)

```go
type TimelineStore interface {
    // Append is SYNCHRONOUS read-your-writes: the row is visible to a subsequent
    // Resolve/Replay before Append returns. Idempotent on record.IdempotencyKey
    // within a bounded recent window (§2.2): a duplicate returns the existing Anchor
    // and does NOT write again. (QuestDB: PG-wire INSERT or ILP-with-commit-wait —
    // never fire-and-forget ILP.)
    Append(ctx context.Context, record *memory.TimelineRecord) (memory.Anchor, error)

    // Resolve is a point lookup WITHIN each anchor's time partition. Result slice is
    // index-aligned to the input; each slot is one of three outcomes (§2.3).
    Resolve(ctx context.Context, anchors []memory.Anchor) ([]ResolveResult, error)

    Replay(ctx context.Context, participantID, conversationID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)
    ReplayRange(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)
    Window(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)
    Latest(ctx context.Context, participantID uuid.UUID, n int) ([]*memory.TimelineRecord, error)
    RangeAround(ctx context.Context, anchor memory.Anchor, before, after int) ([]*memory.TimelineRecord, error)
}

type ResolveResult struct {
    Kind   ResolveKind        // Found | Tombstoned | Missing
    Record *memory.TimelineRecord // set iff Found
    Tier   string             // set iff Tombstoned (e.g. "compressed", "archived", "dropped")
}
```

**Total order.** Every ordered read (`Replay`, `ReplayRange`, `Window`, `Latest`, and `RangeAround`'s
before/after relation) orders by the total key **`(timestamp_start, timeline_record_id)`**, so same-instant
ties are deterministic across engines and `RangeAround`'s anchor is unambiguous.

**Half-open windows.** All `[from,to)` ranges are half-open; adapters use `ts >= from AND ts < to`, never
SQL `BETWEEN` (QuestDB `BETWEEN` is inclusive on both ends → off-by-one).

**Forbidden in the port and in `memory.TimelineRecord`:** hypertable/continuous-aggregate concepts,
server-side JSONB query, SQL joins, FKs, any "lookup by id without time", any engine-specific type.

### 2.2 The record & idempotency (portable column model)

`memory.TimelineRecord` carries the §7.3 columns plus `idempotency_key`. Cross-engine modeling:

| Field | Role | TimescaleDB | QuestDB |
|---|---|---|---|
| `timestamp_start` | partition + order axis | hypertable dim, `TIMESTAMPTZ` | **designated timestamp**, `PARTITION BY DAY` |
| `participant_id`, `conversation_id`, `record_type`, `role` | **bounded** filter dims | indexed columns | **`SYMBOL`** (indexed) |
| `timeline_record_id`, `turn_id`, `episode_id`, `event_id`, `claim_id` | high-cardinality ids | `UUID`/indexed where needed | **plain `VARCHAR`/`UUID`, never `SYMBOL`** |
| `idempotency_key` | dedup | `UNIQUE` index | in-ledger, time-bounded dedup (§ below) |
| `content`, `summary` | payload | `TEXT` | `VARCHAR` |
| `metadata` | **opaque blob** | `JSONB` (stored, never server-queried) | `VARCHAR` (JSON string) |

**Cardinality rule:** modeling a high-cardinality id as a QuestDB `SYMBOL` bloats the symbol table.
Bounded dims are SYMBOLs/indexed; ids are plain columns, reachable only as a within-time-window point
lookup.

**`metadata` opacity:** `metadata` is stored and returned but **never filtered server-side** (QuestDB has
no JSONB). No Phase 1–5 flow may filter on a metadata field; a field that needs filtering is promoted to a
bounded column or to the `MetadataStore`. (An external vector service's filter whitelist must follow the same rule — §8.)

**Idempotency (FD-2):** the dedup guard lives **in the ledger row**, and the dedup check is
**partition-pruned over a bounded window**: `WHERE idempotency_key = $k AND timestamp_start >= now() - W`.
This keeps dedup *atomic with the write* (one store, no cross-store race — §4) and avoids the forbidden
all-time id scan. On TimescaleDB a `UNIQUE` index handles it across all time (W is irrelevant); on QuestDB
(no unique constraints / no high-cardinality index) the adapter does the pruned read-before-write and W
matters.

**`W` is frozen at 1h.** Delivery is a **synchronous gRPC/REST API**; duplicates arise only from client
timeout+backoff retries (seconds–minutes), so a 1-hour lookback covers the retry horizon with wide margin
while keeping the QuestDB dedup read at ~1 partition. **Bulk backfill/replay is a separate, non-`W`
idempotency path** (it carries the original `Anchor` / is idempotent against the target store), so an
arbitrarily-old replay never depends on `W`. Revisit `W` only if ingest later becomes queued/redelivered
or offline-buffered (contract §12 R1).

### 2.3 Portability matrix (corrected)

| Required op | TimescaleDB | QuestDB |
|---|---|---|
| `Append` (sync, idempotent) | `INSERT` (unique on key, recent window) | PG-wire `INSERT` / ILP **commit-wait**; pruned dedup read |
| `Resolve([]Anchor)` | `WHERE (timeline_record_id, timestamp_start) IN ((…),(…))` (row-tuple IN) | **N pruned point queries** (`ts = $tsᵢ AND id = $idᵢ`) — no row-tuple IN; cost = N × partition-prune |
| `Replay`/`Window`/`ReplayRange` | time + dim index scan, `ts>=from AND ts<to` | `WHERE ts>=from AND ts<to AND symbol=… ORDER BY ts, id` |
| `Latest(participant, n)` | `ORDER BY ts DESC LIMIT n` | `WHERE participant_id=$p ORDER BY timestamp_start DESC LIMIT n` (**not** `LATEST ON`, which is one row per key) |
| `RangeAround(anchor, before, after)` | two windowed reads around `anchor.TSMicros` | two windowed reads around `anchor.TSMicros` |
| retention / compression / archival | native policies → tombstone/horizon | TTL / `DROP PARTITION` → tombstone/horizon |

**Batched `Resolve` cost (frozen):** QuestDB has no row-tuple `IN`, so `Resolve([]Anchor)` is **N
partition-pruned point queries**. The orphan auditor and any batch resolver budget for N round-trips on the
scale engine; callers prefer time-range reads (`Replay`/`Window`) over large anchor batches where possible.

### 2.4 Contract test suite — runs on every adapter; **the engine-backed runs are permanent CI** (FD/C9, N6)

`mem`/`sqlite` fakes are convenience-only and do **not** prove the load-bearing properties; the
TimescaleDB and **QuestDB** adapters run the *same* suite in CI (testcontainers), and the QuestDB adapter
is **kept**, not deleted with the spike (§7).

1. **append-then-resolve + Anchor identity:** round-trip each returned `Anchor` through JSON and as a
   `map[Anchor]T` key; assert struct equality and `Found`.
2. **idempotency:** append same `idempotency_key` twice **across a simulated process restart**; assert one
   ledger row, same Anchor, no duplicate on `Replay` (proves dedup is reconstructible from the ledger
   alone — N1).
3. **synchronous visibility (engine-backed):** `Append` then *immediately* `Resolve` in the same session →
   `Found`. Fails against fire-and-forget ILP.
4. **ordered replay:** out-of-order appends return strict `(timestamp_start, timeline_record_id)` order.
5. **participant isolation:** no read returns another participant's rows.
6. **half-open bounds:** boundary record at `to` excluded, at `from` included, exactly once.
7. **latest-N & range-around:** correct counts, deterministic ties, anchor included once.
8. **resolve outcomes:** missing-never-written → `Missing`; **retention-dropped → `Tombstoned`**, and the
   orphan auditor passes for a below-horizon `Missing`/`Tombstoned`, fails for an above-horizon bogus anchor.
9. **pruning (PERMANENT, engine-backed):** over ≥10k rows / ≥3 partitions, `EXPLAIN` the **bind-variable**
   `Resolve` and the **batched** shape the adapter actually emits; assert interval/partition pruning
   (QuestDB) / chunk exclusion (Timescale) and **fail on a full/table scan**. This assertion lives in the
   permanent suite, not just the spike.

### 2.5 Ledger schema is provisioned per-adapter (C10)

The shared `golang-migrate` set (`migrations/`) provisions **Postgres only** — the `MetadataStore` and the
TimescaleDB ledger when co-located. **QuestDB ledger DDL is owned by the `repo/timeline/questdb` adapter's
own bootstrap** (`SYMBOL`/designated-timestamp/`PARTITION BY`), not the shared SQL set — the same pattern
the plan already uses for the Neo4j bootstrap. QuestDB's `ALTER` limitations (no arbitrary column type
change; partitioning fixed at create) are a **frozen constraint** on future ledger schema evolution: ledger
columns are additive-only across engines.

---

## 3. Decision 3 — Retention reconciliation: three Resolve outcomes (FD-3)

Projections hold anchors to raw turns forever (append-only), but retention legitimately **removes ledger
rows** (TimescaleDB compression/archival; QuestDB `DROP PARTITION`). Without reconciliation, the first
retention sweep turns every projection anchor below the horizon into a false orphan.

- A retention/compression/archival action records a **tombstone or a per-tier retention watermark**.
- `Resolve` returns `Tombstoned(tier)` for an anchor below the watermark whose row was tiered out, distinct
  from `Missing` (never existed) and `Found`.
- The orphan auditor (§1.3) fails on `Missing` **only above the `retention_horizon`**. Below it,
  `Missing`/`Tombstoned` is expected.

This lets Phase-5 age-tiering and the integrity auditor coexist; without it they are mutually destructive.

---

## 4. Decision 4 — Ingest is ledger-first with reconciliation; no 2PC (N1)

Once the ledger is QuestDB, `Ingest` touches **three** systems with no shared transaction: the ledger
(QuestDB), `processing_state`/companion data (Postgres `MetadataStore`), and the enrichment queue. The
contract freezes the write order and recovery so partial failures self-heal:

1. **Ledger append first** (source of truth), idempotent via the in-ledger key (§2.2). A retry after any
   later-step crash **dedups against the ledger** — which is exactly why idempotency lives in the ledger,
   not Postgres (a Postgres-side key would let a ledger-write failure reserve a key pointing at a phantom
   Anchor, and a Postgres-side failure after a ledger write would let the retry double-append).
2. **`MetadataStore.InitProcessing`** (upsert; safe to repeat).
3. **Enqueue** the enrichment task (the task carries the full `Anchor`, never a bare id — see §5).

**Recovery:** a record that has a ledger row but is missing `processing_state`, or is `pending` but never
enqueued, is healed by the generic **backfill** scan (plan P3-6) driven off `MetadataStore.OldestPending`.
Net invariant: **idempotency and enrolment are reconstructible from the ledger alone.** No interleaving
produces a duplicate ledger row, a phantom Anchor, or a silently never-enriched record.

---

## 5. Decision 5 — Store decoupling, freshness, and typed absence (N4)

### 5.1 The boundary (unchanged) + the no-join rule

| Store | Holds | Backend | Swaps with ledger? |
|---|---|---|---|
| `TimelineStore` | `timeline_records` | TimescaleDB → QuestDB | **is** the swap |
| `MetadataStore` | `episodes`, `assertions`, `assertion_revisions`, `causal_links`, `processing_state`, enrichment | PostgreSQL | no |
| `SemanticStore` | embeddings + Anchor | pgvector / external ANN service | no |
| `GraphStore` | nodes/edges + Anchor | Neo4j | no |

Companion stores **never SQL-join the ledger**; access is `query meta → []Anchor → Resolve`. This is what
makes the ledger a one-adapter swap.

### 5.2 Freshness is batched and computed from the Anchor

```go
type FieldState[T any] struct { Kind FieldKind; Value T } // Present | AbsentNotApplicable | AbsentPending

type ProjectionFreshness struct { Vector, Episode, Enrichment, Causal, Graph StageStatus } // pending|done|failed + lagMicros
```

- `MetadataStore` exposes a **batch** `GetProcessingState(ctx, anchors []Anchor) ([]ProcessingState, error)`
  so a retrieval of N evidence items is **one** read, not N+1.
- Stage **lag is computed from `Anchor.TSMicros`** (`nowMicros - anchor.TSMicros`), never a second ledger
  round-trip — the Anchor already carries the time.
- The normalized `Evidence` shape carries `Anchor`, `Source`, `RecordType`, `Snippet`, plus
  `FieldState`-wrapped `EpisodeID`/`SemanticScore`/`CausalRole`/`BeliefStatus`/`GraphRels`, and
  `ProjectionFreshness`. Field absence is **typed**: `AbsentNotApplicable` (not part of this strategy) vs
  `AbsentPending` (projection not yet complete).

### 5.3 Read-your-writes rule

The synchronous ledger read is always complete and authoritative (§2.1). Retrieval primitives that depend
on async projections surface freshness and must not mask the live tail: "what did I just say?" resolves
against the timeline directly; projected fields for tail records report `AbsentPending`, not a false empty.

**The `EnrichmentTask`/`Queue` carries the full `Anchor`**, so every daemon can `Resolve` (which requires
the TS). The "no id-without-time" rule (§1.2) is scoped to **ledger** lookups; `processing_state` keyed by
Anchor in Postgres is fine.

---

## 6. Decision 6 — Episode membership: derived, conversation-scoped, with write-once synthetics (C7, C8)

### 6.1 Membership predicate (frozen)

```
member(record, E) ⇔
    record.participant_id  = E.participant_id
AND record.conversation_id = E.conversation_id        -- C7: episodes are per-conversation discourse
AND E.start_time <= record.timestamp_start < E.end_time   -- end_time = +∞ sentinel for open episodes
```

`conversation_id` is mandatory: a participant in two overlapping conversations otherwise matches the wrong
episode.

### 6.2 `raw_turn` derived; synthetic records write-once (resolves C8)

- **`raw_turn`** carries **no** `episode_id`; membership is always derived by the predicate. No read path
  consults a denormalized `episode_id` for raw turns. (The "advisory column" idea is dropped — keeping it
  would mean UPDATEing the append-only ledger, which QuestDB is poor at.)
- **Synthetic enrichment records** (`episode_summary`, `assertion_created`, `causal_link_created`, …) are
  server-stamped at *processing* time, so their `timestamp_start` lies relative to the discourse they
  describe and the derived predicate would place them in the wrong episode. They therefore carry an
  **explicit, write-once, never-backfilled `episode_id`** set at creation. Derivation does not apply to them.

### 6.3 Correction

Boundary correction updates `episodes` rows only (`start_time`/`end_time`/`status`); a merge/split creates
**new** episode rows + an `episode_reassigned` audit record. Because `raw_turn` membership is derived,
correction needs **zero downstream backfill**. `episode_id` is stable once minted.

---

## 7. The spike — and what survives it (FD/C9, N6)

**Scope:** prove the `TimelineStore` port (§2.1) on both engines with the same suite. Build the `Anchor`
+ minimal `TimelineRecord`, the port + **`timescaledb` and `questdb` adapters**, the §2.4 suite +
testcontainers stand-up, and a `pgvector` co-location stub.

**What does NOT get thrown away:** the **QuestDB adapter and the engine-backed contract+pruning suite
(§2.4, incl. the permanent #9) stay in CI.** Only the pgvector stub and any scaffolding are throwaway. The
portability claim decays the moment QuestDB stops running in CI, so it keeps running.

**Acceptance (all must hold):**
1. §2.4 suite green on TimescaleDB **and** QuestDB, identical signatures.
2. EXPLAIN proves pruning on the **bind-variable** `Resolve` and the **batched** shape over ≥10k rows / ≥3
   partitions (no full/table scan) — as a **permanent** assertion.
3. An Anchor round-trips byte-identically (int64 micros) through the pgvector stub and back into `Resolve`,
   including as a `map[Anchor]T` key.
4. Idempotency holds across a simulated restart (dedup from ledger alone); the orphan auditor catches a
   bogus above-horizon anchor and passes a below-horizon tombstone.
5. This spec merged.

If QuestDB can't satisfy the port without leaking engine-specifics, **the port is fixed here before Phase 1.**

---

## 8. Decision 9 — Semantic projection: pgvector, or a dedicated schema in an external ANN service (N2, N3)

A generic document-chunk schema in an external vector service typically has **no `timestamp_start`** and
does not whitelist `timeline_record_id`/`participant_id`/`conversation_id` as filter fields, so it cannot
store or filter a Pensieve Anchor natively. **Decision: any external ANN backend gets a dedicated document
schema for Pensieve** (a `MemoryVector`), rather than overloading a generic chunk schema.

### 8.1 The dedicated schema

A `MemoryVector` document carrying, as **first-class filterable fields**: `timeline_record_id`,
`timestamp_start` (micros), `participant_id`, `conversation_id`, `record_type`, `embedding`,
`embedding_model_version`, `content`, `summary`, `topics[]`; collection-scoped per participant/tenant. The
vector service must whitelist the time/participant/conversation dimensions as filter fields; the Pensieve
side is a `SemanticStore` adapter targeting `MemoryVector`.

pgvector remains the simple default and stores the Anchor natively; an external ANN service is the
scale-out path.

### 8.2 Re-embedding requires a centroid/cluster rebuild (N3)

A centroid/IVF index is the **mean of cluster embeddings**, with each vector assigned to a cluster. A model
migration that rewrites `embedding` in place leaves stale cluster assignments and stale centroid means →
**silent ANN recall decay**. Therefore re-embedding an IVF-indexed backend is **not** a per-vector update;
it requires a **recluster / centroid-rebuild pass**. This is a frozen operational prerequisite of any
`embedding_model_version` bump on such a backend (pgvector without an ANN index is unaffected).

---

## 9. Decision 7/8 — Bi-temporal belief (FD-4, N5)

### 9.1 Two axes
- **Valid time** (`valid_from`, `valid_until` on `assertions`): when the belief was true in the world.
- **Decision time** (`decision_time` on `assertion_revisions`): when Pensieve learned it.

### 9.2 The two records (frozen roles)
- **`assertions`** = mutable **current view** (`status`, `superseded_by_claim_id`, `valid_from`,
  `valid_until`).
- **`assertion_revisions`** = append-only **temporal source**, one row per change, carrying the
  **content snapshot** so the log alone reconstructs belief *value* over time:
  ```
  revision_id, claim_id, change_type (created|revised|superseded|invalidated),
  subject, predicate, object,                 -- FD-4: content snapshot AS OF this change
  prior_status, new_status, valid_from, valid_until,
  decision_time, evidence_anchor (Anchor), confidence
  ```

### 9.3 Frozen semantics
- **`decision_time` = the `timestamp_start` of the `assertion_revised` timeline record** (N5) — one stamp
  written to both the timeline record and the revision row, never an independent Postgres `now()`, so the
  log never disagrees with its own timeline anchor.
- **Open intervals use a `+∞` sentinel** (`'infinity'::timestamptz` / `max_micros`), never NULL, for
  `valid_until` **and** `episodes.end_time`. Predicates are `valid_from <= T AND T < valid_until` and match
  the open case via the sentinel.
- **current-belief:** `assertions WHERE status='active'`.
- **historical as-of valid-time T:** belief whose `[valid_from, valid_until)` contains T.
- **bi-temporal as-known-at K:** replay `assertion_revisions WHERE decision_time <= K`, reconstructing the
  triple from the log; the motivating query is `valid_time ≈ T1 AND decision_time < T2`.

---

## 10. What this spec freezes (reviewer checklist)

- [ ] `Anchor{RecordID, TSMicros int64}`; comparable map key; no id-without-time **ledger** op.
- [ ] `Append` synchronous read-your-writes; idempotency time-bounded, in-ledger.
- [ ] `Resolve` → `Found`/`Tombstoned`/`Missing`; auditor fails only above retention horizon.
- [ ] Ingest ledger-first; reconciliation via backfill; no phantom/duplicate/never-enriched interleavings.
- [ ] `TimelineStore` surface portable; total order `(ts, id)`; half-open windows; no `LATEST ON` for latest-N.
- [ ] Batched `Resolve` = N pruned point queries on QuestDB (cost budgeted).
- [ ] Pruning EXPLAIN on bind-variable + batched shapes is a **permanent** engine-backed CI gate.
- [ ] Ledger DDL per-adapter bootstrap; ledger columns additive-only (QuestDB ALTER limits).
- [ ] `MetadataStore` never joins the ledger; batch `GetProcessingState`; lag from `Anchor.TSMicros`.
- [ ] `raw_turn` membership derived + conversation-scoped; synthetic records write-once `episode_id`.
- [ ] `assertion_revisions` snapshots content; `decision_time` = `assertion_revised` record TS; `+∞` sentinel.
- [ ] Semantic = pgvector, or a dedicated `MemoryVector` schema in an external ANN service; re-embed reclusters it.
- [ ] `EnrichmentTask`/`Queue` carries the full `Anchor`.

---

## 11. Non-goals

- Building any Phase-1+ feature (consumers of this contract).
- Partition granularity / retention thresholds (Phase 1 tuning; the port is agnostic).
- GDPR / hard deletion (deferred) — but Anchor + resolve-via-port + tombstones must not preclude it.
- Multi-region clock authority beyond "server stamps `timestamp_start` at receive time" and "`decision_time`
  = the revision record's TS" (§9.3).

---

## 12. Resolution log & residual risks

**Resolved from the red-team (2026-06-16, two rounds):** Anchor→int64 micros (FD-1); synchronous Append +
in-ledger time-bounded idempotency (FD-2, dissolves the C1 lane ambiguity and the C4 full-scan);
three-outcome Resolve + retention horizon (FD-3); ledger-first ingest with reconciliation (N1);
conversation-scoped derived membership + write-once synthetics (C7/C8); batched freshness from the Anchor
(N4); content-snapshot bi-temporal revisions + `decision_time` authority + `+∞` sentinel (FD-4, N5);
dedicated vector schema + recluster-on-reembed (N2/N3); permanent QuestDB+pruning CI (C9/N6); per-adapter
ledger DDL (C10); total order, half-open, `Latest` fix (M2/M3/C2a).

**Residual risks to watch:**
- **R1 — QuestDB dedup window `W` = 1h (resolved 2026-06-16).** Delivery is a synchronous API; duplicates
  are client timeout+backoff retries only (seconds–minutes), so `W=1h` covers the horizon with margin and
  the dedup read stays ~1 partition. Bulk backfill/replay uses a separate non-`W` idempotency path. The
  idempotency-across-restart test (#2) guards correctness; the pruning test (#9) guards cost. **Reopen only
  if ingest becomes queued/redelivered (→ W~24–48h) or offline-buffered (→ W~3–7d or a durable
  idempotency index).**
- **R2 — an external ANN schema depends on work outside this repo.** If it slips, pgvector carries the
  MVP; the external ANN service is the scale-out follow-on (plan reflects this).
- **R3 — `decision_time` = revision-record TS** assumes a single stamping host per supersession; multi-region
  is a named non-goal.
- **R4 — Tombstone bookkeeping** adds write cost to retention; if a tombstone is lost, an anchor reads as
  `Missing` below the horizon (auditor ignores it there, so it degrades to a silent dangling pointer rather
  than a false alarm). Acceptable; revisit if hard deletion lands.
