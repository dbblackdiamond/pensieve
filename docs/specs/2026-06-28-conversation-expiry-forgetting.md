# Conversation Expiry — Summarize-then-Forget (growth control)

**Date:** 2026-06-28
**Status:** Draft v1 — for review
**Owners:** Pensieve core
**Related:** `docs/specs/2026-06-16-implementation-plan.md` §1 (named non-goals), §8 (Phase 5);
`docs/specs/2026-06-16-anchor-freshness-contract.md` §3 (retention/tombstones), §11 (GDPR non-goal);
`docs/specs/2026-06-26-phase-5-consolidation-retrieval-api.md` (consolidation, retention tiers);
`docs/Pensieve design v2.md` §16.4 (age-tier policy, *"unless there is an explicit deletion/forgetting requirement"*).

---

## 0. Why this spec exists (and what it deliberately breaks)

Pensieve is append-only by design. The two governing specs both say so in load-bearing terms:

- Design §16.4: *"Raw turns should generally be archived or compressed, **not deleted, unless there is an
  explicit deletion/forgetting requirement.**"*
- Implementation plan §1 **named non-goal:** *"GDPR / forgetting / hard deletion … true cross-store deletion
  (append-only ledger + vector + Neo4j cascade) is a designed feature, not a retrofit. Out of scope for
  Phases 0–5; tracked as a future phase. **The schema must not preclude it.**"*
- Contract §11 non-goal: *"GDPR / hard deletion (deferred) — but Anchor + resolve-via-port + tombstones
  **must not preclude it.**"*

This feature **is** that deferred work, scoped to a single, bounded driver: **bounding Pensieve's storage
growth.** A conversation that is old enough is **summarized into one self-contained, semantically-searchable
memory, and then its fine-grained artifacts across all four stores are hard-deleted.** Thousands of raw
turns, episode summaries, embeddings, extracted claims, causal links, and graph nodes collapse to **one
surviving `conversation_summary` timeline record + one semantic vector.**

Because this is the first path in Pensieve that *deletes*, the spec's job is to reconcile deletion with the
invariants the rest of the system assumes — not to hand-wave them. The three that are genuinely in tension:

1. **"Timeline is the append-only source of truth, never deleted."** We do not abandon it — we *collapse*
   the conversation to a single surviving ledger record (§3). The timeline stays the source of truth; it
   just holds a distilled trace instead of the full discourse.
2. **"Every projection points back into a live timeline record (a detached node is a bug)."** The expiry
   summary vector/record point at the *surviving* `conversation_summary` record, so they are not orphans
   (§3, §5). Everything that would dangle is deleted in the same cascade (§4) or **blocks expiry** (§6).
3. **"The ledger is engine-swappable (TimescaleDB ↔ QuestDB) and no op leaks engine specifics."**
   Arbitrary row-level DELETE is *not* cleanly portable (§7). This is the hardest problem and gets a
   dedicated spike, exactly as the Anchor portability question did in P0.5.

### Scope boundary

**In scope.** Age-based, whole-**conversation** expiry for growth control: produce a durable self-contained
summary, persist it to the semantic store (pgvector / external ANN) **and** as one surviving ledger record, then
cascade-delete the conversation's other artifacts across the ledger, MetadataStore, semantic store, and
graph. Runs on a schedule; the age threshold is an environment variable.

**Explicitly NOT in scope (named non-goals):**
- **GDPR / right-to-erasure per data subject.** This feature deletes *by conversation age*, not *by
  participant on demand*. It shares mechanism (cross-store cascade delete) with a future GDPR feature and is
  deliberately built so that feature can reuse the teardown engine (§4) — but per-subject targeting,
  legal-hold exemptions, audit-of-erasure, and "delete everything for participant P now" are out of scope.
- **Selective intra-conversation forgetting** (delete turn 7 but keep the rest). The unit is the whole
  conversation.
- **Recovering an expired conversation.** Expiry is terminal and irreversible by design; the only survivor
  is the summary.

---

## 1. The unit of work: conversation, not episode

Consolidation (Phase 5, `internal/consolidated`) operates on **episodes** — a coherent span *within* a
conversation — and **never deletes** (it tombstones, tiers, supersedes). Expiry operates on the **whole
conversation** (which spans many episodes) and **deletes**. They are different daemons with different units
and opposite stances on deletion; expiry consumes consolidation's outputs as inputs (§3.2).

A "conversation" is identified by `(participant_id, conversation_id)` — the same hard isolation key used
everywhere. Expiry always operates within one participant; cross-participant batching is never allowed.

---

## 2. Eligibility — what "old enough" and "safe to forget" mean

A conversation is **expiry-eligible** only when **all** of the following hold. The age gate is the
user-facing knob; the rest are safety gates that prevent forgetting something still in use.

### 2.1 Age gate (the env-var threshold)

`age(conversation) >= PENSIEVE_EXPIRY_AGE`, where `age` is measured from the conversation's **most recent
activity** — `now - max(timestamp_start)` over the conversation's records (equivalently, the max
`episodes.last_activity` for the conversation). We use *most-recent*, never *first*, activity: a long-running
conversation that is still touched weekly must never expire out from under an active user.

`PENSIEVE_EXPIRY_AGE` is a Go duration (e.g. `2160h` ≈ 90 days). There is **no built-in default that
deletes** — see §8: expiry is opt-in (`PENSIEVE_EXPIRY_ENABLED=false` by default), and with it disabled the
age threshold is inert.

### 2.2 Quiescence gate

- **No open/active episode.** A conversation with an episode in `status=open` whose `last_activity` is
  within the soft-close watermark is still live; not eligible.
- **Fully enriched and consolidated.** Every record's `processing_state` for every stage is `done` or
  `failed` (not `pending`/`not_started`), and every episode has an active consolidation. We never expire a
  conversation whose async tail is still being written — that would race the enrichment daemons and strand
  half-built projections. (This reuses `MetadataStore` stage status and the consolidation projection.)

### 2.3 No-live-dependents gate (the cross-conversation reference rule)

This is the subtle one. The enrichment tables (`causal_links`, `assertions`, `extracted_*`) are keyed by
**Anchor only** — they carry **no `conversation_id`** (verified against migrations 003/004). A causal link
or an active assertion in a *different, non-expiring* conversation may point **into** the conversation being
expired. Deleting the target record would leave that referrer dangling → `Resolve` returns `Missing` → the
orphan auditor fires (contract §1.3).

**Default policy (conservative, mirrors `consolidated.Retention.Eligible`):** a conversation is **not**
eligible if any of its records is **load-bearing for a conversation that is not itself expiring in this
pass**:
- it is the **target** of a `causal_link` whose **source** is in another live conversation, or
- it is the **evidence** of an **active assertion** surfaced as current belief, or
- it is a **pivotal** turn of a consolidation in another conversation (rare, but the index is global).

Such a conversation simply waits — it becomes eligible once its referrers also age out. This is the same
"load-bearing for nothing" philosophy already implemented for retention tiering
(`internal/consolidated/retention.go`), lifted to cross-conversation scope.

> Rewriting inbound references to point at the surviving `conversation_summary` record (so a referenced
> conversation *can* expire) is a deliberate **future** extension, not v1. v1 blocks; v1.x may rewrite.

### 2.4 Dry-run

`PENSIEVE_EXPIRY_DRY_RUN=true` makes the daemon log every conversation it *would* expire (with age and the
artifact counts it would delete) and perform **no** writes or deletes. Mandatory operational safety valve
for a destructive, scheduled job; recommended for the first run in any environment.

---

## 3. The survivor: a self-contained `conversation_summary`

The crux of reconciling deletion with "projections point back into a live timeline." Everything in Pensieve
is anchor-based: a semantic vector or graph node is a *pointer* into a timeline record. After expiry, the
records it would point at are gone. So the summary **must not be a pointer into the deleted discourse** — it
must be self-contained, and it must anchor to something that **survives**.

### 3.1 Two durable survivors, written before any delete

1. **One surviving ledger record**, `record_type = conversation_summary` (new enum value), appended to the
   timeline for `(participant_id, conversation_id)`. Its `Content`/`Summary` is the **self-contained
   narrative** (no anchor references to deleted turns); its `Metadata` carries distilled, denormalized
   artifacts (topics, key claims as plain text, date span, turn/episode counts) — **values, not Anchors**,
   because the Anchors are about to be deleted. `timestamp_start` is stamped at the conversation's
   last-activity edge so the survivor sorts where the conversation lived.
2. **One semantic vector** in the `SemanticStore` (external ANN at scale / pgvector MVP), `record_type =
   conversation_summary`, **anchored to the surviving ledger record from (1)** and carrying the summary
   embedding + text. Because it points at a record that is *not* deleted, it is a valid, non-orphan
   projection — the orphan auditor passes it.

This is what makes the whole feature consistent: expiry does not detach the semantic store from the
timeline; it **collapses** a conversation to a single anchor that the surviving vector legitimately points
at. Growth control still holds — one record + one vector replace the entire conversation.

### 3.2 What the summary is built from (consume consolidation, don't redo it)

Expiry is a *reducer over already-consolidated material*, not a fresh full-conversation LLM pass:
- the per-episode `episode_summary` records / `consolidated_memories` (the narrative is already distilled),
- pivotal turns, distilled `extracted_claims`, and active `assertions` for the conversation (design §16.4
  "Old memory: distilled claims, relationships, decisions"),
- reuse the existing `Summarizer` port (`internal/consolidated/summarizer.go`) — extended with a
  conversation-level entrypoint, or a sibling `ConversationSummarizer` port — with the stub (deterministic
  extractive) for `make local` and the LLM behind it for `make dev`, exactly as consolidation already does.

### 3.3 Accepted loss (state it plainly)

Expiry is forgetting. After it runs, for that conversation:
- **turn-level replay is gone** — `conversation_replay` returns only the `conversation_summary` survivor;
- **historical "as-of T" belief** reconstruction is gone (the `assertion_revisions` log for the conversation
  is deleted) — current beliefs that survive are captured as distilled claims in the summary, but the
  bi-temporal *history* is not;
- **causal chains** into the conversation are gone.

These are the deliberate cost of bounding growth, surfaced through **typed absence** at the retrieval seam
(§5), never a silent empty.

---

## 4. The teardown: ordered, idempotent cross-store cascade

No 2PC spans the vector store + ledger + Postgres + Neo4j — same constraint as ingest (contract §4). Expiry is a
**durable state machine, summary-first**, so a crash never deletes before the survivor is safe, and every
step is replayable.

### 4.1 The control record & state machine

A `conversation_expiry` row in the `MetadataStore` (new table, migration `006`) is the durable control
plane, keyed by `(participant_id, conversation_id)`:

```
states: pending -> summarizing -> summarized -> purging -> expired   (+ failed, with last_error)
```

The daemon advances one conversation through the states; on restart it resumes from the persisted state.
**The ordering invariant:** the transition into `summarized` requires the §3.1 survivors to be **durably
committed** (ledger append returned its Anchor *and* the semantic upsert acked). Only `summarized` unlocks
`purging`. We can never delete before the summary is durable.

### 4.2 Artifact inventory (what `purging` deletes)

Two deletion shapes, because the schema is mixed:

**(a) Conversation-keyed tables — `DELETE WHERE conversation_id = X` (and `participant_id`):**
- `episodes`
- `consolidated_memories`
- semantic vectors (`semantic_vectors` / external ANN `MemoryVector`) — **except** the §3.1 summary vector
- `timeline_records` — purge all **except** the one `conversation_summary` survivor (§7)

**(b) Anchor-keyed tables — delete by the conversation's anchor set `A` (no `conversation_id` column;
verified against migrations 003/004):** first enumerate `A` = all `(timeline_record_id, ts_micros)` for the
conversation (a ledger `Window`/`Replay`), then `DELETE WHERE (timeline_record_id, ts_micros) IN A`:
- `processing_state`
- `enrichment_jobs`, `extracted_entities`, `extracted_claims`, `extracted_relations`, `graph_sync_events`
- `causal_links` (by source **or** target anchor in `A` — the §2.3 gate guarantees the *other* end is also
  in `A` or this conversation isn't eligible)
- `assertions` (by source anchor in `A`), `assertion_revisions` (by evidence anchor in `A`)
- `reinforcement_signals` (anchor-keyed)
- pending outbox rows (`pgoutbox`) for those anchors

**(c) Graph (Neo4j):** `DELETE` nodes/edges `WHERE conversation_id = X` (graph nodes carry conversation
anchors per design §10.4). Reuse / generalize the existing `neo4j.Store.Purge` into a scoped
`PurgeConversation`.

Each delete is **idempotent** — re-running `DELETE WHERE …` after a crash is a no-op. The anchor-set
enumeration must run **before** the ledger purge (you need the anchors that the ledger still holds).

### 4.3 New port surface (the bulk of the work)

None of the stores has a "delete by conversation / by anchor set" method today; this is net-new across most
adapters, each with a `mem` + `sqlite`/`postgres` (+ `neo4j`/`questdb`/`timescaledb`) implementation and a
contract-suite addition:
- `TimelineStore.PurgeConversation(ctx, participant, conversation, keepAnchor)` — §7, the hard one.
- `MetadataStore.PurgeConversation(...)` / `PurgeAnchors(ctx, anchors)`.
- `EnrichmentStore.PurgeAnchors`, `BeliefStore.PurgeAnchors`, `CausalStore.PurgeAnchors`,
  `ConsolidatedStore.PurgeConversation`, `EpisodeStore.PurgeConversation`.
- `SemanticStore.PurgeConversation(ctx, participant, conversation, keepAnchor)`.
- `GraphStore.PurgeConversation(...)`.

Every new delete method is **participant-scoped and conversation-scoped** — a missing `participant_id`
predicate on a delete is a tenant-isolation bug and a contract-suite failure (mirrors the read-path
isolation invariant).

---

## 5. Retrieval seam — typed absence, not silent gaps

Per the contract's three-outcome `Resolve` (`Found | Tombstoned | Missing`) and typed field absence:
- A surviving `conversation_summary` is `Found` and searchable; `conversation_replay` over an expired
  conversation returns *only* it.
- An Anchor into an expired conversation (held by, e.g., a stale external pointer) resolves to **`Missing`
  below the expiry horizon, which the orphan auditor must treat as expected** — exactly like a
  retention-dropped record (contract §3). Expiry therefore advances a per-conversation **expiry watermark**
  the auditor consults, so a legitimately-expired conversation's absent anchors are not flagged as integrity
  failures. (If a cheap tombstone is preferred over a watermark, that is an adapter-level choice; the
  auditor contract is what matters.)
- Retrieval primitives that touch an expired conversation surface `AbsentExpired` (a new typed-absence kind,
  sibling to `AbsentTombstoned`/`AbsentPending`) so a caller distinguishes "forgotten by policy" from "not
  yet computed" from "never existed."

---

## 6. Reconciling with the invariants — checklist

- [ ] **Timeline still source of truth:** the conversation survives as one `conversation_summary` record;
      the survivor is appended (ledger-first) *before* any delete.
- [ ] **No detached projections:** the only surviving vector/graph artifact anchors to the surviving record;
      everything that would dangle is deleted in the same cascade **or** blocks expiry (§2.3).
- [ ] **Tenant isolation:** every delete carries `participant_id`; expiry never crosses participants.
- [ ] **Crash safety:** durable `conversation_expiry` state machine; summary-first ordering; every step
      idempotent; resume-from-state on restart.
- [ ] **Engine portability:** ledger purge is engine-aware (§7) and the QuestDB path is proven in CI, not
      assumed.
- [ ] **Orphan auditor coexists:** expiry watermark makes below-horizon `Missing` expected (contract §3).
- [ ] **Late writes:** a turn arriving for an `expired` conversation is rejected (or opens a fresh
      conversation epoch) — never silently resurrects a half-deleted conversation (§9 R3).

---

## 7. The hard problem: portable ledger purge (gets a spike)

Arbitrary row-level `DELETE` is **not** uniformly portable across the swappable ledger, which is precisely
the kind of leak the contract forbids:
- **TimescaleDB / sqlite / mem:** `DELETE WHERE participant_id=… AND conversation_id=… AND record_id<>keep`
  is straightforward (Timescale: fine on uncompressed chunks; compressed chunks need decompress-then-delete
  or a chunk-aware path).
- **QuestDB:** historically deletion is **partition-granular** (`DROP PARTITION`), and a conversation's rows
  are scattered across many time partitions shared with *other* conversations — you cannot drop a partition
  to delete one conversation. Row-level SQL `DELETE` support is version-dependent and not guaranteed
  efficient.

**Frozen approach (two-tier, mirrors retention in contract §3):**
1. **Logical purge (portable, immediate):** delete all *row-deletable* projections (Postgres, Neo4j,
   pgvector) — which is the bulk of the storage — and **tombstone** the conversation's ledger rows (content
   nulled / tiered out, no longer high-fidelity), advancing the expiry watermark. After this step a
   `conversation_replay` returns only the survivor; the heavy projections are physically gone.
2. **Physical reclaim (engine-specific, deferred):** the tombstoned ledger rows are reclaimed by the
   engine's native path — Timescale `DELETE`/drop; QuestDB when the whole partition ages past the retention
   horizon and is `DROP PARTITION`-ed. The `TimelineStore` port exposes `PurgeConversation`; **its physical
   completeness guarantee differs per engine and is documented in the port contract**, not hidden.

**Spike (gate, before any expiry code ships):** stand up `PurgeConversation` on **TimescaleDB and QuestDB**,
run the same contract test — insert a multi-conversation, multi-partition corpus; expire one conversation;
assert (a) all row-deletable projections gone, (b) the survivor `Found`, (c) other conversations' rows
**untouched** (the isolation failure mode), (d) the expired conversation's raw turns are no longer
high-fidelity-resolvable and the orphan auditor passes below the watermark, (e) the QuestDB path leaks no
engine-specifics into the port signature. If QuestDB cannot satisfy even the logical-purge contract, the
port is fixed here first. The QuestDB run stays in CI (standing portability proof, per contract §7).

---

## 8. Configuration (env, `PENSIEVE_`-prefixed)

| Var | Default | Meaning |
|---|---|---|
| `PENSIEVE_EXPIRY_ENABLED` | `false` | Master opt-in. A destructive scheduled job is **off** unless explicitly enabled. |
| `PENSIEVE_EXPIRY_AGE` | *(required when enabled)* | Go duration; a conversation idle longer than this is age-eligible (§2.1). **The threshold the feature is built around.** |
| `PENSIEVE_EXPIRY_DRY_RUN` | `true` | Log-only; perform no deletes (§2.4). Flip to `false` to actually expire. |
| `PENSIEVE_EXPIRY_POLL` | `1h` | How often the daemon scans for eligible conversations. |
| `PENSIEVE_EXPIRY_BATCH` | `16` | Max conversations processed per scan (backpressure). |

Loaded in `internal/cli/config.go` alongside the existing knobs; documented in `.env.example`. Safety
posture: **enabled=false, dry-run=true** by default — the most conservative combination; an operator must
make two deliberate changes before any data is deleted.

---

## 9. Daemon, wiring, CLI

- **Package `internal/expired`** (parallel to `internal/consolidated`): `expired.Daemon` with a `Run(ctx)`
  poll loop and an exported `ExpireDue(ctx)` (one batch) + `ExpireConversation(ctx, participant,
  conversation)` (one unit) so tests drive single cycles deterministically — the same shape as
  `consolidated.Daemon`.
- **Composition root:** wired in `internal/cli/{local,dev}.go` (gated on `PENSIEVE_EXPIRY_ENABLED`), and a
  one-shot CLI subcommand `pensieve expire-conversations [--dry-run]` (mirrors the existing `resync-claims`
  / backfill commands) for ad-hoc / cron-driven runs in addition to the in-process daemon.
- **Observability** (`pkg/metrics`): conversations expired, artifacts deleted per store, bytes reclaimed
  (best-effort), expiry lag (oldest eligible-but-not-yet-expired conversation), and a **dry-run preview**
  gauge. A spike in `failed` control rows is the SLO alarm.

**Residual risks (red-team backlog to confirm before coding):**
- **R1 — QuestDB physical reclaim is deferred to partition drop** (§7). Logical purge frees the projections
  (the bulk) immediately; ledger bytes for an expired conversation linger until the partition ages out.
  Acceptable for a growth-*bounding* (not space-*reclaiming-now*) goal; revisit if QuestDB row-DELETE
  matures.
- **R2 — Belief-history loss** (§3.3): expiring a conversation deletes its `assertion_revisions`, so
  bi-temporal "as-known-at K" into it is unanswerable afterward. This is forgetting by design; surfaced via
  `AbsentExpired`. Confirm product accepts it; a future option could migrate still-active assertions to the
  survivor instead of deleting.
- **R3 — Late/out-of-order writes to an expired conversation** must be rejected or routed to a fresh
  conversation epoch (§6), never resurrect a half-deleted one. The `conversation_expiry` control record is
  the guard; ingest consults it.
- **R4 — Cross-conversation references block expiry indefinitely** (§2.3) if a long-lived conversation keeps
  referencing an old one. v1 accepts the wait; v1.x reference-rewrite removes it.
- **R5 — Anchor-set enumeration cost**: building `A` for a huge conversation is a full conversation scan; do
  it once, before purge, and batch the anchor-keyed deletes.

---

## 10. Beads (signal-first TDD)

- **E-0** Spike: portable `TimelineStore.PurgeConversation` on TimescaleDB + QuestDB; same contract suite;
  isolation + survivor + orphan-auditor assertions (§7). **Gate for everything below.**
- **E-1** Migration `006_conversation_expiry` (control table + expiry watermark) + `conversation_summary`
  record type + `AbsentExpired` typed-absence kind.
- **E-2** Eligibility evaluator: age + quiescence + fully-enriched/consolidated + no-live-dependents
  (§2); reuse/extend `Retention.Eligible` to cross-conversation scope. Behavioral tests per gate.
- **E-3** Conversation summarizer (reduce over consolidations + distilled claims; stub + LLM behind the
  port); self-contained output (no live anchors) test.
- **E-4** Survivor write path: ledger-first `conversation_summary` append + semantic upsert, idempotent;
  durable `summarized` transition only after both ack (§4.1). Crash-before-delete test.
- **E-5** Cascade teardown: per-store `Purge{Conversation,Anchors}` methods + adapters + contract-suite
  isolation tests (other conversations untouched; participant scoping). Idempotent re-run test.
- **E-6** State-machine daemon `internal/expired` + resume-from-state-on-restart test; dry-run path.
- **E-7** Config (`PENSIEVE_EXPIRY_*`) + `.env.example` + `cli/{local,dev}.go` wiring +
  `expire-conversations` CLI + metrics.
- **E-8** Retrieval-seam integration: expired conversation surfaces `AbsentExpired`; orphan auditor passes
  below the expiry watermark; `conversation_replay` returns only the survivor.

**Phase exit:** with `PENSIEVE_EXPIRY_ENABLED=true`, `PENSIEVE_EXPIRY_AGE` set, and dry-run off, the daemon
expires an aged conversation — leaving exactly one searchable `conversation_summary` (ledger + semantic),
every other artifact deleted across ledger/MetadataStore/semantic/graph, other conversations untouched, the
orphan auditor green, and a semantic query for the conversation's topic returning the survivor — verified in
`make local` (mem/sqlite) and `make dev` (Timescale + Postgres + pgvector + Neo4j), with the QuestDB
purge path green in CI.
```
