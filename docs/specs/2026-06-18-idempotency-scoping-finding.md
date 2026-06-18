# Finding: idempotency keys are global, not participant-scoped

**Date:** 2026-06-18
**Status:** Open — design question to revisit (no change made; behaviour is as designed)
**Area:** Phase 1 ingest dedup (`TimelineStore` ledger adapters)
**Found via:** manual testing (`scripts/a2_idempotency.sh` failed on re-run; see §Evidence)

---

## 1. Summary

The ingest idempotency guard deduplicates on `idempotency_key` **alone**, within a
time window `W`. It is **not scoped by `participant_id` or `conversation_id`**. Two
different participants (tenants) that submit the same `idempotency_key` string within
`W` will collide: the second writer's `Append` returns the **first** participant's
anchor and writes no row. This is consistent with the current contract (keys are
assumed globally unique, like request UUIDs), but it is a latent **cross-tenant
correctness/isolation hazard** if a client ever derives keys from non-globally-unique
material (e.g. `"turn-1"`, a per-conversation counter, a content hash).

This is **not a bug against the current spec** — it is a design assumption worth a
conscious decision, because participant isolation is otherwise a hard boundary in
Pensieve (every read path is participant-scoped and mandatory).

## 2. Evidence

The dedup read-before-write query (shared by the TimescaleDB and QuestDB adapters):

- `internal/repo/timeline/sqlledger/ledger.go:117` and `:165`
  ```sql
  WHERE idempotency_key = $1 AND timestamp_start >= $2 LIMIT 1
  ```
  No `participant_id` / `conversation_id` predicate.
- Supporting index is `(idempotency_key, timestamp_start)` —
  `internal/repo/timeline/timescaledb/timescaledb.go:76`.
- Concurrent-dedup advisory lock is keyed on `hash(idempotency_key)` only —
  `internal/repo/timeline/timescaledb/timescaledb.go:36`, `sqlledger/dialect.go:44`.
- The `mem` adapter mirrors this: a single `byKey map[string]memory.Anchor` keyed by
  the bare key — `internal/repo/timeline/mem/mem.go:26`.

Reproduction (against persistent dev Postgres): `scripts/a2_idempotency.sh` originally
used literal keys `key-A`/`key-B`. A second run within `W` deduped against the first
run's rows (a *different* participant), so the repeat returned the old anchor and
replay under the new participant found zero rows. The script was fixed to derive
per-run-unique keys; the underlying global-key behaviour is what this finding records.

```
$ psql ... -c "SELECT idempotency_key, participant_id FROM timeline_records WHERE idempotency_key IN ('key-A','key-B');"
key-A|f27ef647-388e-4d61-b61b-5c45a84d942c
key-B|f27ef647-388e-4d61-b61b-5c45a84d942c   # both under one participant, from a prior run
```

## 3. Why it is currently this way (design intent)

Implementation plan §4 / Phase 1 (`docs/specs/2026-06-16-implementation-plan.md`)
defines the dedup as a **windowed read-before-write in the ledger**, reconstructible
from the ledger alone:

> `idempotency_key = $k AND timestamp_start >= now() - W` … **W = 1h** (sync API +
> short retries).

The window exists because neither candidate engine can enforce a plain `UNIQUE`
index that omits the partition column (Timescale hypertable) or any unique constraint
at all (QuestDB). The key was treated as globally unique by assumption; participant
scoping was not stated as a requirement. So the current behaviour matches the written
contract — the omission is of a *requirement*, not of an *implementation*.

## 4. Risk / impact

- **Cross-tenant collision (correctness + isolation):** if two participants reuse a
  key string within `W`, participant B's turn is silently dropped and B receives A's
  anchor. Participant isolation — a hard boundary elsewhere — is bypassed on the write
  path.
- **Likelihood depends entirely on client key discipline.** With true UUID keys,
  collision probability is negligible. With human/derived keys (`"t1"`, counters,
  content hashes) it is real. The quickstart examples (`t1`/`t2`/`t3`) and the
  original test script both used colliding literals, which shows how easy the trap is
  to fall into.
- **Information leak surface:** returning another participant's `Anchor` (record id +
  ts) to participant B is itself a minor cross-tenant leak.

## 5. Options to consider (when revisited)

1. **Scope the dedup key by participant (recommended default).** Add
   `participant_id` (and possibly `conversation_id`) to the dedup predicate, the
   supporting index, and the advisory-lock hash input. Makes idempotency a
   *per-tenant* guarantee, consistent with every read path. Cost: index change +
   adapter edits across `sqlledger`, `timescaledb`, `questdb`, `mem`, and the
   `timelinetest` contract suite; ledger columns are additive-only so this is
   compatible (the predicate adds an existing column).
2. **Keep keys global but enforce/validate global uniqueness.** Require keys to be
   UUIDs (reject non-UUID keys at the API), documenting that idempotency is a global
   namespace. Cheaper, but pushes the burden onto every client and still leaks A's
   anchor to B on a (now-invalid) collision.
3. **Hybrid:** server-side namespacing — store the effective key as
   `participant_id || ':' || client_key` so global uniqueness is guaranteed
   regardless of client discipline, without changing the query shape. Equivalent to
   (1) in effect; localizes the change to write/lookup key construction.

## 6. Recommendation

Lean toward **Option 1 / 3** (participant-scoped idempotency) so the write path
matches Pensieve's participant-isolation invariant and is robust to non-UUID client
keys. Defer until it is sequenced against the concurrent-ingest hardening already
carried forward (the QuestDB `MetadataStore UNIQUE(idempotency_key)` path — plan
P1-6a — would also need the participant column). Until then:

- **Decision needed:** is idempotency a per-participant or a global guarantee?
- **Interim mitigation:** clients should send globally-unique (UUID) idempotency keys;
  the quickstart and any sample scripts should not use literal/colliding keys.

## 7. Follow-ups

- [ ] Decide scoping (per-participant vs global) — owner: TBD.
- [ ] If scoped: update dedup predicate + index + advisory-lock input across all four
      ledger adapters and the `timelinetest` contract suite (add a same-key/
      different-participant → two rows assertion).
- [ ] Align with plan P1-6a (QuestDB concurrent-dedup `UNIQUE`) so both land together.
- [ ] Update `docs/quickstart.md` to use unique idempotency keys (avoid the literal
      `t1`/`t2`/`t3` collision trap).
