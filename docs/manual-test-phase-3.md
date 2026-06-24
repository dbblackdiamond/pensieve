# Manual Test Scripts — Phase 3 (`make dev`)

The runnable scripts that exercise Phase 3 (the shared structured enrichment
substrate) live in [`../scripts/`](../scripts) as the **`c*` series**. This document
describes what each one does; the source of truth is the `scripts/` directory.

> **Scope.** The live REST/gRPC API still only exposes ingest + replay/latest/window
> (Phase 5 adds the retrieval-primitive API). Phase 3's output — `enrichment_jobs`,
> `extracted_entities/claims/relations`, `graph_sync_events`, and the new
> `processing_state.extraction_status`/`graph_sync_status` — is **not** on the API
> yet, so it is verified by inspecting Postgres directly (the `pg()` helper). The
> daemon's retry/backoff, dead-letter, lease/reaper, and concurrent-claim paths are
> covered by the test suite (unit + the postgres integration test) — they are not
> reproducible over the black-box API.

Each script prints `PASS`/`FAIL` where it can self-check and uses fresh UUIDs per
run, so they are idempotent — re-run freely. They share
[`scripts/lib.sh`](../scripts/lib.sh) (`newid`, `ingest`, `pg`, `expect_eq`) with the
Phase 1/2 scripts.

---

## 1. Prerequisites

- `make docker-compose && make migrate && make dev` running, **with migration `003`
  applied** (`pensieve migrate up`). `make migrate` runs the full set.
- `curl`, `jq`, and Docker (the `pg()` helper shells into the `timescaledb`
  container; no local `psql` needed).
- The dev server wires `enrichd` with the **deterministic stub extractor**
  (`stub-extract-v1`), so extraction output is reproducible and asserted exactly.

Override host/port via the environment, e.g. `BASE=http://localhost:9302
./scripts/c1_extraction.sh`. Defaults match `configs/dev.env` (REST `:9202`).

---

## 2. Phase 3 — enrichment substrate (DB inspection)

| Script | Verifies |
|--------|----------|
| `c1_extraction.sh` | A raw turn flows through `enrichd` into `extracted_entities`/`claims`/`relations`, each timeline-anchored, confidence-scored, and model-version stamped; `extraction_status` reaches `done` (P3-2..P3-5). |
| `c2_extraction_idempotency.sh` | Exactly **one** `enrichment_jobs` row and one set of extracted rows per record; the done job holds no lease; outputs are not duplicated (the job key + replace-by-job idempotency). |
| `c3_graph_sync_outbox.sh` | `enrichd` emits one `graph_sync_events` row per non-empty extraction kind, all `pending` (no consumer until Phase-4 `graphd`); `graph_sync_status` stays `pending` while `extraction_status` is `done` — freshness tells the truth about a stage whose consumer doesn't exist yet. |
| `c4_backfill_heal.sh` | The generic backfill **heal** mode (P3-6): after a record's `processing_state` row is deleted (simulating the Append/InitProcessing-crash gap), `pensieve backfill -heal -participant <id>` recreates it (pending again). Also asserts the mandatory-`participant` guard (the ledger has no all-tenant scan) and that synthetic episode markers are **not** enrolled. |

### Notes & known limitations
- **Backfill delivery.** `c4` exercises the durable part of heal — recreating the
  `processing_state` row in Postgres. The subsequent re-enqueue targets an
  in-process `memq`, so a *separate* `backfill` process cannot hand work to the
  running server's daemons; cross-process delivery awaits the shared **redpanda**
  queue (carried forward from P2-8). The orphan-healing itself is durable and real.
- **Retry / dead-letter / reaper.** The stub extractor never fails, so the
  failure/backoff/dead-letter and lease-expiry/reaper paths can't be triggered from
  the API. They are covered by `internal/enrichd` unit tests and the
  `internal/repo/enrichment/postgres` integration test (incl. the 24-goroutine
  concurrent-claim → exactly-one-winner stress test).

---

## 3. Running them

```
./scripts/c1_extraction.sh
./scripts/c2_extraction_idempotency.sh
./scripts/c3_graph_sync_outbox.sh
./scripts/c4_backfill_heal.sh        # invokes `go run ./cmd/pensieve backfill` itself
```

Reset dev data between runs with [`scripts/cleanup.sh`](../scripts/cleanup.sh)
(now also truncates the enrichment substrate tables).

---

## 4. Internal paths (test suite only)

These Phase-3 behaviours have no black-box surface and are verified only by tests:

- **Lease-aware `ClaimJob` CAS** — concurrent claimers (consumer/backfill/scheduler/
  reaper) yield exactly one winner: `internal/repo/enrichment/postgres`
  integration test (`ConcurrentClaimYieldsExactlyOneWinner`).
- **Single-tx `extraction_status` ownership** — no observable state where the job is
  `done` but `extraction_status` is `pending`: `enrichtest` contract suite
  (`SingleTxExtractionStatus`), proven against real Postgres.
- **Retry → dead-letter; reaper recovery; synthetic-skip; idempotent redelivery** —
  `internal/enrichd` unit tests.
- **Replace-by-job; due/stale polling** — `enrichtest` contract suite (mem + postgres).
