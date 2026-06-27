# Exercising the Pensieve stack — sample queries

A copy-pasteable tour of the whole implemented stack (Phases 1–5) over the REST API. Every
example is a `curl` against the running server; a gRPC appendix is at the end.

Pensieve is **timeline-first**: the append-only `timeline_records` ledger is the source of
truth, and the semantic / graph / causal / belief / consolidation layers are *projections* that
point back into it. Every retrieval result is **normalized, timeline-anchored evidence** with
**typed four-state field absence** on the wire (see [§9](#9-reading-the-evidence-shape)).

---

## 0. Setup

### Run the server

```bash
# Local — zero external deps (in-memory stores, stub embedder/summarizer). Best for a quick tour.
# A short idle timeout makes episodes soft-close (and consolidate) in seconds instead of 30m.
PENSIEVE_EPISODE_IDLE_TIMEOUT=8s make local      # REST :9002, gRPC :9001

# Dev — engine-backed (TimescaleDB ledger + Postgres companion + pgvector + Neo4j-or-mem).
# Prereq: apply migrations once: `make migrate`. Then:
make dev
```

> The examples assume **`make local`** on `:9002`. For `make dev`, point `BASE` at your dev REST
> address. The dev `configs/*.env` may use different ports.

### A reusable shell preamble

Paste this once into your shell; the later sections reuse `$BASE`, `$P`, `$C`, and the helpers.

```bash
BASE=${BASE:-http://localhost:9002}
newid() { uuidgen | tr 'A-Z' 'a-z'; }                       # lowercase UUIDs match replay output
P=$(newid); C=$(newid)                                       # a participant + a conversation

# ingest a turn -> echoes {record_id, ts_micros}
ingest() { curl -s -X POST "$BASE/v1/ingest" -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",\"content\":\"$1\"}"; }

# POST a retrieval primitive -> echoes the EvidencePage JSON
retrieve() { curl -s -X POST "$BASE/v1/retrieve/$1" -H 'Content-Type: application/json' -d "$2"; }

echo "participant=$P conversation=$C"
```

### Health

```bash
curl -s "$BASE/healthz"      # {"status":"ok"}
curl -s "$BASE/readyz"
```

---

## 1. Phase 1 — Timeline backbone (ingest & replay)

The ledger is the substrate. Ingest is synchronous, idempotent, and server-stamps the
timestamp; everything else is async enrichment over the queue.

```bash
# Ingest a short conversation.
ingest "Let us design the Pensieve memory architecture."
ingest "The timeseries database should be the backbone, not a derived index."
ingest "We decided the timeline is the source of truth; TimescaleDB is the starting engine."
```

```bash
# Replay the conversation in order (half-open [from,to); omit for unbounded).
curl -s "$BASE/v1/replay?participant_id=$P&conversation_id=$C" | jq -r '.[] | "\(.record_type) | \(.content)"'

# The latest N records for a participant (newest first), across conversations.
curl -s "$BASE/v1/latest?participant_id=$P&n=10" | jq -r '.[] | "\(.timestamp_start) \(.record_type)"'

# Idempotent ingest: the same idempotency_key returns the SAME anchor, no duplicate row.
A=$(curl -s -X POST "$BASE/v1/ingest" -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",\"content\":\"remember this\",\"idempotency_key\":\"k-123\"}")
B=$(curl -s -X POST "$BASE/v1/ingest" -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",\"content\":\"remember this\",\"idempotency_key\":\"k-123\"}")
echo "$A"; echo "$B"   # identical record_id + ts_micros
```

> Give the daemons a few seconds (`sleep 3`) after ingesting before running the projection
> queries below — episodes, vectors, causal links and claims are computed asynchronously.

---

## 2. Phase 2 — Episodes & semantic projection

`episoded` groups turns into episodes (writing `episode_start` markers into the ledger);
`embedd` writes one vector per raw turn. Semantic retrieval returns **pointers** into the
timeline, never the memory itself.

```bash
sleep 3   # let episoded + embedd catch up

# Episode markers are visible in the ledger.
curl -s "$BASE/v1/latest?participant_id=$P&n=20" | jq -r '.[] | select(.record_type=="episode_start") | "episode_start @ \(.timestamp_start)"'

# semantic_to_timeline: meaning-based entry points, resolved to timeline evidence.
# semantic_score is PRESENT; episode_id is N/A for this strategy.
retrieve semantic_to_timeline "{\"participant_id\":\"$P\",\"query\":\"backbone source of truth\",\"k\":3}" \
  | jq -r '.evidence[] | "\(.semantic_score_absence) | \(.snippet)"'

# semantic_to_episode_replay: find the relevant episode(s) by meaning and REPLAY each in order.
# Evidence carries episode_id PRESENT — copy one for §5's episode_replay.
retrieve semantic_to_episode_replay "{\"participant_id\":\"$P\",\"query\":\"timeline architecture decision\",\"k\":3,\"limit\":50}" \
  | jq -r '.evidence[] | "\(.episode_id // "-") | \(.record_type) | \(.snippet)"'
```

---

## 3. Phase 4 — Causal chains

`causald` links a *later* record to an *earlier* one (back-references, continuations). The
`causal_chain_replay` primitive walks that chain backward from a **seed** anchor, bounded by a
mandatory `max_depth`, returning each hop with its `causal_role`, in time order.

```bash
# Ingest an explicit back-reference so causald has something to link.
PC=$(newid)
seed_json=$(curl -s -X POST "$BASE/v1/ingest" -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$PC\",\"role\":\"user\",\"content\":\"I think we should use TimescaleDB.\"}")
sleep 0.5
seed_json=$(curl -s -X POST "$BASE/v1/ingest" -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$PC\",\"role\":\"user\",\"content\":\"As I said earlier, TimescaleDB is the right call.\"}")
RID=$(echo "$seed_json" | jq -r .record_id); TS=$(echo "$seed_json" | jq -r .ts_micros)
sleep 3   # causald links on consume

# Walk the chain backward from the back-referencing turn. NOTE the field is "seed".
retrieve causal_chain_replay "{\"seed\":{\"record_id\":\"$RID\",\"ts_micros\":$TS},\"max_depth\":5,\"min_confidence\":0.0,\"limit\":50}" \
  | jq -r '.evidence[] | "\(.record_type) | role=\(.causal_role // "-") | \(.snippet)"'

# max_depth is MANDATORY — the unbounded call is rejected (400).
curl -s -o /dev/null -w '%{http_code}\n' -X POST "$BASE/v1/retrieve/causal_chain_replay" \
  -H 'Content-Type: application/json' -d "{\"seed\":{\"record_id\":\"$RID\",\"ts_micros\":$TS},\"limit\":50}"
```

---

## 4. Phase 4 — Graph projection (`graph_to_timeline`)

The graph stores relationship edges anchored to timeline records. `graph_to_timeline` follows a
single hop from a **seed node key** along an **edge type** and resolves the neighbours' anchors.

Node-key conventions: `rec:<record_id>` (TimelineRecordReference), `claim:<claim_id>`,
`cm:<consolidated_memory_id>`, `ep:<episode_id>`.
Edge types: `back_references`, `continues`, `causes`, `depends_on`, `mentions`, `supersedes`,
`revises`, `belongs_to_episode`, `expands_on`.

```bash
# The causal link above created a `back_references` edge between the two rec: nodes.
# Follow it from the source record to the earlier one it references.
retrieve graph_to_timeline "{\"seed_key\":\"rec:$RID\",\"edge_type\":\"back_references\",\"limit\":10}" \
  | jq -r '.evidence[] | "\(.snippet) | relations=\(.graph_relations // [])"'
```

> In `make local` the graph store is in-memory and single-hop. Multi-hop traversal correctness
> is a Neo4j capability — set `PENSIEVE_NEO4J_URI` in `make dev` to exercise it.

---

## 5. Phase 5 — Consolidation

When an episode soft-closes (idle past `PENSIEVE_EPISODE_IDLE_TIMEOUT`), the consolidation
daemon writes an `episode_summary` + a `consolidated_memory_created` record into the ledger and a
generation-keyed projection row. Re-consolidation is monotonic and idempotent; the active
summary is the only one surfaced (superseded/abandoned generations are suppressed).

```bash
# Ingest a small episode with a clear decision, then wait for soft-close + consolidation.
EC=$(newid)
for line in \
  "Let us discuss the timeseries backbone for episodic memory." \
  "We evaluated TimescaleDB and QuestDB as candidates." \
  "We decided the timeline is the source of truth and TimescaleDB is the start."; do
  curl -s -X POST "$BASE/v1/ingest" -H 'Content-Type: application/json' \
    -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$EC\",\"role\":\"user\",\"content\":\"$line\"}" >/dev/null
done
sleep 12   # idle watermark (8s above) + poll

# The consolidation records appear in the ledger.
curl -s "$BASE/v1/latest?participant_id=$P&n=50" \
  | jq -r '.[] | select(.record_type=="episode_summary" or .record_type=="consolidated_memory_created")
                | "\(.record_type) | \(.content)"'

# episode_replay surfaces the ACTIVE summary (others suppressed). Drive it by topic:
retrieve semantic_to_episode_replay "{\"participant_id\":\"$P\",\"query\":\"timeseries backbone decision\",\"k\":5,\"limit\":50}" \
  | jq -r '.evidence[] | "\(.record_type) | consolidation=\(.freshness.consolidation) | \(.snippet)"'
```

### Replaying a specific episode

`episode_replay` takes an `episode_id`. Get one from any evidence item that has `episode_id`
present (e.g. the `semantic_to_episode_replay` output above), then:

```bash
EID=$(retrieve semantic_to_episode_replay "{\"participant_id\":\"$P\",\"query\":\"timeseries backbone\",\"k\":5,\"limit\":1}" \
  | jq -r '.evidence[0].episode_id')
retrieve episode_replay "{\"episode_id\":\"$EID\",\"limit\":50}" \
  | jq -r '.evidence[] | "\(.record_type) | \(.snippet)"'
```

---

## 6. Phase 5 — The retrieval-primitive catalog

Every §17.7 strategy is a discrete, **bounded + cursored** endpoint returning normalized
evidence. All are `POST /v1/retrieve/<strategy>`.

| Strategy | Required body fields | Notes |
|---|---|---|
| `timeline_window` | `participant_id` | `from`/`to` (RFC3339), `limit`, `cursor` |
| `conversation_replay` | `participant_id`, `conversation_id` | `from`/`to`, `limit`, `cursor` |
| `episode_replay` | `episode_id` | `limit`, `cursor`; active-summary only |
| `range_around` | `anchor{record_id,ts_micros}` | `before`, `after` |
| `semantic_to_timeline` | `participant_id`, `query` | `k`; score-ordered |
| `semantic_to_episode_replay` | `participant_id`, `query` | `k`, `limit`, `cursor` |
| `causal_chain_replay` | `seed{record_id,ts_micros}`, `max_depth` | `min_confidence`, `limit`, `cursor` |
| `graph_to_timeline` | `seed_key`, `edge_type` | `limit`, `cursor` |
| `belief_state_resolution` | `participant_id`, `subject`, `mode` | `at` (RFC3339), `limit` |
| `timeline_diff` | `participant_id` | `subject` (opt), `from`/`to`, `limit`, `cursor` |
| `iterative_evolution_retrieval` | `participant_id`, `query` | `subject` (opt), `k` |

```bash
# timeline_window — a participant-scoped time window (all projected fields absent-not-applicable).
retrieve timeline_window "{\"participant_id\":\"$P\",\"limit\":10}" | jq '.evidence | length'

# conversation_replay — one conversation, in order.
retrieve conversation_replay "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"limit\":20}" \
  | jq -r '.evidence[] | .snippet'

# range_around — N records before/after an anchored moment (anchor from any prior result).
retrieve range_around "{\"anchor\":{\"record_id\":\"$RID\",\"ts_micros\":$TS},\"before\":2,\"after\":2}" \
  | jq -r '.evidence[] | .snippet'
```

### Belief state (bi-temporal, three modes)

`belief_state_resolution` answers "what is believed?" in three non-interchangeable modes:
`current` (active assertions), `as_of_valid` (assertions covering a valid-time `at`), and
`as_known_at` (revision snapshots known by a decision-time `at`). `subject` is the assertion
subject (e.g. an entity).

```bash
# (Requires assertions to exist — produced by enrichd+beliefd from functional-predicate claims.
#  In dev you can confirm with: SELECT subject,predicate,object,status FROM assertions; )
retrieve belief_state_resolution "{\"participant_id\":\"$P\",\"subject\":\"user\",\"mode\":\"current\",\"limit\":10}" \
  | jq -r '.evidence[] | "\(.belief_status) | \(.snippet)"'

# Historical "as known at" a decision time (snapshots; limit counts REVISIONS in this mode).
retrieve belief_state_resolution "{\"participant_id\":\"$P\",\"subject\":\"user\",\"mode\":\"as_known_at\",\"at\":\"2026-06-27T00:00:00Z\",\"limit\":10}" \
  | jq -c '.evidence[] | {status:.belief_status, snippet}'
```

### Compositions

```bash
# timeline_diff — what CHANGED for a participant between two times (appended records +
# belief transitions when a subject is given).
retrieve timeline_diff "{\"participant_id\":\"$P\",\"from\":\"2026-06-27T00:00:00Z\",\"to\":\"2030-01-01T00:00:00Z\",\"limit\":50}" \
  | jq -r '.evidence[] | "\(.source) | \(.record_type) | \(.snippet)"'

# iterative_evolution_retrieval — temporally-separated evidence of how a topic/belief evolved
# (semantic footprint + belief revision snapshots). ONE bounded pass; the orchestrator owns iteration.
retrieve iterative_evolution_retrieval "{\"participant_id\":\"$P\",\"query\":\"architecture backbone\",\"subject\":\"architecture\",\"k\":5}" \
  | jq -r '.evidence[] | "\(.record_type) | \(.snippet)"'
```

### Pagination (keyset cursor)

Every ordered scan is bounded and resumable. The cursor is **opaque and per-strategy**.

```bash
# Page through in steps of 2.
pg1=$(retrieve timeline_window "{\"participant_id\":\"$P\",\"limit\":2}")
cur=$(echo "$pg1" | jq -r '.next_cursor')          # empty string when exhausted
retrieve timeline_window "{\"participant_id\":\"$P\",\"limit\":2,\"cursor\":\"$cur\"}" | jq '.evidence | length'

# A malformed or cross-strategy cursor is a 400 (not a 500).
curl -s -o /dev/null -w '%{http_code}\n' -X POST "$BASE/v1/retrieve/timeline_window" \
  -H 'Content-Type: application/json' -d "{\"participant_id\":\"$P\",\"cursor\":\"not-a-cursor\"}"
```

---

## 7. Phase 5 — Retrieval reinforcement (write API)

After composing an answer, an external orchestrator reports which records it actually used;
Pensieve bumps `retrieval_reinforcement_count` (dedup-windowed so a retried batch can't inflate
salience) to drive promotion.

Signals: `retrieved`, `included_in_context`, `cited_in_answer`, `used_for_belief_resolution`,
`used_for_causal_chain`, `used_for_consolidation`.

```bash
# Report that a record was cited (at_micros 0 / omitted = server now).
curl -s -X POST "$BASE/v1/reinforcement" -H 'Content-Type: application/json' \
  -d "{\"anchors\":[{\"record_id\":\"$RID\",\"ts_micros\":$TS}],\"signal\":\"cited_in_answer\"}"

# A missing signal is a 400; an empty anchor batch is an accepted no-op (200).
curl -s -o /dev/null -w '%{http_code}\n' -X POST "$BASE/v1/reinforcement" -H 'Content-Type: application/json' \
  -d "{\"anchors\":[{\"record_id\":\"$RID\",\"ts_micros\":$TS}]}"
```

> The count lives in the MetadataStore. In `make dev` confirm it:
> `SELECT retrieval_reinforcement_count FROM processing_state WHERE timeline_record_id='<RID>';`

---

## 8. The four §18 example flows (composed)

These are the design's canonical flows, each composed from the primitives above (the external
orchestrator decides the composition; Pensieve supplies the parts).

```bash
# §18.1 Temporal replay — "walk me through our discussion about X"
retrieve semantic_to_episode_replay "{\"participant_id\":\"$P\",\"query\":\"Pensieve architecture discussion\",\"k\":3,\"limit\":50}" \
  | jq -r '.evidence[] | "\(.record_type) | \(.snippet)"'

# §18.2 Causal question — "why did we decide X?"
#   1) find the decision semantically  ->  2) follow its causal chain backward
retrieve semantic_to_timeline "{\"participant_id\":\"$P\",\"query\":\"decided timeseries backbone\",\"k\":1}" | jq '.evidence[0].anchor'
#   (take that anchor's record_id/ts_micros as the seed for causal_chain_replay, as in §3)

# §18.3 Current belief — "what is our current position on X?"
retrieve belief_state_resolution "{\"participant_id\":\"$P\",\"subject\":\"importance_scoring\",\"mode\":\"current\",\"limit\":10}" \
  | jq -r '.evidence[] | "\(.belief_status) | \(.snippet)"'

# §18.4 Evolution — "how has the architecture changed since the first design?"
retrieve iterative_evolution_retrieval "{\"participant_id\":\"$P\",\"query\":\"architecture design changes\",\"subject\":\"architecture\",\"k\":5}" \
  | jq -r '.evidence[] | "\(.snippet)"'
```

---

## 9. Reading the evidence shape

Every retrieval result is one normalized `Evidence`:

```jsonc
{
  "anchor": { "record_id": "…", "ts_micros": 1782… },   // the universal pointer into the timeline
  "source": "causal_chain_replay",                        // the strategy that produced it
  "record_type": "raw_turn",
  "snippet": "…",                                         // empty when resolve_kind=tombstoned
  "resolve_kind": "found",                                // found | tombstoned (missing is dropped)

  // §17.8 projected fields: a VALUE plus an absence reason, so a null always says WHY:
  "semantic_score": 0.91, "semantic_score_absence": "present",
  "episode_id": "…",        "episode_id_absence": "present",
  "causal_role": "back_reference", "causal_role_absence": "present",
  "belief_status": "active",       "belief_status_absence": "absent-not-applicable",
  "graph_relations": ["back_references"], "graph_relations_absence": "absent-not-applicable",

  // per-stage projection freshness (how current each async projection is for this record):
  "freshness": { "vector":"done","episode":"done","extraction":"done","graph_sync":"done",
                 "causal":"done","belief":"pending","consolidation":"pending","lag_micros":1031859 }
}
```

The four absence states:
- **`present`** — the value is meaningful.
- **`absent-not-applicable`** — the field isn't part of this strategy (e.g. `causal_role` on a
  `timeline_window` result).
- **`absent-pending`** — the projection that would populate it hasn't run yet (the async tail).
- **`absent-tombstoned`** — the backing record was retention-tiered out; the anchor + role still
  surface so a chain is never silently broken, but the snippet is gone.

A page also carries `next_cursor` (empty when exhausted).

---

## 10. Dev-only SQL spot-checks (`make dev`)

The companion stores are Postgres; inspect them directly (adjust the container name).

```bash
PG=tests-timescaledb-1
q() { docker exec -i "$PG" psql -U postgres -d pensieve -At -c "$1"; }

q "SELECT version, dirty FROM schema_migrations;"                          # expect: 5|f
q "SELECT status, count(*) FROM episodes GROUP BY status;"
q "SELECT record_type, count(*) FROM semantic_vectors GROUP BY record_type;" 2>/dev/null || true
q "SELECT link_type, count(*) FROM causal_links GROUP BY link_type;"
q "SELECT subject, predicate, object, status FROM assertions ORDER BY created_at DESC LIMIT 10;"
q "SELECT episode_id, generation, status, retention_tier FROM consolidated_memories ORDER BY created_at DESC LIMIT 10;"
q "SELECT timeline_record_id, retrieval_reinforcement_count, processing_priority
   FROM processing_state WHERE retrieval_reinforcement_count > 0;"
```

---

## 11. gRPC appendix (`grpcurl`)

The same surface is available over gRPC on `:9001` (services `Memory`, `Retrieval`,
`Reinforcement`). Reflection is enabled.

```bash
grpcurl -plaintext localhost:9001 list
grpcurl -plaintext localhost:9001 list pensieve.v1.Retrieval

# Ingest
grpcurl -plaintext -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",\"content\":\"hello\"}" \
  localhost:9001 pensieve.v1.Memory/Ingest

# A retrieval primitive (note: the gRPC field for the causal seed is `seed`, same as REST).
grpcurl -plaintext -d "{\"participant_id\":\"$P\",\"limit\":10}" \
  localhost:9001 pensieve.v1.Retrieval/RetrieveTimelineWindow

grpcurl -plaintext -d "{\"seed\":{\"record_id\":\"$RID\",\"ts_micros\":$TS},\"max_depth\":5}" \
  localhost:9001 pensieve.v1.Retrieval/RetrieveCausalChain
```

---

## See also

- `docs/Pensieve design v2.md` — the domain (§17.7 strategies, §18 flows, the evidence shape).
- `docs/specs/2026-06-26-phase-5-consolidation-retrieval-api.md` — the Phase 5 contract.
- `scripts/e1_consolidation.sh` … `e5_api_contract.sh` — the runnable smoke versions of these examples.
