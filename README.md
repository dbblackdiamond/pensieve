# Pensieve

**A timeseries-native episodic memory system, where time is a first-class citizen.**

> **Status: experimental.** Pensieve is a research project and proof of concept, built
> primarily to test an idea. It is not production-ready: APIs, schemas and storage formats
> may change without notice, and the API has no authentication.

## Why Pensieve

Most of today's episodic memory systems are semantic memories at heart: a vector store of
embedded text, with time attached as metadata. That never made sense to me. An *episodic*
memory is a memory of episodes, things that happened, in order, so it should be centered
around time rather than treat it as a filter on similarity search.

Pensieve is an experiment to find out whether that is feasible: build an episodic memory
whose backbone is a timeline, and treat semantic search, knowledge graphs and summarization
as secondary views over that timeline.

## The core idea

> Memory is a timeline you traverse. Semantic search, graph traversal and consolidation are
> secondary projections over that timeline: they point back into it, they do not own memory.

In practice:

- **The timeline is the source of truth.** Every turn, episode marker, summary, revision and
  causal link is a record in an append-only, time-ordered ledger (`timeline_records`).
- **Everything else is a projection.** The vector store, the knowledge graph and the
  belief/assertion index return *pointers* (timeline anchors) back into the ledger, never
  memories of their own.
- **Episodes and causality are first-class.** Coherent spans of conversation are detected and
  stored as episodes. Links like "this decision depended on that earlier discussion" carry
  their own retrieval path.
- **Store first, decide salience later.** Ingestion is a cheap append. Importance comes later,
  from consolidation, retrieval reinforcement and causal participation.

That makes Pensieve good at questions a semantic memory struggles with:

- What happened, and when? What happened just before or after this?
- Can this conversation be replayed turn by turn?
- Which turns formed a coherent episode?
- What caused or influenced a later decision?
- How did a belief, preference or decision change over time, and what is believed *now*?

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|ingest| ingestd
    ingestd -->|append| ledger[(Timeline ledger)]
    ingestd -->|enqueue| queue{{Queue}}
    queue --> episoded & embedd & enrichd & causald
    episoded -->|episodes| meta[(Metadata store)]
    enrichd -->|entities, claims, relations| meta
    causald -->|causal links| meta
    meta --> beliefd & graphd & consolidated
    embedd -->|vectors + anchors| semantic[(Semantic store)]
    graphd -->|nodes + edges + anchors| graph[(Graph store)]
    client -->|retrieve| api[Retrieval API]
    api --> ledger & meta & semantic & graph
```

Ingestion is synchronous and only appends to the ledger. Everything else runs as
asynchronous daemons, each tracking its progress per record in `processing_state`:

| Daemon | Role |
|---|---|
| `ingestd` | Appends raw turns to the timeline ledger and enqueues them for enrichment |
| `episoded` | Detects episode boundaries (conversation start, idle gap, explicit topic switch) |
| `embedd` | Embeds records into the semantic store, anchored to the timeline |
| `enrichd` | Extracts entities, claims and relations into a shared enrichment substrate |
| `causald` | Links later records to the earlier ones they reference, continue or revise |
| `beliefd` | Maintains the assertion index: supersession and current vs. historical belief |
| `graphd` | Projects entities, claims and causal links into the graph store |
| `consolidated` | Summarizes episodes, identifies pivotal turns, promotes memories and applies retention tiers |

Every retrieval path returns **normalized, timeline-anchored evidence**. Planning a multi-step
retrieval (query planning, deciding when there is enough context) is deliberately left to an
external orchestrator: Pensieve exposes the primitives that orchestrator composes.

The code follows a ports-and-adapters layout. Each daemon declares small interfaces for what it
needs, and concrete backends live in `internal/repo/` and `internal/queue/`. The same pipeline
therefore runs in two modes:

| | `make local` | `make dev` |
|---|---|---|
| Timeline ledger | in-memory | TimescaleDB (a QuestDB adapter also exists) |
| Metadata (episodes, assertions, causal links, processing state) | in-memory | PostgreSQL |
| Semantic store | in-memory | pgvector |
| Graph store | in-memory | Neo4j (in-memory if `PENSIEVE_NEO4J_URI` is unset) |
| Queue | in-memory | in-memory |
| Embeddings, extraction, summaries | deterministic stubs | any OpenAI-compatible endpoint (Ollama by default) |
| External dependencies | none | Docker, plus a model server |

## Getting started

Requirements: **Go 1.25+**. For dev mode you also need **Docker** and, for real models, a
local [Ollama](https://ollama.com) (or any OpenAI-compatible server).

### Local mode (no dependencies)

```bash
make local                          # gRPC on :9001, REST on :9002
curl -s http://localhost:9002/healthz   # {"status":"ok"}
```

### Dev mode (real databases and models)

```bash
make docker-compose                 # TimescaleDB + pgvector, QuestDB, Neo4j
make migrate                        # apply the Postgres migrations (once)
ollama pull mxbai-embed-large       # embedding model
ollama pull llama3.1                # extraction / summarization model
make dev                            # gRPC on :9201, REST on :9202
```

Dev settings live in `configs/dev.env`. To run without a model server, unset
`PENSIEVE_EMBEDDING_BASE_URL` and `PENSIEVE_EXTRACT_BASE_URL` there: Pensieve then falls back
to the stubs.

### A first conversation

Against local mode (use port `9202` for dev mode):

```bash
P=$(uuidgen); C=$(uuidgen)

curl -s -X POST http://localhost:9002/v1/ingest -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",
       \"content\":\"let's discuss timeseries databases and hypertables\"}"
# -> {"record_id":"...","ts_micros":...}   (the record's anchor in the timeline)

curl -s -X POST http://localhost:9002/v1/ingest -H 'Content-Type: application/json' \
  -d "{\"participant_id\":\"$P\",\"conversation_id\":\"$C\",\"role\":\"user\",
       \"content\":\"ok, let's switch topics to vacation planning in italy\"}"

# Replay the conversation in order: raw turns plus the episode_start / episode_end
# markers episoded wrote in the background (the topic switch starts a second episode).
curl -s "http://localhost:9002/v1/replay?participant_id=$P&conversation_id=$C"
```

For a full tour of every phase (episodes, semantic search, causal chains, graph, belief state,
consolidation), see [docs/exercising-the-stack.md](docs/exercising-the-stack.md).

## API

REST on `:9002` (local) or `:9202` (dev), and an equivalent gRPC API defined in
[`proto/pensieve/v1/pensieve.proto`](proto/pensieve/v1/pensieve.proto).

| Endpoint | Purpose |
|---|---|
| `POST /v1/ingest` | Append a turn to the timeline |
| `GET /v1/replay`, `GET /v1/latest` | Replay a conversation in order; latest N records for a participant |
| `POST /v1/retrieve/timeline_window` | Everything a participant has in a time window |
| `POST /v1/retrieve/conversation_replay`, `…/episode_replay` | Ordered replay of a conversation or an episode |
| `POST /v1/retrieve/range_around` | The records just before and after an anchor |
| `POST /v1/retrieve/semantic_to_timeline`, `…/semantic_to_episode_replay` | Find by meaning, then return the timeline or episode around each hit |
| `POST /v1/retrieve/causal_chain_replay` | Follow causal links back from a record |
| `POST /v1/retrieve/graph_to_timeline` | Follow a typed edge from a graph node back to the records it is anchored to |
| `POST /v1/retrieve/belief_state_resolution` | What was believed about a subject: now, at a point in time, or its full history |
| `POST /v1/retrieve/timeline_diff`, `…/iterative_evolution_retrieval` | What changed over a time window; how beliefs on a topic evolved |
| `POST /v1/reinforcement` | Report which retrieved records were actually used (feeds promotion) |
| `GET /healthz`, `GET /readyz` | Health checks |

## Configuration

All settings are `PENSIEVE_`-prefixed environment variables, documented in
[`.env.example`](.env.example). The makefile loads a `.env` file if present, and each mode has
defaults in `configs/`. The most useful ones:

| Variable | Purpose |
|---|---|
| `PENSIEVE_EMBEDDING_BASE_URL`, `PENSIEVE_EMBEDDING_MODEL` | OpenAI-compatible embeddings endpoint and model (unset: stub embedder) |
| `PENSIEVE_EXTRACT_BASE_URL`, `PENSIEVE_EXTRACT_MODEL` | OpenAI-compatible chat endpoint and model for extraction (unset: stub) |
| `PENSIEVE_CAUSAL_DETECTOR`, `PENSIEVE_SUPERSESSION_DECIDER`, `PENSIEVE_SUMMARIZER` | Switch causal detection, belief supersession and summarization from the cheap defaults to `llm` |
| `PENSIEVE_NEO4J_URI` | Use Neo4j for the graph store |
| `PENSIEVE_EPISODE_IDLE_TIMEOUT` | Idle gap that ends an episode (default `30m`) |

## Using it as Claude Code's memory

[`scripts/claude-hook/`](scripts/claude-hook/README.md) contains a Claude Code hook that
records every turn of your Claude Code sessions into Pensieve, one conversation per session.
It is the easiest way to feed Pensieve real data and watch episode detection at work.

## Development

```bash
make test               # unit tests, no external dependencies
make test-integration   # engine-backed tests (needs Docker, uses testcontainers)
make vet
make proto              # regenerate gRPC code from proto/ (needs protoc)
make help               # every target
```

Maintenance subcommands: `pensieve backfill` (re-drive or heal a failed enrichment stage),
`pensieve reembed` (re-embed records whose vector stage failed) and `pensieve resync-claims` (re-project claim confidence into the graph).

## Project status

Implemented, in build order:

1. **Timeline backbone**: append-only ledger, ingestion, replay, time windows, processing state.
2. **Episodes and semantic projection**: streaming episode detection, embeddings, semantic retrieval anchored to the timeline.
3. **Shared enrichment substrate**: entity, claim and relation extraction with retries and confidence scores.
4. **Causality, graph and belief state**: causal linking, Neo4j graph projection, assertion supersession.
5. **Consolidation and retrieval API**: episode summaries, pivotal turns, promotion and retention, the retrieval primitives above.

Known limitations:

- Single process: the queue is in-memory, so all daemons run inside one server.
- Semantic search is exact nearest-neighbour search (no ANN index yet).
- No authentication or multi-tenant access control on the API.
- Forgetting (summarize-then-forget for expired conversations) is a draft spec, not implemented.

## Documentation

- [Design document](docs/Pensieve%20design%20v2.md): the full architecture and data model.
- [Quickstart](docs/quickstart.md): running Pensieve and the Phase 0–2 basics.
- [Exercising the stack](docs/exercising-the-stack.md): copy-pasteable examples for every phase.
- [Design specs](docs/specs/): one per phase, with decisions, trade-offs and risks.

## License

Pensieve is licensed under the [Mozilla Public License 2.0](LICENSE).
