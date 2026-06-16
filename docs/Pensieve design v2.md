# Pensieve: Timeseries-Native Episodic Memory Architecture

## 1. Purpose

Pensieve is an episodic memory system built around a timeseries-native model of memory.

The central idea is that memory should be stored and traversed as a timeline first, not as a semantic store with timestamps attached. Semantic retrieval, graph traversal, summarization, and belief-state resolution are derived from the timeline, but the timeline remains the primary structural axis.

Pensieve is designed to answer questions such as:

- What happened?
- When did it happen?
- What happened before or after this?
- Can this conversation be replayed turn by turn?
- Which events formed a coherent episode?
- What caused or influenced a later decision?
- How did a belief, preference, or design decision change over time?
- Which current belief supersedes an earlier belief?

---

## 2. Core Design Principle

The system is organized around this principle:

> Memory is a timeline you traverse. Semantic search, graph traversal, and consolidation are secondary operations over that timeline.

This means the timeseries database is the backbone of the system, and not merely a derived index. The canonical memory record lives in the timeline and other stores are projections or companion systems:

```text
Timeseries DB:
The primary memory substrate.
Stores raw turns, extracted events, episode markers, summaries, revisions, and causal links as timeline records.

Hybrid DB:
Semantic pointer system.
Finds relevant timeline regions or records by meaning.

Graph DB:
Relationship system.
Stores entity, causal, revision, and conceptual edges that point back to timeline records.

Processing State Store:
Operational control plane.
Tracks async enrichment, failures, consolidation status, and index sync state.
```

The timeseries database remains the native home of episodic memory.

---

## 3. Architectural Philosophy

The architectural philosophy behind Pensieve is that **time is not metadata, but an organizing structure of episodic memory** and Pensieve is not just a generic relational event store with a timestamp column.

The practical consequence is that operations such as replay, temporal windowing, chronological traversal, and episode reconstruction should be native operations of the system.

Examples:

```text
Replay a conversation:
Read ordered records from the timeline.

Inspect what happened yesterday:
Read a time window from the timeline.

Follow how a decision evolved:
Start from semantic or graph pointers, then traverse the timeline.

Understand an episode:
Read the timeline range bounded by episode markers.
```

The timeline is not a lookup table. It is the memory substrate.

---

## 4. High-Level Architecture

```text
Incoming Turn
     |
     v
Timeseries Memory Backbone
     |
     |-- raw_turn records
     |-- extracted_event records
     |-- episode_boundary records
     |-- episode_summary records
     |-- assertion records
     |-- revision records
     |-- causal_link records
     |
     |----------------------------|
     |                            |
     v                            v
Semantic Projection          Graph Projection
Vector DB                    Knowledge Graph
     |                            |
     |                            |
     v                            v
Semantic Pointers            Relational Pointers
back into timeline           back into timeline

Companion Query Surfaces
     |
     |-- episodes
     |-- assertions
     |-- causal_links
     |-- consolidated_memories
     |-- enrichment artifacts
     |
     v
Specialized non-temporal access patterns

Async Processing State Store
tracks extraction, consolidation, graph sync, vector sync, and failures
```

Query side:

```text
User Query
   |
   v
Query Orchestrator
   |
   |-- Query Planner / Classifier
   |-- Retrieval Controller
   |-- Timeline Retriever
   |-- Semantic Retriever
   |-- Graph Retriever
   |-- Episode Resolver
   |-- Causal Chain Resolver
   |-- Belief / Revision Resolver
   |-- Context Sufficiency Evaluator
   |-- Evidence Merger
   |-- Context Builder
   |
   v
Answer Generation
```

It is important to not that Pensieve is *timeline-first but not timeline-only*. The timeseries backbone is the temporal source of truth. Companion tables and external projections are allowed, and eventually necessary, for efficient non-temporal access patterns. They should not replace the timeline; they should point back into it and augment it.

---

## 5. Primary Timeline Model

The timeseries database stores timeline records. A timeline record is any temporally anchored memory object. Record types include:

```text
raw_turn
extracted_event
episode_start
episode_end
episode_summary
entity_mention
assertion_created
assertion_revised
causal_link_created
consolidated_memory_created
system_annotation
```

This allows Pensieve to function as a memory ledger rather than only a chat transcript store.

### 5.1 Timeline Ledger vs Query Surfaces

The `timeline_records` hypertable is the append-only episodic ledger. It exists to preserve temporal order, support replay, and maintain a complete historical trail of memory formation.

It should not be the only query surface for every access pattern.

At scale, specialized companion tables should serve as primary query targets for non-temporal access patterns:

```text
timeline_records
= append-only temporal ledger

episodes
= episode lookup, episode replay, consolidation units

assertions
= belief-state, historical-state, and supersession queries

causal_links
= causal traversal and dependency-chain queries

consolidated_memories
= durable long-term memory summaries

semantic projection
= meaning-based entry point into timeline regions

graph projection
= relationship traversal anchored to timeline records
```

The timeline should answer:

```text
What happened in order?
Replay this conversation.
Replay this episode.
Show me the records around this moment.
Show me everything written during this time window.
```

Companion query surfaces should answer:

```text
What are all active assertions about this entity?
Which causal links led to this decision?
Which episodes contain this topic?
Which claims were superseded?
Which consolidated memories came from these episodes?
```

This preserves the core philosophy while avoiding an overloaded polymorphic table as the only operational interface.

```text
Timeline-first does not mean timeline-only.
```

---

## 6. Core Identifiers

Even though the timeline is primary, the system still needs durable IDs so that vector and graph projections can point back to exact temporal records.

Important IDs:

```text
timeline_record_id
conversation_id
turn_id
event_id
episode_id
claim_id
entity_id
relation_id
causal_link_id
memory_id
participant_id
```

The most important reference is:

```text
timeline_record_id
```

The intent is for the `timeline_record_id` to be the linking identifier between content stored in the timeseries DB, in the hybrid DB and in the grahp DB. The hybrid DB and graph DB should not own memory independently. They should return pointers to timeline records, ranges, episodes, claims, or entities anchored in the timeline.

---

## 7. Timeseries Memory Backbone

### 7.1 Role

The timeseries database is the foundational persistence layer. It stores all temporally anchored memory records in native chronological order. It answers:

```text
What happened?
When did it happen?
What happened before this?
What happened after this?
What happened during this time window?
Can I replay this conversation or episode?
What was the sequence of events that led here?
```

### 7.2 Candidate Implementation

Recommended initial implementation:

```text
TimescaleDB
```

Rationale:

- Native timeseries hypertables
- PostgreSQL compatibility
- Strong relational features
- JSONB metadata
- Compression and retention policies
- Possible pgvector co-location if desired

### 7.3 Example Timeline Table

```sql
CREATE TABLE timeline_records (
    timeline_record_id UUID NOT NULL,
    timestamp_start TIMESTAMPTZ NOT NULL,
    timestamp_end TIMESTAMPTZ,

    participant_id UUID,
    conversation_id UUID,
    turn_id UUID,
    episode_id UUID,
    event_id UUID,
    claim_id UUID,

    record_type TEXT NOT NULL,
    role TEXT,

    content TEXT,
    summary TEXT,
    metadata JSONB,

    created_at TIMESTAMPTZ DEFAULT now(),

    PRIMARY KEY (timeline_record_id, timestamp_start)
);
```

This table should be configured as a hypertable on `timestamp_start`.

### 7.4 Native Timeline Operations

Core operations:

```text
append(record)
replay(conversation_id, from, to)
replay_episode(episode_id)
window(participant_id, from, to)
latest(participant_id, n)
range_around(timeline_record_id, before, after)
chronological_sort(record_ids)
```

Replay should not require reconstructing memory from scattered chunks. It should be native.

---

## 8. Episode Boundary Detection

Episode boundary detection is a first-class component. Without episodes, the system has no principled unit for consolidation or narrative recall. Episodes can be generalized as conversations, with a clear beginning, but potentially no end as conversations can be brought back and continued at later stages.

### 8.1 Role

The Episode Boundary Detector identifies coherent units of discourse within the continuous timeline. An episode is a temporally and semantically coherent span of interaction. Examples:

```text
- A sustained discussion about AI memory architecture
- A problem-solving sequence
- A decision-making exchange
- A project planning session
- A topic-specific tutoring exchange
```

### 8.2 Boundary Signals

Boundary signals include:

```text
Temporal gaps:
Long pauses or session breaks.

Topic shifts:
The discussion moves to a substantially different subject.

Explicit markers:
"Let's switch topics."
"Moving on..."
"Back to the architecture..."

Goal completion:
A problem is solved, a decision is reached, or a deliverable is produced.

Conversation boundaries:
Conversation start and end are default episode boundaries.
```

### 8.3 Output

The detector writes episode records back into the timeline:

```text
episode_start
episode_end
episode_summary_candidate
```

It also maintains an episode index:

```sql
CREATE TABLE episodes (
    episode_id UUID PRIMARY KEY,
    participant_id UUID NOT NULL,
    conversation_id UUID,
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ,
    start_record_id UUID,
    end_record_id UUID,
    topic_summary TEXT,
    status TEXT,
    created_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now()
);
```

### 8.4 Design Notes

Episode detection should run close to ingestion, but it does not need to be perfect in real time. Recommended approach:

```text
1. Lightweight streaming episode detection during ingestion.
2. Later retrospective correction during consolidation.
```

This allows the system to assign provisional episode IDs quickly while still improving boundaries later.

---

## 9. Semantic Projection

### 9.1 Role

The hybrid store offer the semantic projection capabilities to Pensieve. It acts as a semantic pointer system and *does not* replace the timeline. Instead, it answers:

```text
Which timeline records, episodes, or summaries are semantically relevant to this query?
```

It should return:

```text
timeline_record_ids
episode_ids
event_ids
claim_ids
time ranges
```

The query orchestrator then uses those pointers to retrieve or replay from the timeline.

### 9.2 Stored Objects

The hybrid store may contain content and embeddings for:

```text
raw turns
extracted events
episode summaries
consolidated memories
claims
project/topic summaries
```

### 9.3 Example Hybrid Record

```json
{
  "vector_record_id": "vec_123",
  "timeline_record_id": "tl_456",
  "episode_id": "ep_789",
  "record_type": "episode_summary",
  "embedding": "[...]",
  "content": "....",
  "summary": "Discussion about making a timeseries DB the backbone of episodic memory.",
  "topics": ["episodic memory", "timeseries database", "query orchestration"],
  "timestamp_start": "2026-05-11T10:32:00Z"
}
```

---

## 10. Knowledge Graph Projection

### 10.1 Role

The graph store represents explicit relationships that are useful for reasoning. It does not own episodic memory. It points back into the timeline. It answers:

```text
How are entities, claims, events, episodes, goals, and decisions related?
```

### 10.2 Graph Node Types

```text
Entity
Claim
Event
Episode
Decision
Goal
Project
Concept
ConsolidatedMemory
TimelineRecordReference
```

### 10.3 Graph Edge Types

```text
mentions
supports
contradicts
supersedes
refines
expands_on
causes
depends_on
continues
back_references
belongs_to_episode
involves_entity
has_goal
has_constraint
```

### 10.4 Timeline Anchoring

Every graph node or edge that came from an interaction should carry temporal anchors:

```text
timeline_record_id
episode_id
timestamp_start
timestamp_end
source_turn_id
confidence
```

This prevents the graph from becoming detached from episodic context.

### 10.5 Population Model

The graph is populated through async extraction triggered by ingestion into the timeline. The extraction process produces entities, claims, assertions, relationships, intentions, action items, and commitments from timeline records. Extraction does not block the real-time ingestion path — raw turns are written to the timeline first, extraction happens later.

The extraction infrastructure (job scheduling, structured output schemas, confidence scoring, retry handling, and graph sync events) is defined in the Shared Enrichment Substrate (Section 14). The graph projection consumes outputs from that substrate; it does not own its own extraction pipeline.

Not every timeline record requires graph enrichment. Extraction priority is governed by the enrichment policy (Section 16), and only `entities`, `claims`, `decisions`, and `relations` that participate in episodes, causal links, revisions, or consolidated memories need to be pushed to the graph.

Extraction outputs are written to three destinations: 
```text
- timeline records
- assertion index
- the graph
```

---

## 11. Causal Linker

Causal linking is a first-class episodic component, not merely generic graph enrichment.

### 11.1 Role

The Causal Linker detects when one timeline record references, depends on, continues, explains, revises, or follows from another. This is central to episodic memory because episodes are not just ordered; they are connected by narrative and causal structure.

### 11.2 Link Types

```text
back_reference:
A later turn explicitly refers to an earlier one.

continuation:
A later turn resumes a prior thread.

consequence:
A decision or conclusion follows from earlier discussion.

revision:
A later assertion modifies an earlier assertion.

supersession:
A later belief, choice, or preference replaces an earlier one.

support:
A prior event provides evidence for a later claim.
```

### 11.3 Output

The Causal Linker writes causal link records to both:

```text
1. The timeline, as causal_link_created records.
2. The graph, as explicit temporal/causal edges.
```

Example table:

```sql
CREATE TABLE causal_links (
    causal_link_id UUID PRIMARY KEY,
    source_record_id UUID NOT NULL,
    target_record_id UUID NOT NULL,
    link_type TEXT NOT NULL,
    confidence NUMERIC,
    evidence TEXT,
    created_at TIMESTAMPTZ DEFAULT now()
);
```

Direction convention:

```text
source_record_id = later record that contains or creates the link
target_record_id = earlier record being referenced, continued, revised, or depended on
```

### 11.4 Processing Strategy

Causal linking should have its own pipeline priority because it is foundational to episodic replay. Suggested approach:

```text
Fast path:
Detect explicit back-references and local continuations.

Cold path:
Infer longer-range causal links and cross-episode continuations.
```

This keeps causal structure more prominent than generic entity extraction.

---

## 12. Assertion, Contradiction, and Revision Tracking

### 12.1 Role

The revision tracker maintains coherent historical and current belief states. It answers:

```text
What did the user believe at time T?
What is the latest known belief?
Which claim superseded an earlier claim?
How did this belief change over time?
```

### 12.2 Assertion Index

Assertions should be temporally anchored.

Example:

```sql
CREATE TABLE assertions (
    claim_id UUID PRIMARY KEY,
    timeline_record_id UUID NOT NULL,
    episode_id UUID,
    participant_id UUID NOT NULL,

    subject TEXT NOT NULL,
    predicate TEXT NOT NULL,
    object TEXT NOT NULL,

    confidence NUMERIC,
    valid_from TIMESTAMPTZ,
    valid_until TIMESTAMPTZ,
    status TEXT DEFAULT 'active',
    superseded_by_claim_id UUID,

    created_at TIMESTAMPTZ DEFAULT now()
);
```

### 12.3 Belief Modes

The query orchestrator should support multiple belief modes:

```text
Historical mode:
What was believed at time T?

Current mode:
What is the latest non-superseded belief?

Evolution mode:
How did the belief change over time?
```

---

## 13. Shared Enrichment Substrate

Causal linking, entity extraction, claim extraction, graph projection, and revision tracking should be designed around a shared enrichment substrate. They should not become unrelated pipelines with incompatible schemas. Even if these capabilities are implemented incrementally, they depend on similar infrastructure:

```text
- async jobs
- structured extraction outputs
- timeline anchors
- confidence scores
- retry and failure handling
- graph sync events
- assertion/revision records
- causal relation records
```

Suggested shared tables:

```text
enrichment_jobs
extracted_entities
extracted_claims
extracted_relations
causal_links
assertion_revisions
graph_sync_events
```

This allows Pensieve to build causal linking, graph projection, and revision tracking together as parts of one structured enrichment layer.

Causal linking still remains first-class because it has distinct retrieval behavior and episodic importance, but it can share infrastructure with other extraction tasks.

---

## 14. Processing State Store

The processing state store is not the memory backbone; it is the operational control plane. It tracks whether downstream processing has completed.

### 14.1 Role

It answers:

```text
Has this timeline record been embedded?
Has entity extraction completed?
Has causal linking completed?
Has contradiction checking completed?
Has graph sync completed?
Has consolidation completed?
Did any processing step fail?
```

### 14.2 Example Table

```sql
CREATE TABLE processing_state (
    timeline_record_id UUID PRIMARY KEY,

    vector_status TEXT DEFAULT 'pending',
    entity_extraction_status TEXT DEFAULT 'pending',
    claim_extraction_status TEXT DEFAULT 'pending',
    causal_link_status TEXT DEFAULT 'pending',
    graph_sync_status TEXT DEFAULT 'pending',
    contradiction_status TEXT DEFAULT 'pending',
    consolidation_status TEXT DEFAULT 'not_started',

    processing_priority TEXT DEFAULT 'normal',
    retrieval_reinforcement_count INTEGER DEFAULT 0,

    last_processed_at TIMESTAMPTZ,
    last_error TEXT,
    updated_at TIMESTAMPTZ DEFAULT now()
);
```

### 14.3 Design Note

This table should not become the philosophical center of memory. It exists so the system can operate reliably.

---

## 15. Salience, Priority, and Enrichment Policy

Determining the importance of an event and/or of an episode is a critical aspect of the quality of the episodic memory. Doing that determination is expensive and time-consuming. Because of that, Pensieve should avoid treating write-time importance scoring as the main answer to memory quality. Instead Pensieve needs to use a philosophy of *store first and decide later*.

Because the timeseries backbone is optimized for append-only ingestion, the system should preserve raw memory cheaply and let consolidation, retrieval, and later reinforcement determine long-term salience.

### 15.1 Minimal Write-Time Priority

At ingestion time, only minimal priority classification is needed:

```text
normal
urgent_enrichment
skip_enrichment_for_now
```

`urgent_enrichment` should be reserved for obvious cases:

```text
- explicit “remember this”
- explicit correction
- explicit user preference update
- explicit decision
- safety-sensitive or operationally critical memory
- direct reference to prior memory
```

### 15.2 Retrieval-Based Promotion

Retrieval-based promotion is more principled than heavy write-time scoring. If a record, episode, claim, or memory is repeatedly retrieved, referenced, or used in answers, it should become more salient. 
Example:

```text
record initially has normal priority
record is retrieved 12 times
record participates in 4 causal links
record is referenced in 3 consolidated summaries
system promotes it for deeper enrichment or retention
```

### 15.3 Salience During Consolidation

The summarizer should make salience judgments during consolidation. It decides:

```text
- Which turns were pivotal?
- Which claims should remain active?
- Which details can be compressed?
- Which raw records should be retained at full fidelity?
- Which events are worth linking to consolidated memories?
```

This avoids building a large standalone chitchat-filtering system.

---

## 16. Summarizer and Consolidation Policy

### 16.1 Role

The summarizer compresses episodes into higher-level representations. It consumes episode boundaries as its primary unit of work. This is why episode detection is foundational.

### 16.2 Consolidation Inputs

```text
episode_id
ordered timeline records within the episode
causal links inside and across episodes
assertions and revisions
retrieval reinforcement counts
existing consolidated memories
```

### 16.3 Consolidation Outputs

```text
episode_summary timeline record
updated consolidated memory
pivotal turn markers
retention recommendations
new or updated graph edges
new or updated vector embeddings
```

### 16.4 Age-Tier Policy

Initial policy:

```text
Recent memory:
Full turn-level fidelity.

Medium-term memory:
Episode summaries plus pivotal turns.

Old memory:
Distilled claims, relationships, decisions, and consolidated memories.
```

Raw turns should generally be archived or compressed, not deleted, unless there is an explicit deletion/forgetting requirement.

---

## 17. Query Orchestrator

The query orchestrator coordinates retrieval while preserving the timeline-first philosophy. The orchestrator should not flatten Pensieve into generic multi-database retrieval. All paths should ultimately resolve to timeline records, episodes, causal chains, claims, or time ranges.

### 17.1 Responsibilities

```text
1. Classify query intent.
2. Select retrieval strategy.
3. Resolve semantic or graph pointers into timeline anchors.
4. Retrieve ordered timeline evidence.
5. Expand through episode boundaries or causal links when needed.
6. Resolve current vs historical belief state.
7. Evaluate whether retrieved context is sufficient.
8. Iterate retrieval when necessary.
9. Merge evidence.
10. Build context for answer generation.
```

### 17.2 Query Planner

The planner can be a small LLM, a rules engine, or a hybrid. It should output a constrained retrieval plan, not a final answer. Example:

```json
{
  "query_type": "evolution_over_time",
  "primary_path": "semantic_to_timeline_to_causal_chain",
  "needs": {
    "timeline": true,
    "semantic": true,
    "graph": true,
    "episodes": true,
    "causal_links": true,
    "belief_state": false
  },
  "semantic_topics": ["episodic memory", "timeseries database"],
  "result_shape": "chronological_narrative"
}
```

### 17.3 Retrieval Controller

The retrieval controller executes the plan and manages iterative retrieval. Simple queries may need only one retrieval pass. Complex queries may require several passes. The retrieval controller owns this loop:

```text
1. Run initial retrieval plan.
2. Normalize retrieved evidence.
3. Evaluate context sufficiency.
4. If sufficient, stop retrieval.
5. If insufficient, refine retrieval plan.
6. Retrieve additional evidence.
7. Repeat until sufficient or retrieval budget is exhausted.
```

The answer-generation LLM may notice missing context, but the orchestrator should own the retrieval loop. This keeps retrieval behavior inspectable and debuggable.

### 17.4 Context Sufficiency Evaluator

The context sufficiency evaluator decides whether the current evidence set is adequate for the query. It checks for issues such as:

```text
- missing time ranges
- unresolved references
- large chronological gaps
- contradictory assertions
- missing episode boundaries
- missing causal links
- too few temporally separated evidence points
- evidence that is semantically relevant but temporally incomplete
```

Example rules:

```text
If query_type = conversation_replay:
    one ordered conversation or episode range may be sufficient.

If query_type = current_belief_state:
    assertions and supersession status must be checked.

If query_type = evolution_over_time:
    evidence should include multiple temporally separated episodes or records.

If query_type = causal_chain:
    causal links should be followed backward until a root, confidence cutoff, or max depth.

If query_type = contradiction_check:
    competing assertions and revision records must be retrieved.
```

This component may be rule-based, LLM-assisted, or hybrid.

### 17.5 Boundary Between Orchestrator and Answer Generation

The orchestrator is responsible for retrieval and context construction. The answer-generation LLM is responsible for producing the final response from the supplied context. The boundary should be explicit:

```text
Query Orchestrator:
- plans retrieval
- retrieves evidence
- checks sufficiency
- iterates if needed
- merges evidence
- builds compact context

Answer Generation LLM:
- reads the prepared context
- answers the user
- identifies uncertainty or insufficiency when present
```

The answer-generation LLM should not silently perform hidden retrieval decisions. If more retrieval is needed, that request should go back through the orchestrator.

### 17.6 Query Types

```text
temporal_recall
conversation_replay
episode_replay
semantic_recall
causal_chain
relationship_query
current_belief_state
historical_belief_state
evolution_over_time
contradiction_check
project_continuity
```

### 17.7 Retrieval Strategies

```text
timeline_window
conversation_replay
episode_replay
semantic_to_timeline
semantic_to_episode_replay
graph_to_timeline
causal_chain_replay
belief_state_resolution
timeline_diff
iterative_evolution_retrieval
```

### 17.8 Evidence Normalization

All retrieval paths should return timeline-anchored evidence. Example:

```json
{
  "timeline_record_id": "tl_123",
  "episode_id": "ep_456",
  "source": "semantic|timeline|graph|causal|belief_state",
  "timestamp_start": "2026-05-11T10:32:00Z",
  "record_type": "raw_turn",
  "snippet": "...",
  "semantic_score": 0.91,
  "causal_role": "consequence",
  "belief_status": "active",
  "graph_relations": ["refines", "depends_on"]
}
```

### 17.9 Retrieval Reinforcement

After a successful answer, the orchestrator should record which timeline records, episodes, causal links, assertions, and summaries were actually used. This supports retrieval-based promotion. Example reinforcement signals:

```text
retrieved
included_in_context
cited_in_answer
used_for_belief_resolution
used_for_causal_chain
used_for_consolidation
```

These signals are more principled than heavy write-time importance scoring.

---

## 18. Example Query Flows

### 18.1 Temporal Replay

Query:

```text
Walk me through our discussion about Pensieve.
```

Flow:

```text
1. Use semantic search to identify relevant episode_ids or timeline ranges.
2. Use episode boundaries to select coherent episodes.
3. Replay ordered timeline records from the timeseries backbone.
4. Use summaries if the episode is old or compressed.
5. Generate answer as a chronological narrative.
```

### 18.2 Causal Question

Query:

```text
Why did we decide that the timeseries DB should be the backbone?
```

Flow:

```text
1. Search for the relevant decision/assertion.
2. Resolve to timeline_record_id and episode_id.
3. Follow causal links backward.
4. Replay the causal chain in time order.
5. Answer using the chain of reasoning.
```

### 18.3 Current Belief State

Query:

```text
What is our current position on importance scoring?
```

Flow:

```text
1. Search assertions related to importance scoring.
2. Use revision tracker to identify active vs superseded claims.
3. Use timeline to inspect the latest relevant episode.
4. Return the current position and mention historical changes if needed.
```

### 18.4 Evolution Over Time

Query:

```text
How has the architecture changed since the first design?
```

Flow:

```text
1. Semantic search finds relevant architecture episodes.
2. Timeline orders them chronologically.
3. Causal linker identifies refinement/revision edges.
4. Revision tracker identifies superseded design claims.
5. Answer is generated as a staged evolution.
```

---

## 19. Suggested Implementation Phases

The implementation plan should distinguish between the minimum viable Pensieve and the later structured-reasoning layers.

The minimum viable Pensieve is:

```text
1. Timeseries backbone
2. Episode boundaries
3. Semantic projection
```

This is the smallest version that preserves the system's core identity: memory as a traversable timeline with coherent episodes and semantic entry points.

### Phase 1: Timeline Backbone and Replay

Build:

```text
- timeline_records hypertable
- raw_turn ingestion
- durable IDs
- conversation replay
- participant time windows
- latest records retrieval
- basic processing_state table
```

Goal:

```text
Make memory a traversable timeline from day one.
```

---

### Phase 2: Episodes and Semantic Projection

Build:

```text
- episode detector
- episode_start and episode_end records
- episodes table
- episode replay
- provisional episode assignment
- embeddings for turns and episode summaries
- vector store or pgvector
- semantic_to_timeline retrieval
- semantic_to_episode retrieval
```

Goal:

```text
Create principled units for recall and consolidation, and use semantic search as a pointer into the timeline.
```

This completes the minimum viable Pensieve.

---

### Phase 3: Shared Structured Enrichment

Build the shared extraction substrate for later causal, graph, and revision capabilities.

Build:

```text
- enrichment_jobs
- extracted_entities
- extracted_claims
- extracted_relations
- causal link candidates
- assertion revision candidates
- confidence scores
- retry/failure handling
- graph sync event structure
```

Goal:

```text
Design causal linking, graph projection, and revision tracking together, even if they are enabled incrementally.
```

This phase creates the infrastructure needed for deeper episodic reasoning.

---

### Phase 4: Causality, Graph Projection, and Belief State

Build:

```text
- explicit back-reference detection
- local continuation links
- causal_links table
- causal_chain_replay query path
- entity extraction
- claim extraction
- relationship extraction
- graph sync
- assertion index
- supersession detection
- historical belief queries
- current belief queries
```

Goal:

```text
Add temporal dependency, structured relationships, and current-vs-historical belief reasoning while preserving timeline anchoring.
```

Causal linking should remain first-class inside this phase, even though it shares infrastructure with entity and claim extraction.

---

### Phase 5: Consolidation and Advanced Query Orchestration

Build:

```text
- episode-based summarization
- pivotal turn identification
- episode summary records
- retrieval-based promotion
- retention/compression policy
- query planner
- retrieval controller
- context sufficiency evaluator
- evidence normalization
- causal and episode expansion
- belief-state resolution
- answer context builder
```

Goal:

```text
Compress memory without losing temporal structure, and support complex episodic reasoning across timeline, semantic pointers, graph relationships, causal links, and belief state.
```

---

## 20. Recommended Starting Stack

Initial stack:

```text
TimescaleDB:
- timeline backbone
- raw turns
- timeline records
- episodes
- assertions
- causal links
- processing state

pgvector or Qdrant:
- semantic projection

PostgreSQL tables or Neo4j:
- graph projection

Queue system:
- Redis Queue, Celery, BullMQ, SQS, or Kafka

LLM services:
- episode boundary support
- entity/claim extraction
- causal linking
- summarization
- query planning
```

A good early implementation can keep most state in TimescaleDB/PostgreSQL and add dedicated vector/graph infrastructure only when needed.

---

## 21. Open Design Questions

### 21.1 Timeline Record Types

Which record types should be stored directly in the timeline at v1?

Minimum:

```text
raw_turn
episode_start
episode_end
episode_summary
assertion_created
causal_link_created
```

### 21.2 Episode Boundary Correction

Can episode boundaries be revised after the fact?

Likely answer:

```text
Yes. Boundaries should be provisional initially and corrected during consolidation.
```

### 21.3 Causal Link Aggressiveness

How aggressively should the system infer implicit causal links?

Likely answer:

```text
Start conservative. Capture explicit references and obvious continuations first.
```

### 21.4 Semantic Co-Location

Should embeddings live in TimescaleDB via pgvector or in a dedicated vector DB?

Likely answer:

```text
Start with pgvector if simplicity matters. Move to a dedicated vector DB if scale or retrieval quality requires it.
```

### 21.5 Graph Scope

Should every entity and relation be pushed to the graph?

Likely answer:

```text
No. Prioritize entities, claims, decisions, and relations that participate in episodes, causal links, revisions, or consolidated memories.
```

### 21.6 Salience Policy

Should importance scoring happen at write time?

Likely answer:

```text
Only minimally. Store first. Let retrieval frequency, causal participation, episode consolidation, and user feedback determine long-term salience.
```

---

### 21.7 Timeline Ledger Scaling

How much should be queried directly from the `timeline_records` hypertable versus companion tables?

Likely answer:

```text
Use the timeline for replay, time windows, ordering, and historical ledger traversal. Use companion tables for specialized access patterns such as assertion lookup, causal traversal, episode selection, and belief-state resolution.
```

### 21.8 Iterative Retrieval Budget

How many retrieval passes should the orchestrator be allowed to perform for complex queries?

Likely answer:

```text
Use query-type-specific budgets. Simple replay queries should usually be one pass. Evolution, causal-chain, and contradiction queries may require iterative retrieval with clear stopping conditions.
```

---

## 22. Summary

Pensieve should remain timeseries-native.

The corrected architecture is:

```text
Timeseries backbone:
The primary episodic memory substrate and append-only temporal ledger.

Companion query surfaces:
Specialized access paths for episodes, assertions, causal links, consolidated memories, and enrichment artifacts.

Episode boundaries:
The principled unit of discourse and consolidation.

Causal links:
First-class temporal/narrative edges.

Semantic projection:
A meaning-based pointer system into the timeline.

Graph projection:
A relationship system anchored to timeline records.

Shared enrichment substrate:
Common infrastructure for causal linking, entity extraction, claim extraction, graph sync, and revision tracking.

Processing state:
Operational metadata for async enrichment and reliability.

Consolidation:
Episode-based compression and salience judgment.

Query orchestrator:
A planner, retrieval controller, sufficiency evaluator, and evidence assembler that ultimately resolves retrieval back to the timeline.
```

The most important design correction is:

> Do not demote the timeseries database into a derived index. The timeseries database is Pensieve's backbone. Other systems point into it.

The second most important correction is:

> Do not flatten memory into independent events only. Episodes and causal links are first-class structures required for genuine episodic memory.

The third correction is:

> Avoid heavy write-time importance scoring. Store first, then let consolidation, retrieval use, causal participation, and explicit user feedback determine long-term salience.

