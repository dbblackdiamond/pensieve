// Package neo4j is the Neo4j graph.Store adapter — the production projection store
// (design §10) and the SINGLE writer to Neo4j (§5: causal links and beliefs reach the
// graph only through graphd's outbox drain, never written here directly by causald/
// beliefd). Per the adapter-fidelity split (§5.4) it owns ALL traversal correctness
// the mem adapter deliberately lacks: multi-hop pathfinding (Reachable) and
// graph_to_timeline over arbitrary edge patterns. Its tests are gated behind
// testcontainers Neo4j (CI + make dev), never run in zero-dep make local.
//
// Schema/constraints are provisioned by Bootstrap (a migrate-equivalent for Neo4j,
// explicitly NOT the SQL migrations set, §5.4). Node labels and edge types are a
// CLOSED allow-list (the graph.NodeLabel / graph.EdgeType constants); Cypher cannot
// parametrize a label/relationship type, so they are validated against that allow-list
// before being interpolated — never raw caller input.
package neo4j

import (
	"context"
	"fmt"

	neo4jdriver "github.com/neo4j/neo4j-go-driver/v5/neo4j"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Store implements graph.Store over a Neo4j bolt driver.
type Store struct {
	driver neo4jdriver.DriverWithContext
	db     string // target database (empty = server default)
}

// Config wires the Neo4j connection.
type Config struct {
	URI      string // e.g. bolt://localhost:7687 or neo4j://host:7687
	Username string
	Password string
	Database string // optional; empty uses the server default DB
}

// New opens a Neo4j driver and verifies connectivity. The caller owns Close.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.URI == "" {
		return nil, fmt.Errorf("neo4j: URI is required")
	}
	d, err := neo4jdriver.NewDriverWithContext(cfg.URI, neo4jdriver.BasicAuth(cfg.Username, cfg.Password, ""))
	if err != nil {
		return nil, fmt.Errorf("neo4j: open driver: %w", err)
	}
	if err := d.VerifyConnectivity(ctx); err != nil {
		_ = d.Close(ctx)
		return nil, fmt.Errorf("neo4j: verify connectivity: %w", err)
	}
	return &Store{driver: d, db: cfg.Database}, nil
}

// Close releases the driver.
func (s *Store) Close(ctx context.Context) error { return s.driver.Close(ctx) }

// baseLabel is the shared label EVERY node carries in addition to its semantic label
// (Entity/Claim/…). Key lookups (Upsert's edge MATCH, GraphToTimeline, Reachable)
// MATCH on :GraphNode so they hit the uniqueness-constraint index — a label-less
// MATCH (n {key}) cannot use any index in Neo4j and would full-scan at graph scale.
// Keys are globally unique by prefix (rec:/claim:/entity:), so one constraint suffices.
const baseLabel = "GraphNode"

// Bootstrap provisions the node-key uniqueness constraint (on the shared :GraphNode
// label) that makes Upsert's MERGE idempotent and every key lookup index-backed. It is
// the Neo4j analog of `pensieve migrate up`, idempotent via IF NOT EXISTS. Call once at
// startup.
func (s *Store) Bootstrap(ctx context.Context) error {
	session := s.session(ctx, neo4jdriver.AccessModeWrite)
	defer session.Close(ctx)
	cy := fmt.Sprintf("CREATE CONSTRAINT node_key IF NOT EXISTS FOR (n:%s) REQUIRE n.key IS UNIQUE", baseLabel)
	if _, err := session.ExecuteWrite(ctx, func(tx neo4jdriver.ManagedTransaction) (any, error) {
		return tx.Run(ctx, cy, nil)
	}); err != nil {
		return fmt.Errorf("neo4j bootstrap constraint: %w", err)
	}
	return nil
}

// Purge deletes every node and edge. It is the graph-rebuild primitive (the graph is
// a projection — it can always be re-derived from the timeline + outbox) and the
// per-test reset hook. It does NOT touch the timeline or the outbox.
func (s *Store) Purge(ctx context.Context) error {
	session := s.session(ctx, neo4jdriver.AccessModeWrite)
	defer session.Close(ctx)
	_, err := session.ExecuteWrite(ctx, func(tx neo4jdriver.ManagedTransaction) (any, error) {
		return tx.Run(ctx, "MATCH (n) DETACH DELETE n", nil)
	})
	if err != nil {
		return fmt.Errorf("neo4j purge: %w", err)
	}
	return nil
}

// Upsert implements graph.Store: enforce the anchor invariant on every node/edge
// (all-or-nothing, before any write), then MERGE the nodes and edges idempotently in
// ONE transaction.
func (s *Store) Upsert(ctx context.Context, nodes []graph.Node, edges []graph.Edge) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, n := range nodes {
		if !n.Valid() {
			return graph.ErrDetachedNode
		}
		if _, err := validLabel(n.Label); err != nil {
			return err
		}
	}
	for _, e := range edges {
		if !e.Valid() {
			return graph.ErrDetachedNode
		}
		if _, err := validEdgeType(e.Type); err != nil {
			return err
		}
	}
	session := s.session(ctx, neo4jdriver.AccessModeWrite)
	defer session.Close(ctx)
	_, err := session.ExecuteWrite(ctx, func(tx neo4jdriver.ManagedTransaction) (any, error) {
		for _, n := range nodes {
			label, _ := validLabel(n.Label) // validated above
			// MERGE on the indexed :GraphNode key; SET adds the semantic label.
			cy := fmt.Sprintf(`
				MERGE (n:%s {key: $key})
				SET n:%s, n.participant_id = $participant_id, n.record_id = $record_id, n.ts_micros = $ts_micros,
				    n.conversation_id = $conversation_id, n.turn_id = $turn_id, n.episode_id = $episode_id,
				    n.confidence = $confidence`, baseLabel, label)
			if _, err := tx.Run(ctx, cy, nodeParams(n)); err != nil {
				return nil, fmt.Errorf("merge node %q: %w", n.Key, err)
			}
		}
		for _, e := range edges {
			etype, _ := validEdgeType(e.Type) // validated above
			// MATCH endpoints by indexed key; MERGE the typed edge idempotently.
			cy := fmt.Sprintf(`
				MATCH (a:%[1]s {key: $from}), (b:%[1]s {key: $to})
				MERGE (a)-[r:%[2]s]->(b)
				SET r.participant_id = $participant_id, r.record_id = $record_id, r.ts_micros = $ts_micros`, baseLabel, etype)
			if _, err := tx.Run(ctx, cy, edgeParams(e)); err != nil {
				return nil, fmt.Errorf("merge edge %s %s->%s: %w", e.Type, e.From, e.To, err)
			}
		}
		return nil, nil
	})
	if err != nil {
		return fmt.Errorf("neo4j upsert: %w", err)
	}
	return nil
}

// GraphToTimeline implements graph.Store: the SINGLE-HOP neighbour lookup along
// q.EdgeType, returning the neighbours' anchors (ascending by ts then record id).
func (s *Store) GraphToTimeline(ctx context.Context, q graph.Query) ([]memory.Anchor, error) {
	rel := "r"
	if q.EdgeType != "" {
		etype, err := validEdgeType(q.EdgeType)
		if err != nil {
			return nil, err
		}
		rel = "r:" + etype
	}
	cy := fmt.Sprintf(`
		MATCH (a:%s {key: $seed})-[%s]->(b)
		RETURN b.record_id AS record_id, b.ts_micros AS ts_micros
		ORDER BY ts_micros, record_id`, baseLabel, rel)
	if q.Limit > 0 {
		cy += fmt.Sprintf(" LIMIT %d", q.Limit)
	}
	return s.queryAnchors(ctx, cy, map[string]any{"seed": q.SeedKey})
}

// Reachable is the MULTI-HOP traversal primitive the mem adapter does NOT implement
// (§5.4): all nodes reachable from seed along 1..maxDepth edges of edgeType, returned
// as distinct anchors. This is where graph-traversal correctness lives and is tested
// only against real Neo4j.
func (s *Store) Reachable(ctx context.Context, seedKey string, edgeType graph.EdgeType, maxDepth int) ([]memory.Anchor, error) {
	if maxDepth <= 0 {
		return nil, nil
	}
	rel := ""
	if edgeType != "" {
		etype, err := validEdgeType(edgeType)
		if err != nil {
			return nil, err
		}
		rel = ":" + etype
	}
	// Variable-length path 1..maxDepth; DISTINCT collapses multiple paths to one node.
	cy := fmt.Sprintf(`
		MATCH (a:%s {key: $seed})-[%s*1..%d]->(b)
		RETURN DISTINCT b.record_id AS record_id, b.ts_micros AS ts_micros
		ORDER BY ts_micros, record_id`, baseLabel, rel, maxDepth)
	return s.queryAnchors(ctx, cy, map[string]any{"seed": seedKey})
}

// queryAnchors runs a read query returning (record_id, ts_micros) rows as Anchors.
func (s *Store) queryAnchors(ctx context.Context, cypher string, params map[string]any) ([]memory.Anchor, error) {
	session := s.session(ctx, neo4jdriver.AccessModeRead)
	defer session.Close(ctx)
	res, err := session.ExecuteRead(ctx, func(tx neo4jdriver.ManagedTransaction) (any, error) {
		r, err := tx.Run(ctx, cypher, params)
		if err != nil {
			return nil, err
		}
		return r.Collect(ctx)
	})
	if err != nil {
		return nil, fmt.Errorf("neo4j query: %w", err)
	}
	records, _ := res.([]*neo4jdriver.Record)
	var out []memory.Anchor
	for _, rec := range records {
		ridVal, _ := rec.Get("record_id")
		tsVal, _ := rec.Get("ts_micros")
		ridStr, _ := ridVal.(string)
		id, err := uuid.Parse(ridStr)
		if err != nil {
			return nil, fmt.Errorf("neo4j record_id %q: %w", ridStr, err)
		}
		ts, ok := tsVal.(int64) // the driver returns integers as int64
		if !ok {
			return nil, fmt.Errorf("neo4j ts_micros: unexpected type %T for record %q", tsVal, ridStr)
		}
		out = append(out, memory.Anchor{RecordID: id, TSMicros: ts})
	}
	return out, nil
}

func (s *Store) session(ctx context.Context, mode neo4jdriver.AccessMode) neo4jdriver.SessionWithContext {
	cfg := neo4jdriver.SessionConfig{AccessMode: mode}
	if s.db != "" {
		cfg.DatabaseName = s.db
	}
	return s.driver.NewSession(ctx, cfg)
}

func nodeParams(n graph.Node) map[string]any {
	p := map[string]any{
		"key":             n.Key,
		"participant_id":  n.ParticipantID.String(),
		"record_id":       n.Anchor.RecordID.String(),
		"ts_micros":       n.Anchor.TSMicros,
		"conversation_id": uuidOrNil(n.ConversationID),
		"turn_id":         uuidOrNil(n.TurnID),
		"episode_id":      nil,
		"confidence":      n.Confidence,
	}
	if n.EpisodeID != nil {
		p["episode_id"] = n.EpisodeID.String()
	}
	return p
}

func edgeParams(e graph.Edge) map[string]any {
	return map[string]any{
		"from":           e.From,
		"to":             e.To,
		"participant_id": e.ParticipantID.String(),
		"record_id":      e.Anchor.RecordID.String(),
		"ts_micros":      e.Anchor.TSMicros,
	}
}

func uuidOrNil(id uuid.UUID) any {
	if id == uuid.Nil {
		return nil
	}
	return id.String()
}
