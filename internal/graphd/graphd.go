// Package graphd is the graph-sync drainer (design §10). It is NOT a queue consumer:
// it polls the graph_sync_events outbox (graphsync.Reader), upserts the described
// nodes/edges into the GraphStore, marks each event consumed, and — once NO pending
// event remains for a record's anchor — flips processing_state.graph_sync_status to
// done (the aggregate flip, §13/F6, since one record emits many events).
//
// graphd is a PURE drainer: it never resolves the ledger or does episode membership.
// Every Phase-4 event carries a self-sufficient payload (§5.2a) with both endpoints'
// anchor-invariant fields, so graphd writes the graph straight from the payload.
// The participation filter (§5.3) admits causal-link and belief edges (which inherently
// participate) and treats enrichd's raw *_extracted events as no-ops in the MVP
// (their participation requires cross-referencing, deferred). See the Phase-4 spec §5.
package graphd

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/graphsync"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

const (
	defaultPollInterval = 5 * time.Second
	defaultBatch        = 64
)

// Outbox is the graph-sync outbox graphd drains (graphsync.Reader).
type Outbox interface {
	Pending(ctx context.Context, limit int) ([]graphsync.Event, error)
	MarkConsumed(ctx context.Context, eventID uuid.UUID) error
	PendingForAnchor(ctx context.Context, anchor memory.Anchor) (int, error)
}

// Status flips graph_sync_status (subset of meta.Store).
type Status interface {
	SetStageStatus(ctx context.Context, anchor memory.Anchor, stage meta.Stage, status meta.StageStatus, errMsg string) error
}

// Config wires the daemon's collaborators.
type Config struct {
	Outbox       Outbox
	Graph        graph.Store
	Proc         Status
	PollInterval time.Duration
	BatchSize    int
}

// Daemon is the graph-sync drainer.
type Daemon struct {
	outbox Outbox
	graph  graph.Store
	proc   Status
	poll   time.Duration
	batch  int
}

// New builds the graphd daemon.
func New(cfg Config) *Daemon {
	d := &Daemon{outbox: cfg.Outbox, graph: cfg.Graph, proc: cfg.Proc, poll: cfg.PollInterval, batch: cfg.BatchSize}
	if d.poll <= 0 {
		d.poll = defaultPollInterval
	}
	if d.batch <= 0 {
		d.batch = defaultBatch
	}
	return d
}

// Run drains the outbox on a ticker until ctx is cancelled.
func (d *Daemon) Run(ctx context.Context) error {
	ticker := time.NewTicker(d.poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := d.Drain(ctx); err != nil && ctx.Err() == nil {
				logging.Logger().Warn("graphd drain failed", "error", err)
			}
		}
	}
}

// Drain processes one batch of pending outbox events. Exported so tests can drive it
// deterministically.
func (d *Daemon) Drain(ctx context.Context) error {
	events, err := d.outbox.Pending(ctx, d.batch)
	if err != nil {
		return fmt.Errorf("graphd pending: %w", err)
	}
	affected := make(map[memory.Anchor]struct{})
	for _, ev := range events {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		nodes, edges, err := build(ev)
		if err != nil {
			// A malformed event must still be consumed — otherwise it stays pending
			// forever and the anchor's graph_sync_status never flips (PendingForAnchor
			// never reaches 0). Drop it (logged) rather than block the record.
			logging.Logger().Warn("graphd dropping malformed event", "event", ev.EventID, "type", ev.Type, "error", err)
		} else if len(nodes) > 0 || len(edges) > 0 {
			if uerr := d.graph.Upsert(ctx, nodes, edges); uerr != nil {
				return fmt.Errorf("graphd upsert: %w", uerr)
			}
		}
		if err := d.outbox.MarkConsumed(ctx, ev.EventID); err != nil {
			return fmt.Errorf("graphd mark consumed: %w", err)
		}
		affected[ev.Anchor] = struct{}{}
	}
	// Aggregate flip: graph_sync_status=done only when no pending event remains for
	// the anchor (a record emits many events across producers — §13/F6).
	for anchor := range affected {
		n, err := d.outbox.PendingForAnchor(ctx, anchor)
		if err != nil {
			return fmt.Errorf("graphd pending-for-anchor: %w", err)
		}
		if n == 0 {
			if err := d.proc.SetStageStatus(ctx, anchor, meta.StageGraphSync, meta.StatusDone, ""); err != nil {
				return fmt.Errorf("graphd set status: %w", err)
			}
		}
	}
	return nil
}

// build turns one outbox event into graph nodes/edges per the §5.2a payload contract.
// Returns (nil, nil, nil) for events that do not project a node in the MVP (the
// enrichd raw *_extracted events — participation requires cross-referencing).
func build(ev graphsync.Event) ([]graph.Node, []graph.Edge, error) {
	switch ev.Type {
	case enrichment.EventCausalLinkCreated:
		return buildCausal(ev)
	case enrichment.EventSupersedes, enrichment.EventRevises:
		return buildBelief(ev)
	case enrichment.EventConsolidatedMemoryCreated:
		return buildConsolidated(ev)
	default:
		return nil, nil, nil // *_extracted: drained as a no-op (participation deferred)
	}
}

type endpoint struct {
	RecordID       string  `json:"record_id"`
	TSMicros       int64   `json:"ts_micros"`
	Confidence     float64 `json:"confidence"`
	ConversationID string  `json:"conversation_id"`
	TurnID         string  `json:"turn_id"`
	EpisodeID      string  `json:"episode_id"`
}

func (e endpoint) anchored(participant uuid.UUID, conf float64) (graph.Anchored, error) {
	rid, err := uuid.Parse(e.RecordID)
	if err != nil {
		return graph.Anchored{}, fmt.Errorf("endpoint record_id: %w", err)
	}
	a := graph.Anchored{Anchor: memory.Anchor{RecordID: rid, TSMicros: e.TSMicros}, ParticipantID: participant, Confidence: conf}
	if cid, err := uuid.Parse(e.ConversationID); err == nil {
		a.ConversationID = cid
	}
	if tid, err := uuid.Parse(e.TurnID); err == nil {
		a.TurnID = tid
	}
	if eid, err := uuid.Parse(e.EpisodeID); err == nil {
		a.EpisodeID = &eid // resolved by the producer (§5.2a); graphd never resolves
	}
	return a, nil
}

type causalPayload struct {
	LinkType   string   `json:"link_type"`
	Confidence float64  `json:"confidence"`
	Source     endpoint `json:"source"`
	Target     endpoint `json:"target"`
}

func buildCausal(ev graphsync.Event) ([]graph.Node, []graph.Edge, error) {
	var p causalPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		return nil, nil, fmt.Errorf("causal payload: %w", err)
	}
	srcA, err := p.Source.anchored(ev.ParticipantID, p.Confidence)
	if err != nil {
		return nil, nil, err
	}
	tgtA, err := p.Target.anchored(ev.ParticipantID, p.Confidence)
	if err != nil {
		return nil, nil, err
	}
	srcNode := graph.Node{Key: "rec:" + p.Source.RecordID, Label: graph.LabelTimelineRecord, Anchored: srcA}
	tgtNode := graph.Node{Key: "rec:" + p.Target.RecordID, Label: graph.LabelTimelineRecord, Anchored: tgtA}
	edge := graph.Edge{Type: causalEdgeType(p.LinkType), From: srcNode.Key, To: tgtNode.Key, Anchored: srcA}
	return []graph.Node{srcNode, tgtNode}, []graph.Edge{edge}, nil
}

func causalEdgeType(linkType string) graph.EdgeType {
	switch linkType {
	case "continuation":
		return graph.EdgeContinues
	case "consequence":
		return graph.EdgeCauses
	default:
		return graph.EdgeBackReference
	}
}

// consolidationPayload mirrors the consolidated daemon's self-sufficient outbox payload
// (spec §5.6): graphd writes the ConsolidatedMemory node + its edges straight from it.
type consolidationPayload struct {
	ConsolidatedMemoryID string     `json:"consolidated_memory_id"`
	EpisodeID            string     `json:"episode_id"`
	ParticipantID        string     `json:"participant_id"`
	ConversationID       string     `json:"conversation_id"`
	Summary              endpoint   `json:"summary"`
	Pivotal              []endpoint `json:"pivotal"`
}

// buildConsolidated projects a consolidation: a ConsolidatedMemory node, an Episode node, a
// belongs_to_episode edge, and an expands_on edge to each pivotal turn (§5.6/§13 CG1). This
// is NEW code — graphd.build() is a closed switch, so the consolidation projection required
// a new event type, this build case, a new node label, and two new edge types.
func buildConsolidated(ev graphsync.Event) ([]graph.Node, []graph.Edge, error) {
	var p consolidationPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		return nil, nil, fmt.Errorf("consolidation payload: %w", err)
	}
	participant := ev.ParticipantID
	episodeUUID, err := uuid.Parse(p.EpisodeID)
	if err != nil {
		return nil, nil, fmt.Errorf("consolidation episode_id: %w", err)
	}
	// Anchor every node at the summary record (within the episode), tagged with the episode.
	anc, err := p.Summary.anchored(participant, p.Summary.Confidence)
	if err != nil {
		return nil, nil, err
	}
	anc.EpisodeID = &episodeUUID

	cmNode := graph.Node{Key: "cm:" + p.ConsolidatedMemoryID, Label: graph.LabelConsolidatedMemory, Anchored: anc}
	epNode := graph.Node{Key: "ep:" + p.EpisodeID, Label: graph.LabelEpisode, Anchored: anc}
	nodes := []graph.Node{cmNode, epNode}
	edges := []graph.Edge{{Type: graph.EdgeBelongsToEpisode, From: cmNode.Key, To: epNode.Key, Anchored: anc}}

	for _, pv := range p.Pivotal {
		pa, err := pv.anchored(participant, pv.Confidence)
		if err != nil {
			return nil, nil, err
		}
		pa.EpisodeID = &episodeUUID
		pvNode := graph.Node{Key: "rec:" + pv.RecordID, Label: graph.LabelTimelineRecord, Anchored: pa}
		nodes = append(nodes, pvNode)
		edges = append(edges, graph.Edge{Type: graph.EdgeExpandsOn, From: cmNode.Key, To: pvNode.Key, Anchored: anc})
	}
	return nodes, edges, nil
}

type beliefPayload struct {
	ClaimID           string    `json:"claim_id"`
	SupersededClaimID string    `json:"superseded_claim_id"`
	Source            endpoint  `json:"source"`
	SupersededSource  *endpoint `json:"superseded_source"`
}

func buildBelief(ev graphsync.Event) ([]graph.Node, []graph.Edge, error) {
	var p beliefPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		return nil, nil, fmt.Errorf("belief payload: %w", err)
	}
	srcA, err := p.Source.anchored(ev.ParticipantID, p.Source.Confidence)
	if err != nil {
		return nil, nil, err
	}
	claimNode := graph.Node{Key: "claim:" + p.ClaimID, Label: graph.LabelClaim, Anchored: srcA}
	nodes := []graph.Node{claimNode}
	var edges []graph.Edge
	if ev.Type == enrichment.EventSupersedes && p.SupersededClaimID != "" && p.SupersededSource != nil {
		oldA, err := p.SupersededSource.anchored(ev.ParticipantID, p.SupersededSource.Confidence)
		if err != nil {
			return nil, nil, err
		}
		oldNode := graph.Node{Key: "claim:" + p.SupersededClaimID, Label: graph.LabelClaim, Anchored: oldA}
		nodes = append(nodes, oldNode)
		edges = append(edges, graph.Edge{Type: graph.EdgeSupersedes, From: claimNode.Key, To: oldNode.Key, Anchored: srcA})
	}
	return nodes, edges, nil
}
