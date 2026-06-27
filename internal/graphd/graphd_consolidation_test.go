package graphd_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/graphd"
	"github.com/dbblackdiamond/pensieve/internal/graphsync"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	graphmempkg "github.com/dbblackdiamond/pensieve/internal/repo/graph/mem"
	metamempkg "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
)

// TestConsolidationEventProjectsGraph is the §13/CG1 regression: a consolidated_memory_created
// outbox event drains into a ConsolidatedMemory node + an Episode node + a belongs_to_episode
// edge + an expands_on edge to each pivotal turn (a default-case no-op would be the bug).
func TestConsolidationEventProjectsGraph(t *testing.T) {
	ctx := context.Background()
	outbox := graphsync.NewMemOutbox()
	gs := graphmempkg.New()

	pid := uuid.New()
	cmID := uuid.New()
	episodeID := uuid.New()
	summary := memory.NewAnchor(uuid.New(), base)
	pivot := memory.NewAnchor(uuid.New(), base)

	payload := map[string]any{
		"consolidated_memory_id": cmID.String(),
		"episode_id":             episodeID.String(),
		"participant_id":         pid.String(),
		"conversation_id":        uuid.New().String(),
		"summary":                map[string]any{"record_id": summary.RecordID.String(), "ts_micros": summary.TSMicros},
		"pivotal":                []map[string]any{{"record_id": pivot.RecordID.String(), "ts_micros": pivot.TSMicros}},
	}
	b, _ := json.Marshal(payload)
	outbox.Put(summary, pid, []enrichment.GraphSyncEvent{{Type: enrichment.EventConsolidatedMemoryCreated, Payload: b}})

	// metamem's SetStageStatus no-ops on the summary anchor (a synthetic record with no
	// processing_state row), so the aggregate graph_sync flip is harmless here.
	gd := graphd.New(graphd.Config{Outbox: outbox, Graph: gs, Proc: metamempkg.New()})
	if err := gd.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}

	// ConsolidatedMemory node, Episode node, pivotal TimelineRecordReference node.
	cmNode, ok := gs.Node("cm:" + cmID.String())
	if !ok || cmNode.Label != graph.LabelConsolidatedMemory {
		t.Fatalf("ConsolidatedMemory node missing/wrong label: %+v ok=%v", cmNode, ok)
	}
	if cmNode.EpisodeID == nil || *cmNode.EpisodeID != episodeID {
		t.Fatalf("ConsolidatedMemory node not anchored to its episode: %+v", cmNode)
	}
	epNode, ok := gs.Node("ep:" + episodeID.String())
	if !ok || epNode.Label != graph.LabelEpisode {
		t.Fatalf("Episode node missing/wrong label: %+v ok=%v", epNode, ok)
	}
	if _, ok := gs.Node("rec:" + pivot.RecordID.String()); !ok {
		t.Fatal("pivotal TimelineRecordReference node missing")
	}
	// belongs_to_episode + expands_on edges.
	if gs.EdgeCount() != 2 {
		t.Fatalf("edge count = %d, want 2 (belongs_to_episode + expands_on)", gs.EdgeCount())
	}
}
