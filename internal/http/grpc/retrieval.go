package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/dbblackdiamond/pensieve/internal/genproto/pensievev1"
	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
)

// retrievalHandler adapts *retrieval.Retriever to the generated RetrievalServer.
type retrievalHandler struct {
	pb.UnimplementedRetrievalServer
	ret *retrieval.Retriever
}

func (h *retrievalHandler) RetrieveTimelineWindow(ctx context.Context, req *pb.TimelineWindowRequest) (*pb.EvidencePage, error) {
	pid, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	page, err := h.ret.TimelineWindow(ctx, pid, fromPBTime(req.GetFrom()), fromPBTime(req.GetTo()), int(req.GetLimit()), req.GetCursor())
	return pageResult("timeline_window", page, err)
}

func (h *retrievalHandler) RetrieveConversationReplay(ctx context.Context, req *pb.ConversationReplayRequest) (*pb.EvidencePage, error) {
	pid, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	conv, err := parseUUID("conversation_id", req.GetConversationId())
	if err != nil {
		return nil, err
	}
	page, err := h.ret.ConversationReplay(ctx, pid, conv, fromPBTime(req.GetFrom()), fromPBTime(req.GetTo()), int(req.GetLimit()), req.GetCursor())
	return pageResult("conversation_replay", page, err)
}

func (h *retrievalHandler) RetrieveEpisodeReplay(ctx context.Context, req *pb.EpisodeReplayRequest) (*pb.EvidencePage, error) {
	ep, err := parseUUID("episode_id", req.GetEpisodeId())
	if err != nil {
		return nil, err
	}
	page, err := h.ret.EpisodeReplay(ctx, ep, int(req.GetLimit()), req.GetCursor())
	return pageResult("episode_replay", page, err)
}

func (h *retrievalHandler) RetrieveRangeAround(ctx context.Context, req *pb.RangeAroundRequest) (*pb.EvidencePage, error) {
	anchor, err := fromPBAnchor(req.GetAnchor())
	if err != nil {
		return nil, err
	}
	page, err := h.ret.RangeAround(ctx, anchor, int(req.GetBefore()), int(req.GetAfter()))
	return pageResult("range_around", page, err)
}

func (h *retrievalHandler) RetrieveSemanticToTimeline(ctx context.Context, req *pb.SemanticRequest) (*pb.EvidencePage, error) {
	pid, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	ev, err := h.ret.SemanticToTimeline(ctx, pid, req.GetQuery(), int(req.GetK()))
	// Score-ordered, k-bounded (no keyset cursor); route through pageResult so
	// ErrStrategyUnavailable maps to Unimplemented, not Internal.
	return pageResult("semantic_to_timeline", retrieval.Page{Evidence: ev}, err)
}

func (h *retrievalHandler) RetrieveSemanticToEpisode(ctx context.Context, req *pb.SemanticRequest) (*pb.EvidencePage, error) {
	pid, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	page, err := h.ret.SemanticToEpisodeReplay(ctx, pid, req.GetQuery(), int(req.GetK()), int(req.GetLimit()), req.GetCursor())
	return pageResult("semantic_to_episode_replay", page, err)
}

func (h *retrievalHandler) RetrieveCausalChain(ctx context.Context, req *pb.CausalChainRequest) (*pb.EvidencePage, error) {
	seed, err := fromPBAnchor(req.GetSeed())
	if err != nil {
		return nil, err
	}
	if req.GetMaxDepth() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "max_depth is mandatory and must be > 0")
	}
	page, err := h.ret.CausalChainReplay(ctx, seed, causal.ChainOptions{
		MaxDepth: int(req.GetMaxDepth()), MinConfidence: req.GetMinConfidence(), Limit: int(req.GetLimit()),
	}, req.GetCursor())
	return pageResult("causal_chain_replay", page, err)
}

func (h *retrievalHandler) RetrieveGraphToTimeline(ctx context.Context, req *pb.GraphToTimelineRequest) (*pb.EvidencePage, error) {
	page, err := h.ret.GraphToTimeline(ctx, graph.Query{
		SeedKey: req.GetSeedKey(), EdgeType: graph.EdgeType(req.GetEdgeType()), Limit: int(req.GetLimit()),
	}, req.GetCursor())
	return pageResult("graph_to_timeline", page, err)
}

func (h *retrievalHandler) RetrieveBeliefState(ctx context.Context, req *pb.BeliefStateRequest) (*pb.EvidencePage, error) {
	pid, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	page, err := h.ret.BeliefStateResolution(ctx, pid, req.GetSubject(), retrieval.BeliefMode(req.GetMode()), fromPBTime(req.GetAt()), int(req.GetLimit()))
	return pageResult("belief_state_resolution", page, err)
}

func (h *retrievalHandler) RetrieveTimelineDiff(ctx context.Context, req *pb.TimelineDiffRequest) (*pb.EvidencePage, error) {
	pid, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	page, err := h.ret.TimelineDiff(ctx, pid, req.GetSubject(), fromPBTime(req.GetFrom()), fromPBTime(req.GetTo()), int(req.GetLimit()), req.GetCursor())
	return pageResult("timeline_diff", page, err)
}

func (h *retrievalHandler) RetrieveEvolution(ctx context.Context, req *pb.EvolutionRequest) (*pb.EvidencePage, error) {
	pid, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	page, err := h.ret.EvolutionRetrieval(ctx, pid, req.GetQuery(), req.GetSubject(), int(req.GetK()))
	return pageResult("iterative_evolution_retrieval", page, err)
}

// pageResult maps a (Page, error) into the wire response, translating a bad cursor / missing
// strategy into InvalidArgument / Unimplemented and any other error into a generic Internal.
func pageResult(op string, page retrieval.Page, err error) (*pb.EvidencePage, error) {
	switch {
	case err == nil:
		return &pb.EvidencePage{Evidence: toPBEvidenceList(page.Evidence), NextCursor: page.NextCursor}, nil
	case errors.Is(err, retrieval.ErrBadCursor), errors.Is(err, retrieval.ErrBadRequest):
		return nil, status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, retrieval.ErrStrategyUnavailable):
		return nil, status.Errorf(codes.Unimplemented, "%s: strategy not configured", op)
	default:
		return nil, internalError(op, err)
	}
}

func fromPBAnchor(a *pb.Anchor) (memory.Anchor, error) {
	if a == nil {
		return memory.Anchor{}, status.Error(codes.InvalidArgument, "anchor required")
	}
	id, err := parseUUID("anchor.record_id", a.GetRecordId())
	if err != nil {
		return memory.Anchor{}, err
	}
	return memory.Anchor{RecordID: id, TSMicros: a.GetTsMicros()}, nil
}
