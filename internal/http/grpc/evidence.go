package grpc

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/dbblackdiamond/pensieve/internal/genproto/pensievev1"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
)

// reinforceWindowMicros is the dedup window for retrieval reinforcement (1h, matching the
// ingest idempotency window W — §7).
const reinforceWindowMicros = int64(60 * 60 * 1_000_000)

// Reinforcer is the write surface the Reinforcement service needs.
type Reinforcer interface {
	BumpReinforcement(ctx context.Context, anchors []memory.Anchor, signal string, atMicros, windowMicros int64) error
}

// reinforcementHandler adapts a meta.Store to the generated ReinforcementServer.
type reinforcementHandler struct {
	pb.UnimplementedReinforcementServer
	store Reinforcer
	now   func() int64
}

func (h *reinforcementHandler) Reinforce(ctx context.Context, req *pb.ReinforceRequest) (*pb.ReinforceResponse, error) {
	if req.GetSignal() == "" {
		return nil, status.Error(codes.InvalidArgument, "signal required")
	}
	anchors := make([]memory.Anchor, 0, len(req.GetAnchors()))
	for _, a := range req.GetAnchors() {
		anchor, err := fromPBAnchor(a)
		if err != nil {
			return nil, err
		}
		anchors = append(anchors, anchor)
	}
	at := req.GetAtMicros()
	if at == 0 {
		at = h.now()
	}
	if err := h.store.BumpReinforcement(ctx, anchors, req.GetSignal(), at, reinforceWindowMicros); err != nil {
		return nil, internalError("reinforce", err)
	}
	return &pb.ReinforceResponse{}, nil
}

// toPBEvidenceList maps normalized evidence to the wire shape.
func toPBEvidenceList(evs []retrieval.Evidence) []*pb.Evidence {
	out := make([]*pb.Evidence, 0, len(evs))
	for i := range evs {
		out = append(out, toPBEvidence(evs[i]))
	}
	return out
}

// toPBEvidence maps one Evidence, projecting each typed FieldState onto a (value, absence)
// pair so the four-state distinction survives on the wire (§8).
func toPBEvidence(ev retrieval.Evidence) *pb.Evidence {
	pe := &pb.Evidence{
		Anchor:                toPBAnchor(ev.Anchor),
		Source:                ev.Source,
		RecordType:            string(ev.RecordType),
		Snippet:               ev.Snippet,
		SemanticScoreAbsence:  toPBAbsence(ev.SemanticScore.Kind),
		EpisodeIdAbsence:      toPBAbsence(ev.EpisodeID.Kind),
		CausalRoleAbsence:     toPBAbsence(ev.CausalRole.Kind),
		BeliefStatusAbsence:   toPBAbsence(ev.BeliefStatus.Kind),
		GraphRelationsAbsence: toPBAbsence(ev.GraphRelations.Kind),
		ResolveKind:           ev.ResolveKind.String(),
		Freshness:             toPBFreshness(ev.Freshness),
	}
	if ev.SemanticScore.Kind == memory.FieldPresent {
		pe.SemanticScore = ev.SemanticScore.Value
	}
	if ev.EpisodeID.Kind == memory.FieldPresent {
		pe.EpisodeId = ev.EpisodeID.Value.String()
	}
	if ev.CausalRole.Kind == memory.FieldPresent {
		pe.CausalRole = ev.CausalRole.Value
	}
	if ev.BeliefStatus.Kind == memory.FieldPresent {
		pe.BeliefStatus = ev.BeliefStatus.Value
	}
	if ev.GraphRelations.Kind == memory.FieldPresent {
		pe.GraphRelations = ev.GraphRelations.Value
	}
	return pe
}

func toPBAbsence(k memory.FieldKind) pb.FieldAbsence {
	switch k {
	case memory.FieldPresent:
		return pb.FieldAbsence_FIELD_PRESENT
	case memory.FieldAbsentNotApplicable:
		return pb.FieldAbsence_FIELD_ABSENT_NOT_APPLICABLE
	case memory.FieldAbsentPending:
		return pb.FieldAbsence_FIELD_ABSENT_PENDING
	case memory.FieldAbsentTombstoned:
		return pb.FieldAbsence_FIELD_ABSENT_TOMBSTONED
	default:
		return pb.FieldAbsence_FIELD_ABSENT_NOT_APPLICABLE
	}
}

func toPBFreshness(f retrieval.ProjectionFreshness) *pb.ProjectionFreshness {
	return &pb.ProjectionFreshness{
		Vector:        string(f.Vector),
		Episode:       string(f.Episode),
		Extraction:    string(f.Extraction),
		GraphSync:     string(f.GraphSync),
		Causal:        string(f.Causal),
		Belief:        string(f.Belief),
		Consolidation: string(f.Consolidation),
		LagMicros:     f.LagMicros,
	}
}
