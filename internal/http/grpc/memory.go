package grpc

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/dbblackdiamond/pensieve/internal/genproto/pensievev1"
	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// internalError logs the full error server-side and returns a generic gRPC error,
// so implementation detail (driver errors, table names) never reaches the caller.
func internalError(op string, err error) error {
	logging.Logger().Error("memory rpc failed", "op", op, "error", err)
	return status.Errorf(codes.Internal, "%s failed", op)
}

// memoryHandler adapts the memoryapi.Service to the generated MemoryServer.
type memoryHandler struct {
	pb.UnimplementedMemoryServer
	svc *memoryapi.Service
}

func (h *memoryHandler) Ingest(ctx context.Context, req *pb.IngestRequest) (*pb.IngestResponse, error) {
	participant, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	conversation, err := parseUUID("conversation_id", req.GetConversationId())
	if err != nil {
		return nil, err
	}
	anchor, err := h.svc.Ingest(ctx, ingestd.Turn{
		ParticipantID:  participant,
		ConversationID: conversation,
		Role:           req.GetRole(),
		Content:        req.GetContent(),
		IdempotencyKey: req.GetIdempotencyKey(),
		Priority:       req.GetPriority(),
	})
	if err != nil {
		return nil, internalError("ingest", err)
	}
	return &pb.IngestResponse{Anchor: toPBAnchor(anchor)}, nil
}

func (h *memoryHandler) Replay(ctx context.Context, req *pb.ReplayRequest) (*pb.RecordsResponse, error) {
	participant, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	conversation, err := parseUUID("conversation_id", req.GetConversationId())
	if err != nil {
		return nil, err
	}
	recs, err := h.svc.Replay(ctx, participant, conversation, fromPBTime(req.GetFrom()), fromPBTime(req.GetTo()))
	if err != nil {
		return nil, internalError("replay", err)
	}
	return toRecordsResponse(recs), nil
}

func (h *memoryHandler) Window(ctx context.Context, req *pb.WindowRequest) (*pb.RecordsResponse, error) {
	participant, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	recs, err := h.svc.Window(ctx, participant, fromPBTime(req.GetFrom()), fromPBTime(req.GetTo()))
	if err != nil {
		return nil, internalError("window", err)
	}
	return toRecordsResponse(recs), nil
}

func (h *memoryHandler) Latest(ctx context.Context, req *pb.LatestRequest) (*pb.RecordsResponse, error) {
	participant, err := parseUUID("participant_id", req.GetParticipantId())
	if err != nil {
		return nil, err
	}
	recs, err := h.svc.Latest(ctx, participant, int(req.GetN()))
	if err != nil {
		return nil, internalError("latest", err)
	}
	return toRecordsResponse(recs), nil
}

func parseUUID(field, val string) (uuid.UUID, error) {
	id, err := uuid.Parse(val)
	if err != nil {
		return uuid.Nil, status.Errorf(codes.InvalidArgument, "%s: invalid uuid %q", field, val)
	}
	return id, nil
}

func fromPBTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}

func toPBAnchor(a memory.Anchor) *pb.Anchor {
	return &pb.Anchor{RecordId: a.RecordID.String(), TsMicros: a.TSMicros}
}

func toRecordsResponse(recs []*memory.TimelineRecord) *pb.RecordsResponse {
	out := &pb.RecordsResponse{Records: make([]*pb.Record, 0, len(recs))}
	for _, r := range recs {
		out.Records = append(out.Records, &pb.Record{
			Anchor:         toPBAnchor(r.Anchor()),
			ParticipantId:  r.ParticipantID.String(),
			ConversationId: r.ConversationID.String(),
			TurnId:         r.TurnID.String(),
			RecordType:     string(r.RecordType),
			Role:           r.Role,
			Content:        r.Content,
			Summary:        r.Summary,
			TimestampStart: timestamppb.New(r.TimestampStart),
		})
	}
	return out
}
