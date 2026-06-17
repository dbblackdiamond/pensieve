// Package memoryapi is the inbound application service for Pensieve's Phase-1
// surface: it composes ingest (ingestd) and timeline reads (timeline.Store) behind
// one façade that the gRPC and REST driving adapters both call, in domain terms.
package memoryapi

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/timeline"
)

// MaxLatestN bounds the Latest page size so a hostile or buggy caller cannot
// request an unbounded scan.
const MaxLatestN = 1000

// Service is the Phase-1 application service.
//
// RangeAround is intentionally NOT surfaced here in Phase 1: the timeline.Store
// port provides it, but the Phase-1 exit criterion is ingest + replay/window/
// latest. It is wired into the API alongside the retrieval primitives in Phase 5.
type Service struct {
	ingest *ingestd.Client
	tl     timeline.Store
}

// New builds a Service from the ingest core and the ledger.
func New(ingest *ingestd.Client, tl timeline.Store) *Service {
	return &Service{ingest: ingest, tl: tl}
}

// Ingest appends a raw turn and enrolls it for enrichment.
func (s *Service) Ingest(ctx context.Context, turn ingestd.Turn) (memory.Anchor, error) {
	return s.ingest.Ingest(ctx, turn)
}

// Replay returns the ordered records of a conversation, participant-scoped.
func (s *Service) Replay(ctx context.Context, participantID, conversationID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error) {
	return s.tl.Replay(ctx, participantID, conversationID, from, to)
}

// Window returns a participant's records within [from, to).
func (s *Service) Window(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error) {
	return s.tl.Window(ctx, participantID, from, to)
}

// Latest returns a participant's most recent n records, newest first. n is capped
// at MaxLatestN.
func (s *Service) Latest(ctx context.Context, participantID uuid.UUID, n int) ([]*memory.TimelineRecord, error) {
	if n > MaxLatestN {
		n = MaxLatestN
	}
	return s.tl.Latest(ctx, participantID, n)
}
