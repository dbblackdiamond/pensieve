package grpc

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	pb "github.com/dbblackdiamond/pensieve/internal/genproto/pensievev1"
	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

func TestMemoryServiceRoundTrip(t *testing.T) {
	ledger := memledger.New()
	ingest := ingestd.New(ingestd.Config{Ledger: ledger, Processing: memmeta.New(), Queue: memq.New()})
	svc := memoryapi.New(ingest, ledger)

	addr := freeAddr(t)
	s := New(addr, WithMemory(svc))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()

	conn := dial(t, addr)
	defer func() { _ = conn.Close() }()
	checkServing(t, healthpb.NewHealthClient(conn)) // wait until up
	client := pb.NewMemoryClient(conn)

	p, c := uuid.New(), uuid.New()
	resp, err := client.Ingest(ctx, &pb.IngestRequest{
		ParticipantId:  p.String(),
		ConversationId: c.String(),
		Role:           "user",
		Content:        "hello over grpc",
		IdempotencyKey: "k1",
	})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if resp.GetAnchor().GetRecordId() == "" {
		t.Fatal("ingest returned empty anchor")
	}

	// Duplicate ingest (same key, different content) returns the same anchor.
	dup, err := client.Ingest(ctx, &pb.IngestRequest{
		ParticipantId:  p.String(),
		ConversationId: c.String(),
		Content:        "hello again",
		IdempotencyKey: "k1",
	})
	if err != nil {
		t.Fatalf("dup ingest: %v", err)
	}
	if dup.GetAnchor().GetRecordId() != resp.GetAnchor().GetRecordId() ||
		dup.GetAnchor().GetTsMicros() != resp.GetAnchor().GetTsMicros() {
		t.Fatal("duplicate ingest returned a different anchor")
	}

	// Replay returns exactly the one (deduplicated) record.
	rep, err := client.Replay(ctx, &pb.ReplayRequest{ParticipantId: p.String(), ConversationId: c.String()})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(rep.GetRecords()) != 1 {
		t.Fatalf("replay returned %d records, want 1", len(rep.GetRecords()))
	}
	got := rep.GetRecords()[0]
	if got.GetContent() != "hello over grpc" || got.GetRecordType() != "raw_turn" {
		t.Fatalf("replayed record wrong: %+v", got)
	}
	if got.GetAnchor().GetRecordId() != resp.GetAnchor().GetRecordId() {
		t.Fatal("replayed record anchor mismatch")
	}

	// Invalid uuid -> InvalidArgument.
	_, err = client.Ingest(ctx, &pb.IngestRequest{ParticipantId: "not-a-uuid", ConversationId: c.String()})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for bad uuid, got %v", err)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not stop")
	}
}
