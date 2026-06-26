package llm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

type fakeCompleter struct {
	resp string
	err  error
	seen string // the last user prompt, for assertions
}

func (f *fakeCompleter) Model() string { return "fake-model" }
func (f *fakeCompleter) Complete(ctx context.Context, system, user string) (string, error) {
	f.seen = user
	return f.resp, f.err
}

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

func rawTurn(minute int, content string) *memory.TimelineRecord {
	return &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: base.Add(time.Duration(minute) * time.Minute),
		ParticipantID:  uuid.New(),
		RecordType:     memory.RecordTypeRawTurn,
		Content:        content,
	}
}

func newDetector(f *fakeCompleter) *Detector {
	return &Detector{client: f, callTimeout: time.Second}
}

func TestDetectMapsTargetIndexToWindowRecord(t *testing.T) {
	earlier0 := rawTurn(0, "We should use TimescaleDB as the backbone.")
	earlier1 := rawTurn(1, "Let's also pick a vector store.")
	later := rawTurn(2, "As I said earlier, TimescaleDB is the right call.")
	f := &fakeCompleter{resp: `{"links":[{"target_index":0,"link_type":"back_reference","confidence":0.9,"evidence":"as I said earlier"}]}`}

	dets := newDetector(f).Detect(later, []*memory.TimelineRecord{earlier0, earlier1})
	if len(dets) != 1 {
		t.Fatalf("got %d detections, want 1: %+v", len(dets), dets)
	}
	if dets[0].Target != earlier0 {
		t.Fatalf("target = %v, want earlier0", dets[0].Target.RecordID)
	}
	if dets[0].LinkType != causal.LinkBackReference {
		t.Fatalf("link type = %q, want back_reference", dets[0].LinkType)
	}
	if dets[0].Confidence != 0.9 {
		t.Fatalf("confidence = %v, want 0.9", dets[0].Confidence)
	}
}

func TestDetectDropsHallucinatedIndexAndUnknownType(t *testing.T) {
	e0 := rawTurn(0, "first")
	later := rawTurn(1, "second")
	// index 5 is out of range; the second link has an unknown type.
	f := &fakeCompleter{resp: `{"links":[
		{"target_index":5,"link_type":"back_reference","confidence":0.9,"evidence":"x"},
		{"target_index":0,"link_type":"telepathy","confidence":0.9,"evidence":"y"}]}`}

	dets := newDetector(f).Detect(later, []*memory.TimelineRecord{e0})
	if len(dets) != 0 {
		t.Fatalf("got %d detections, want 0 (both dropped): %+v", len(dets), dets)
	}
}

func TestDetectEmptyLinksWhenNoSignal(t *testing.T) {
	e0 := rawTurn(0, "first")
	later := rawTurn(1, "unrelated")
	f := &fakeCompleter{resp: `{"links":[]}`}
	if dets := newDetector(f).Detect(later, []*memory.TimelineRecord{e0}); len(dets) != 0 {
		t.Fatalf("got %d detections, want 0", len(dets))
	}
}

func TestDetectSwallowsModelError(t *testing.T) {
	e0 := rawTurn(0, "first")
	later := rawTurn(1, "second")
	f := &fakeCompleter{err: errors.New("model down")}
	if dets := newDetector(f).Detect(later, []*memory.TimelineRecord{e0}); dets != nil {
		t.Fatalf("model error must yield nil detections, got %+v", dets)
	}
}

func TestDetectSwallowsBadJSON(t *testing.T) {
	e0 := rawTurn(0, "first")
	later := rawTurn(1, "second")
	f := &fakeCompleter{resp: "not json at all"}
	if dets := newDetector(f).Detect(later, []*memory.TimelineRecord{e0}); dets != nil {
		t.Fatalf("bad JSON must yield nil detections, got %+v", dets)
	}
}

func TestDetectSkipsNonRawTurnSource(t *testing.T) {
	e0 := rawTurn(0, "first")
	synthetic := &memory.TimelineRecord{RecordID: uuid.New(), RecordType: memory.RecordTypeEpisodeStart}
	f := &fakeCompleter{resp: `{"links":[{"target_index":0,"link_type":"back_reference","confidence":1,"evidence":"x"}]}`}
	if dets := newDetector(f).Detect(synthetic, []*memory.TimelineRecord{e0}); dets != nil {
		t.Fatalf("synthetic source must yield nil, got %+v", dets)
	}
	if f.seen != "" {
		t.Fatal("detector must not call the model for a synthetic source")
	}
}
