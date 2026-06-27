package llm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// fakeCompleter returns a canned response (or error) and records the prompts it saw.
type fakeCompleter struct {
	resp    string
	err     error
	gotUser string
}

func (f *fakeCompleter) Complete(_ context.Context, _, user string) (string, error) {
	f.gotUser = user
	return f.resp, f.err
}
func (f *fakeCompleter) Model() string { return "test-model" }

func newSum(f *fakeCompleter) *Summarizer {
	return &Summarizer{client: f, callTimeout: time.Second}
}

func recs(n int) []*memory.TimelineRecord {
	base := time.Date(2026, 6, 27, 9, 0, 0, 0, time.UTC)
	out := make([]*memory.TimelineRecord, n)
	for i := range out {
		out[i] = &memory.TimelineRecord{
			RecordID:       uuid.New(),
			TimestampStart: base.Add(time.Duration(i) * time.Minute),
			RecordType:     memory.RecordTypeRawTurn,
			Content:        "turn " + string(rune('a'+i)),
		}
	}
	return out
}

func TestSummarizeMapsPivotalIndices(t *testing.T) {
	in := consolidated.SummarizerInput{Records: recs(3)}
	f := &fakeCompleter{resp: `{"summary":"we decided X","topics":["x","y","x"],"pivotal_indices":[1,1,9,-1]}`}
	got, err := newSum(f).Summarize(context.Background(), in)
	if err != nil {
		t.Fatalf("summarize: %v", err)
	}
	if got.Text != "we decided X" {
		t.Fatalf("text = %q", got.Text)
	}
	// topics de-duped (x once) and trimmed.
	if len(got.Topics) != 2 || got.Topics[0] != "x" || got.Topics[1] != "y" {
		t.Fatalf("topics = %v, want [x y]", got.Topics)
	}
	// pivotal: index 1 mapped once; duplicate 1, out-of-range 9, and negative -1 all dropped.
	if len(got.Pivotal) != 1 || got.Pivotal[0].RecordID != in.Records[1].RecordID {
		t.Fatalf("pivotal = %v, want [records[1]]", got.Pivotal)
	}
	// The prompt numbered the records 0-based.
	if f.gotUser == "" {
		t.Fatal("prompt not rendered")
	}
}

func TestSummarizeEmptyEpisodeSkipsModel(t *testing.T) {
	f := &fakeCompleter{err: errors.New("should not be called")}
	got, err := newSum(f).Summarize(context.Background(), consolidated.SummarizerInput{})
	if err != nil {
		t.Fatalf("summarize empty: %v", err)
	}
	if got.Text == "" {
		t.Fatal("empty episode should still produce a placeholder summary")
	}
	if f.gotUser != "" {
		t.Fatal("model was called for an empty episode")
	}
}

func TestSummarizeModelErrorPropagates(t *testing.T) {
	f := &fakeCompleter{err: errors.New("model down")}
	if _, err := newSum(f).Summarize(context.Background(), consolidated.SummarizerInput{Records: recs(1)}); err == nil {
		t.Fatal("model error should propagate (so the daemon retries), got nil")
	}
}

func TestSummarizeBadJSONErrors(t *testing.T) {
	f := &fakeCompleter{resp: "not json at all"}
	if _, err := newSum(f).Summarize(context.Background(), consolidated.SummarizerInput{Records: recs(1)}); err == nil {
		t.Fatal("malformed JSON should error, got nil")
	}
}

func TestSummarizeEmptyNarrativeErrors(t *testing.T) {
	// Valid JSON but no narrative: a soft failure surfaced so the episode is retried, not
	// persisted with an empty summary.
	f := &fakeCompleter{resp: `{"summary":"  ","topics":[],"pivotal_indices":[]}`}
	if _, err := newSum(f).Summarize(context.Background(), consolidated.SummarizerInput{Records: recs(1)}); err == nil {
		t.Fatal("empty summary should error, got nil")
	}
}

func TestVersionIncludesModel(t *testing.T) {
	if v := newSum(&fakeCompleter{}).Version(); v != "llm-consolidate:test-model" {
		t.Fatalf("version = %q", v)
	}
}
