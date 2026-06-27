package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	tlmem "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
)

// TestRetrievalRESTSurface proves the §17.7 strategies + the reinforcement write API are
// callable over REST and return normalized evidence with typed four-state field absence.
func TestRetrievalRESTSurface(t *testing.T) {
	ctx := context.Background()
	ledger := tlmem.New()
	procs := metamem.New()
	pid := uuid.New()
	conv := uuid.New()

	var anchors []memory.Anchor
	for i, c := range []string{"alpha", "beta"} {
		a, err := ledger.Append(ctx, &memory.TimelineRecord{
			RecordID: uuid.New(), TimestampStart: time.Date(2026, 6, 26, 9, i, 0, 0, time.UTC),
			ParticipantID: pid, ConversationID: conv, RecordType: memory.RecordTypeRawTurn, Content: c,
		})
		if err != nil {
			t.Fatalf("append: %v", err)
		}
		_ = procs.InitProcessing(ctx, a, meta.PriorityNormal)
		anchors = append(anchors, a)
	}

	ret := retrieval.New(retrieval.Config{Timeline: ledger, Proc: procs})
	srv := New(":0", WithRetrieval(ret), WithReinforcement(procs, nil))
	ts := httptest.NewServer(srv.srv.Handler)
	defer ts.Close()

	// timeline_window returns normalized evidence with typed absence.
	body := map[string]any{"participant_id": pid.String(), "limit": 10}
	var page pageJSON
	postJSON(t, ts.URL+"/v1/retrieve/timeline_window", body, &page)
	if len(page.Evidence) != 2 {
		t.Fatalf("timeline_window evidence = %d, want 2", len(page.Evidence))
	}
	ev := page.Evidence[0]
	if ev.CausalRoleAbsence != "absent-not-applicable" || ev.SemanticScoreAbsence != "absent-not-applicable" {
		t.Fatalf("typed absence not on the wire: %+v", ev)
	}
	if ev.ResolveKind != "found" {
		t.Fatalf("resolve_kind = %q, want found", ev.ResolveKind)
	}

	// reinforcement bumps the count.
	rbody := map[string]any{
		"anchors": []map[string]any{{"record_id": anchors[0].RecordID.String(), "ts_micros": anchors[0].TSMicros}},
		"signal":  "cited_in_answer", "at_micros": int64(1),
	}
	postJSON(t, ts.URL+"/v1/reinforcement", rbody, &map[string]string{})
	got, _ := procs.GetProcessingState(ctx, []memory.Anchor{anchors[0]})
	if got[anchors[0]].ReinforcementCount != 1 {
		t.Fatalf("reinforcement count = %d, want 1", got[anchors[0]].ReinforcementCount)
	}

	// A malformed cursor is a 400 (not a 500).
	resp := postRaw(t, ts.URL+"/v1/retrieve/timeline_window", map[string]any{"participant_id": pid.String(), "cursor": "!!!"})
	if resp != http.StatusBadRequest {
		t.Fatalf("bad cursor status = %d, want 400", resp)
	}
}

// fakeCausal returns one link (seed -> target) for any seed, so the REST handler's seed
// plumbing is exercised end-to-end.
type fakeCausal struct{ target memory.Anchor }

func (f fakeCausal) Chain(_ context.Context, seed memory.Anchor, _ causal.ChainOptions) ([]causal.Link, error) {
	return []causal.Link{{Source: seed, Target: f.target, LinkType: causal.LinkBackReference}}, nil
}

// TestRetrievalRESTCausalSeed is the regression for the REST/proto field-name mismatch: the
// causal_chain_replay body field is "seed" (matching the proto), not "anchor". A request with
// "seed" + max_depth must reach the chain; missing max_depth or missing seed is a 400.
func TestRetrievalRESTCausalSeed(t *testing.T) {
	ctx := context.Background()
	ledger := tlmem.New()
	procs := metamem.New()
	pid := uuid.New()
	conv := uuid.New()

	mk := func(min int, content string) memory.Anchor {
		a, err := ledger.Append(ctx, &memory.TimelineRecord{
			RecordID: uuid.New(), TimestampStart: time.Date(2026, 6, 27, 9, min, 0, 0, time.UTC),
			ParticipantID: pid, ConversationID: conv, RecordType: memory.RecordTypeRawTurn, Content: content,
		})
		if err != nil {
			t.Fatalf("append: %v", err)
		}
		_ = procs.InitProcessing(ctx, a, meta.PriorityNormal)
		return a
	}
	earlier := mk(0, "earlier")
	seed := mk(1, "later refers back")

	ret := retrieval.New(retrieval.Config{Timeline: ledger, Proc: procs, Causal: fakeCausal{target: earlier}})
	srv := New(":0", WithRetrieval(ret))
	ts := httptest.NewServer(srv.srv.Handler)
	defer ts.Close()

	// "seed" + max_depth → reaches the chain, returns both endpoints.
	var page pageJSON
	postJSON(t, ts.URL+"/v1/retrieve/causal_chain_replay",
		map[string]any{"seed": map[string]any{"record_id": seed.RecordID.String(), "ts_micros": seed.TSMicros}, "max_depth": 5, "limit": 50},
		&page)
	if len(page.Evidence) != 2 {
		t.Fatalf("causal_chain_replay via 'seed' returned %d evidence, want 2 (seed + target)", len(page.Evidence))
	}

	// Missing max_depth → 400 (bounded contract), NOT a 200-empty.
	if code := postRaw(t, ts.URL+"/v1/retrieve/causal_chain_replay",
		map[string]any{"seed": map[string]any{"record_id": seed.RecordID.String(), "ts_micros": seed.TSMicros}}); code != http.StatusBadRequest {
		t.Fatalf("missing max_depth status = %d, want 400", code)
	}
	// Missing seed → 400.
	if code := postRaw(t, ts.URL+"/v1/retrieve/causal_chain_replay", map[string]any{"max_depth": 5}); code != http.StatusBadRequest {
		t.Fatalf("missing seed status = %d, want 400", code)
	}
}

func postJSON(t *testing.T, url string, body, out any) {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("post %s status = %d", url, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
}

func postRaw(t *testing.T, url string, body any) int {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}
