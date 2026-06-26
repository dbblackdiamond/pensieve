package llm

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
)

type fakeCompleter struct {
	resp string
	err  error
}

func (f *fakeCompleter) Model() string { return "fake-model" }
func (f *fakeCompleter) Complete(ctx context.Context, system, user string) (string, error) {
	return f.resp, f.err
}

func decider(f *fakeCompleter, minConf float64) *Decider {
	if minConf <= 0 {
		minConf = 0.5
	}
	return &Decider{client: f, minConf: minConf}
}

func assertion(object string) belief.Assertion {
	return belief.Assertion{ClaimID: uuid.New(), Subject: "user", Predicate: "lives_in", Object: object, Status: belief.StatusActive}
}

func TestSupersedesReturnsIndexedAssertion(t *testing.T) {
	existing := []belief.Assertion{assertion("Paris")}
	f := &fakeCompleter{resp: `{"superseded_index": 0, "confidence": 0.9}`}
	old, ok, err := decider(f, 0.5).Superseded(context.Background(),
		enrichment.Claim{Subject: "user", Predicate: "lives_in", Object: "Lyon"}, existing)
	if err != nil {
		t.Fatalf("superseded: %v", err)
	}
	if !ok || old.Object != "Paris" {
		t.Fatalf("got ok=%v old=%+v, want supersede Paris", ok, old)
	}
}

func TestNoSupersessionWhenIndexNegative(t *testing.T) {
	existing := []belief.Assertion{assertion("Paris")}
	f := &fakeCompleter{resp: `{"superseded_index": -1, "confidence": 0.9}`}
	_, ok, err := decider(f, 0.5).Superseded(context.Background(),
		enrichment.Claim{Subject: "user", Predicate: "lives_in", Object: "Paris"}, existing)
	if err != nil || ok {
		t.Fatalf("got ok=%v err=%v, want no supersession", ok, err)
	}
}

func TestBelowThresholdKeepsBoth(t *testing.T) {
	existing := []belief.Assertion{assertion("Paris")}
	f := &fakeCompleter{resp: `{"superseded_index": 0, "confidence": 0.30}`}
	_, ok, err := decider(f, 0.5).Superseded(context.Background(),
		enrichment.Claim{Subject: "user", Predicate: "lives_in", Object: "Lyon"}, existing)
	if err != nil || ok {
		t.Fatalf("got ok=%v err=%v, want no supersession below threshold", ok, err)
	}
}

func TestHallucinatedIndexIsNoSupersession(t *testing.T) {
	existing := []belief.Assertion{assertion("Paris")}
	f := &fakeCompleter{resp: `{"superseded_index": 7, "confidence": 0.99}`}
	_, ok, err := decider(f, 0.5).Superseded(context.Background(),
		enrichment.Claim{Subject: "user", Predicate: "lives_in", Object: "Lyon"}, existing)
	if err != nil || ok {
		t.Fatalf("got ok=%v err=%v, want no supersession on bad index", ok, err)
	}
}

func TestEmptyExistingShortCircuits(t *testing.T) {
	f := &fakeCompleter{err: errors.New("should not be called")}
	_, ok, err := decider(f, 0.5).Superseded(context.Background(),
		enrichment.Claim{Subject: "user", Predicate: "lives_in", Object: "Lyon"}, nil)
	if err != nil || ok {
		t.Fatalf("empty existing must short-circuit to no supersession, got ok=%v err=%v", ok, err)
	}
}

func TestModelErrorIsReturned(t *testing.T) {
	existing := []belief.Assertion{assertion("Paris")}
	f := &fakeCompleter{err: errors.New("model down")}
	_, ok, err := decider(f, 0.5).Superseded(context.Background(),
		enrichment.Claim{Subject: "user", Predicate: "lives_in", Object: "Lyon"}, existing)
	if err == nil {
		t.Fatal("model error must be returned, not swallowed")
	}
	if ok {
		t.Fatal("must not report supersession on error")
	}
}
