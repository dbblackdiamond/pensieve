package eval_test

import (
	"context"
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/beliefd/supersession"
	"github.com/dbblackdiamond/pensieve/internal/beliefd/supersession/eval"
)

// TestDeterministicMeetsBaseline is the P4-13 gate: the harness runs and the default
// lexical decider clears a documented floor on the gold set. The lexical rule
// supersedes whenever the object differs, so it catches every genuine change (high
// recall) but over-supersedes on compatible-but-differently-spelled values (lower
// precision) — the headroom the LLM decider is expected to close.
func TestDeterministicMeetsBaseline(t *testing.T) {
	cases, err := eval.Golden()
	if err != nil {
		t.Fatalf("golden: %v", err)
	}
	if len(cases) == 0 {
		t.Fatal("golden set is empty")
	}

	m, misses, err := eval.Evaluate(context.Background(), supersession.Deterministic{}, cases)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	t.Logf("deterministic decider: %s", m)
	for _, mm := range misses {
		t.Logf("  mismatch %q: predicted=%d expected=%d", mm.Case.Name, mm.Predicted, mm.Case.ExpectSuperseded)
	}

	// Floors (the gate). The lexical rule should recall every genuine change and keep a
	// reasonable precision/F1; if these regress, the default decider or the gold set
	// changed in a way that needs review.
	if got := m.Recall(); got < 1.0 {
		t.Errorf("recall = %.3f, want 1.0 (lexical rule must catch every object-change)", got)
	}
	if got := m.Precision(); got < 0.6 {
		t.Errorf("precision = %.3f, want >= 0.6", got)
	}
	if got := m.F1(); got < 0.7 {
		t.Errorf("f1 = %.3f, want >= 0.7", got)
	}
}
