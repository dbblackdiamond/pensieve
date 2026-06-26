//go:build integration

package eval_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/beliefd/supersession/eval"
	supersededllm "github.com/dbblackdiamond/pensieve/internal/beliefd/supersession/llm"
)

// TestLLMDeciderOnGoldenSet scores the LLM supersession decider against the gold set,
// using the same OpenAI-compatible config as the rest of dev mode. It is gated behind
// the integration tag AND a configured endpoint (PENSIEVE_EXTRACT_BASE_URL +
// PENSIEVE_EXTRACT_MODEL), so it is skipped in CI/local without a model — it is a
// measurement run for comparing models against the lexical baseline, not a hard gate.
// Point it at any OpenAI-compatible server (vLLM, Ray Serve, Ollama, OpenAI).
func TestLLMDeciderOnGoldenSet(t *testing.T) {
	baseURL := os.Getenv("PENSIEVE_EXTRACT_BASE_URL")
	model := os.Getenv("PENSIEVE_EXTRACT_MODEL")
	if baseURL == "" || model == "" {
		t.Skip("set PENSIEVE_EXTRACT_BASE_URL and PENSIEVE_EXTRACT_MODEL to score the LLM decider")
	}
	decider, err := supersededllm.New(supersededllm.Config{
		BaseURL: baseURL,
		Model:   model,
		APIKey:  os.Getenv("PENSIEVE_EXTRACT_API_KEY"),
		Timeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("build llm decider: %v", err)
	}
	cases, err := eval.Golden()
	if err != nil {
		t.Fatalf("golden: %v", err)
	}
	m, misses, err := eval.Evaluate(context.Background(), decider, cases)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	t.Logf("llm decider (%s): %s", decider.Model(), m)
	for _, mm := range misses {
		t.Logf("  mismatch %q: predicted=%d expected=%d", mm.Case.Name, mm.Predicted, mm.Case.ExpectSuperseded)
	}
	// No hard floor: this run reports how the model compares to the lexical baseline.
}
