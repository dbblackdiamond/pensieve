// Package llm is the LLM-backed supersession.Decider — the dev drop-in behind the
// same port as supersession.Deterministic (design §12, §7.2). The lexical default
// supersedes whenever the object string differs; an LLM can tell a genuine CHANGE
// ("moved to Lyon" replaces "lives in Paris") from a compatible restatement or a
// finer-grained value, reducing false supersessions the §13/F7 functional allow-list
// alone cannot.
//
// It is consulted by beliefd ONLY for functional predicates, with the existing ACTIVE
// beliefs for the same (subject, predicate). A model/transport error is RETURNED (not
// swallowed): beliefd then leaves belief_status pending and retries on the next sweep,
// so a transient outage never silently promotes a possibly-duplicate belief.
package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/llmx"
)

// completer is the subset of llmx.Client the decider needs (tests inject a fake).
type completer interface {
	Complete(ctx context.Context, system, user string) (string, error)
	Model() string
}

// Config wires the LLM supersession decider.
type Config struct {
	BaseURL string
	Model   string
	APIKey  string
	Timeout time.Duration
	// MinConfidence is the threshold below which the model's supersession verdict is
	// treated as "no supersession" (conservative — keep both beliefs). Default 0.5.
	MinConfidence float64
}

// Decider implements supersession.Decider over an OpenAI-compatible model.
type Decider struct {
	client  completer
	minConf float64
}

// New builds an LLM supersession decider. It errors on static misconfiguration.
func New(cfg Config) (*Decider, error) {
	c, err := llmx.New(llmx.Config{BaseURL: cfg.BaseURL, Model: cfg.Model, APIKey: cfg.APIKey, Timeout: cfg.Timeout})
	if err != nil {
		return nil, err
	}
	mc := cfg.MinConfidence
	if mc <= 0 {
		mc = 0.5
	}
	return &Decider{client: c, minConf: mc}, nil
}

// Model returns the backing model id (for the eval harness's labeling).
func (d *Decider) Model() string { return d.client.Model() }

const systemPrompt = `You decide whether a NEW belief about a person REPLACES one of their EXISTING beliefs.
You are given the new belief (subject, predicate, object) and a numbered list of existing active beliefs
(same subject and predicate, 0-based). Replacement means the new value CONTRADICTS an existing one so the old
is no longer true (e.g. a new home city replaces the old one). A restatement of the SAME value, or a value
that can coexist, is NOT a replacement.
Return ONLY this JSON object, no prose, no code fences:
{"superseded_index": -1, "confidence": 0.0}
Use superseded_index = -1 when the new belief replaces none of them; otherwise the index of the one it replaces.`

type decisionJSON struct {
	SupersededIndex int     `json:"superseded_index"`
	Confidence      float64 `json:"confidence"`
}

// Superseded implements supersession.Decider.
func (d *Decider) Superseded(ctx context.Context, c enrichment.Claim, existing []belief.Assertion) (belief.Assertion, bool, error) {
	if len(existing) == 0 {
		return belief.Assertion{}, false, nil
	}
	out, err := d.client.Complete(ctx, systemPrompt, prompt(c, existing))
	if err != nil {
		return belief.Assertion{}, false, fmt.Errorf("llm supersession: %w", err)
	}
	var dec decisionJSON
	if err := json.Unmarshal([]byte(out), &dec); err != nil {
		return belief.Assertion{}, false, fmt.Errorf("llm supersession: bad JSON: %w", err)
	}
	if dec.SupersededIndex < 0 || dec.SupersededIndex >= len(existing) {
		return belief.Assertion{}, false, nil // none replaced (or hallucinated index)
	}
	if llmx.Clamp01(dec.Confidence) < d.minConf {
		return belief.Assertion{}, false, nil // below threshold — keep both (conservative)
	}
	return existing[dec.SupersededIndex], true, nil
}

func prompt(c enrichment.Claim, existing []belief.Assertion) string {
	var b strings.Builder
	fmt.Fprintf(&b, "NEW belief: subject=%q predicate=%q object=%q\n\n", c.Subject, c.Predicate, c.Object)
	b.WriteString("EXISTING active beliefs (index: object):\n")
	for i, a := range existing {
		fmt.Fprintf(&b, "%d: %s\n", i, a.Object)
	}
	return b.String()
}
