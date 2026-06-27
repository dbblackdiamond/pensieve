// Package llm is a consolidated.Summarizer backed by any endpoint that speaks the OpenAI
// Chat Completions API (vLLM, Ollama's /v1, LM Studio, OpenAI, any compatible gateway) — the
// dev/real-model counterpart of the deterministic extractive stub, behind the same
// consolidated.Summarizer port. Like the Phase-4 LLM detectors it speaks the OpenAI wire
// protocol over plain net/http (no vendor SDK), via the shared internal/llmx client, so the
// backing model is an operational choice, not a code change.
//
// Pivotal turns are returned by the model as INDICES into the episode's ordered messages and
// mapped here back to their timeline Anchors — the model never emits an Anchor. A hallucinated
// or out-of-range index is dropped, never fabricated. The Summarizer port returns an error, so
// a model failure leaves the episode unconsolidated (logged) and the next poll retries — the
// daemon's read-back makes a non-deterministic model safe for re-drives (spec §3.2/B4).
package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/llmx"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// completer is the subset of llmx.Client the summarizer needs (also lets tests inject a fake
// without an HTTP server).
type completer interface {
	Complete(ctx context.Context, system, user string) (string, error)
	Model() string
}

// Config wires the LLM summarizer.
type Config struct {
	BaseURL string
	Model   string
	APIKey  string
	Timeout time.Duration
	// MaxTokens caps the completion; a summary narrative needs more room than extraction.
	MaxTokens int
	// CallTimeout bounds a single Summarize request; defaults to Config.Timeout or 60s.
	CallTimeout time.Duration
}

const defaultMaxTokens = 1024

// Summarizer implements consolidated.Summarizer over an OpenAI-compatible model.
type Summarizer struct {
	client      completer
	callTimeout time.Duration
}

// New builds an LLM summarizer. It errors only on static misconfiguration (missing base URL /
// model), mirroring enrichd's llm extractor and causald's llm detector.
func New(cfg Config) (*Summarizer, error) {
	maxTokens := cfg.MaxTokens
	if maxTokens <= 0 {
		maxTokens = defaultMaxTokens
	}
	c, err := llmx.New(llmx.Config{BaseURL: cfg.BaseURL, Model: cfg.Model, APIKey: cfg.APIKey, Timeout: cfg.Timeout, MaxTokens: maxTokens})
	if err != nil {
		return nil, err
	}
	ct := cfg.CallTimeout
	if ct <= 0 {
		ct = cfg.Timeout
	}
	if ct <= 0 {
		ct = 60 * time.Second
	}
	return &Summarizer{client: c, callTimeout: ct}, nil
}

// Version implements consolidated.Summarizer — the model id.
func (s *Summarizer) Version() string { return "llm-consolidate:" + s.client.Model() }

const systemPrompt = `You are a memory-consolidation engine for an episodic memory system.
You are given an episode's ordered messages (0-based, oldest first) and optionally the previous summary.
Produce a faithful, concise consolidation of the episode:
- summary: a few sentences capturing what happened, what was decided, and any open threads. Do NOT invent facts.
- topics: up to 6 short salient topic keywords or phrases.
- pivotal_indices: the indices of the PIVOTAL messages only — decisions reached, corrections, goal completions, or explicit commitments. Use an empty array when none stand out.
Respond with ONLY this JSON object, no prose and no code fences:
{"summary":"","topics":[""],"pivotal_indices":[0]}`

type summaryJSON struct {
	Summary        string   `json:"summary"`
	Topics         []string `json:"topics"`
	PivotalIndices []int    `json:"pivotal_indices"`
}

// Summarize implements consolidated.Summarizer. An empty episode is summarized without a model
// call; otherwise the model's pivotal indices are mapped back to the input records' Anchors.
func (s *Summarizer) Summarize(ctx context.Context, in consolidated.SummarizerInput) (consolidated.Summary, error) {
	if len(in.Records) == 0 {
		return consolidated.Summary{Text: "Empty episode.", RetentionTier: consolidated.TierRecent}, nil
	}
	cctx, cancel := context.WithTimeout(ctx, s.callTimeout)
	defer cancel()

	out, err := s.client.Complete(cctx, systemPrompt, prompt(in))
	if err != nil {
		return consolidated.Summary{}, fmt.Errorf("llm summarizer: %w", err)
	}
	var parsed summaryJSON
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		return consolidated.Summary{}, fmt.Errorf("llm summarizer: model did not return valid JSON: %w", err)
	}

	text := strings.TrimSpace(parsed.Summary)
	if text == "" {
		// A model that returned valid JSON but no narrative is a soft failure: surface it so
		// the episode is retried rather than persisting an empty summary.
		return consolidated.Summary{}, fmt.Errorf("llm summarizer: empty summary returned")
	}

	var pivotal []memory.Anchor
	seen := make(map[int]bool, len(parsed.PivotalIndices))
	for _, idx := range parsed.PivotalIndices {
		if idx < 0 || idx >= len(in.Records) || seen[idx] {
			continue // hallucinated / duplicate index — drop
		}
		seen[idx] = true
		pivotal = append(pivotal, in.Records[idx].Anchor())
	}

	return consolidated.Summary{
		Text:          text,
		Topics:        cleanTopics(parsed.Topics),
		Pivotal:       pivotal,
		RetentionTier: consolidated.TierRecent, // the daemon recomputes the tier by age; this is a placeholder
	}, nil
}

// prompt renders the numbered episode messages plus the prior summary (if any) for the model.
func prompt(in consolidated.SummarizerInput) string {
	var b strings.Builder
	if in.Prior != nil {
		fmt.Fprintf(&b, "PREVIOUS summary (generation %d): %s\n\n", in.Prior.Generation, priorText(in))
	}
	if t := strings.TrimSpace(in.Episode.TopicSummary); t != "" {
		fmt.Fprintf(&b, "Episode topic hint: %s\n\n", t)
	}
	b.WriteString("EPISODE messages (index: text):\n")
	for i, rec := range in.Records {
		fmt.Fprintf(&b, "%d: %s\n", i, content(rec))
	}
	return b.String()
}

// priorText is a best-effort hint from the prior consolidation. The prior summary's narrative
// lives in the ledger (not the projection), so only its topics are cheaply available here; they
// give the model continuity without an extra ledger read.
func priorText(in consolidated.SummarizerInput) string {
	if in.Prior == nil || len(in.Prior.Topics) == 0 {
		return "(topics) none"
	}
	return "(topics) " + strings.Join(in.Prior.Topics, ", ")
}

func content(rec *memory.TimelineRecord) string {
	if strings.TrimSpace(rec.Summary) != "" {
		return rec.Summary
	}
	return rec.Content
}

// cleanTopics trims, drops blanks, de-dupes, and caps at 6 (defense against a sloppy model).
func cleanTopics(in []string) []string {
	var out []string
	seen := make(map[string]bool, len(in))
	for _, t := range in {
		t = strings.TrimSpace(t)
		if t == "" || seen[strings.ToLower(t)] {
			continue
		}
		seen[strings.ToLower(t)] = true
		out = append(out, t)
		if len(out) == 6 {
			break
		}
	}
	return out
}
