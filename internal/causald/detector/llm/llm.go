// Package llm is the LLM-backed causal-link detector — the dev/cold-path drop-in
// behind the same causald.Detector port as the rules detector (design §11.4: an LLM
// detector for longer-range inference the lexical rules miss). It inspects a later
// record against a numbered backward window and asks an OpenAI-compatible model which
// earlier record (if any) it refers to / continues / depends on, with a link type and
// confidence.
//
// The Detector port is synchronous and error-free by contract (causal detection is
// best-effort: a miss is harmless — the cold-path Revisit re-examines later). So a
// model error or a malformed response yields NO links (logged), never a panic or a
// fabricated edge. Detection stays conservative: the model is told to return an empty
// list unless an explicit dependency is present, mirroring the rules detector's
// false-positives-rare stance (§21.3).
package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/llmx"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// completer is the subset of llmx.Client the detector needs (also lets tests inject a
// fake without an HTTP server).
type completer interface {
	Complete(ctx context.Context, system, user string) (string, error)
	Model() string
}

// Config wires the LLM causal detector.
type Config struct {
	BaseURL string
	Model   string
	APIKey  string
	Timeout time.Duration
	// CallTimeout bounds a single Detect call's model request (Detect has no ctx);
	// defaults to Config.Timeout or 30s.
	CallTimeout time.Duration
}

// Detector implements causald.Detector over an OpenAI-compatible model.
type Detector struct {
	client      completer
	callTimeout time.Duration
}

// New builds an LLM causal detector. It errors only on static misconfiguration
// (missing base URL / model), mirroring enrichd's llm extractor.
func New(cfg Config) (*Detector, error) {
	c, err := llmx.New(llmx.Config{BaseURL: cfg.BaseURL, Model: cfg.Model, APIKey: cfg.APIKey, Timeout: cfg.Timeout})
	if err != nil {
		return nil, err
	}
	ct := cfg.CallTimeout
	if ct <= 0 {
		ct = cfg.Timeout
	}
	if ct <= 0 {
		ct = 30 * time.Second
	}
	return &Detector{client: c, callTimeout: ct}, nil
}

// Version implements causald.Detector — the model id, part of the deterministic
// causal_link_id (so switching detector/model forks new link ids).
func (d *Detector) Version() string { return "llm-causal:" + d.client.Model() }

const systemPrompt = `You detect causal/reference links from a LATER message to an EARLIER one in a conversation.
You are given the later message and a numbered list of earlier messages (0-based, oldest first).
Identify ONLY explicit dependencies — a back-reference ("as I said earlier"), a continuation of a prior thread,
a consequence/decision following from earlier discussion, or a claim supported by an earlier statement.
Do NOT invent links; when nothing explicitly connects them, return an empty list.
Each link names the target's index, a link_type from exactly {back_reference, continuation, consequence, support},
a confidence in [0,1], and a short evidence phrase quoted from the LATER message.
Respond with ONLY this JSON object, no prose, no code fences:
{"links":[{"target_index":0,"link_type":"back_reference","confidence":0.0,"evidence":""}]}
Use an empty array when there is no explicit link.`

type linksJSON struct {
	Links []struct {
		TargetIndex int     `json:"target_index"`
		LinkType    string  `json:"link_type"`
		Confidence  float64 `json:"confidence"`
		Evidence    string  `json:"evidence"`
	} `json:"links"`
}

// Detect implements causald.Detector. On any error it logs and returns nil (no links).
func (d *Detector) Detect(rec *memory.TimelineRecord, window []*memory.TimelineRecord) []causal.Detection {
	if rec.RecordType != memory.RecordTypeRawTurn {
		return nil
	}
	earlier := rawTurns(window)
	if len(earlier) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), d.callTimeout)
	defer cancel()

	out, err := d.client.Complete(ctx, systemPrompt, prompt(rec, earlier))
	if err != nil {
		logging.Logger().Warn("llm causal detect failed", "record", rec.RecordID, "error", err)
		return nil
	}
	var parsed linksJSON
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		logging.Logger().Warn("llm causal detect: bad JSON", "record", rec.RecordID, "error", err)
		return nil
	}
	var dets []causal.Detection
	for _, l := range parsed.Links {
		if l.TargetIndex < 0 || l.TargetIndex >= len(earlier) {
			continue // hallucinated index — drop
		}
		lt, ok := linkType(l.LinkType)
		if !ok {
			continue
		}
		dets = append(dets, causal.Detection{
			Target:     earlier[l.TargetIndex],
			LinkType:   lt,
			Confidence: llmx.Clamp01(l.Confidence),
			Evidence:   strings.TrimSpace(l.Evidence),
		})
	}
	return dets
}

// prompt renders the later message + the numbered earlier window for the model.
func prompt(rec *memory.TimelineRecord, earlier []*memory.TimelineRecord) string {
	var b strings.Builder
	b.WriteString("LATER message:\n")
	b.WriteString(content(rec))
	b.WriteString("\n\nEARLIER messages (index: text):\n")
	for i, e := range earlier {
		fmt.Fprintf(&b, "%d: %s\n", i, content(e))
	}
	return b.String()
}

func content(rec *memory.TimelineRecord) string {
	if strings.TrimSpace(rec.Summary) != "" {
		return rec.Summary
	}
	return rec.Content
}

// rawTurns returns the raw-turn records of the window, oldest first (the indices the
// model is asked to reference).
func rawTurns(window []*memory.TimelineRecord) []*memory.TimelineRecord {
	out := make([]*memory.TimelineRecord, 0, len(window))
	for _, r := range window {
		if r.RecordType == memory.RecordTypeRawTurn {
			out = append(out, r)
		}
	}
	return out
}

// linkType maps a model string to a causal.LinkType, rejecting anything outside the
// conservative MVP set (the model is constrained to these in the prompt).
func linkType(s string) (causal.LinkType, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "back_reference":
		return causal.LinkBackReference, true
	case "continuation":
		return causal.LinkContinuation, true
	case "consequence":
		return causal.LinkConsequence, true
	case "support":
		return causal.LinkSupport, true
	default:
		return "", false
	}
}
