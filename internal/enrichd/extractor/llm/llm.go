// Package llm is an enrichment.Extractor backed by any endpoint that speaks the
// OpenAI Chat Completions API — vLLM, Ollama (its /v1 OpenAI-compat surface),
// LM Studio, OpenAI itself, or any compatible gateway. It is the real-model
// counterpart of the deterministic stub extractor, the structured-extraction
// analog of embedd's openai embedder: a driven adapter behind the
// enrichment.Extractor port, so the daemon never knows which extractor it has.
//
// It is deliberately NOT tied to any vendor SDK — it speaks the
// OpenAI wire protocol over plain net/http (no third-party dependency), so the
// backing model is an operational choice (a local Ollama, a self-hosted vLLM, a
// hosted API) rather than a code change. Structured output is requested via JSON
// mode (response_format: json_object) and pinned by an explicit schema in the
// prompt, which the widely-deployed OpenAI-compatible servers all honor.
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Config wires the OpenAI-compatible extractor.
type Config struct {
	// BaseURL is the API root, e.g. http://localhost:11434/v1 (Ollama) or a vLLM
	// server's /v1. The Chat Completions path is appended to it.
	BaseURL string
	// Model is the model name to request (e.g. "llama3.1", "qwen2.5:7b"). It is
	// also the Extractor Version() — a model change forks new enrichment jobs.
	Model string
	// APIKey is an optional bearer token (OpenAI needs one; vLLM/Ollama usually do
	// not). Sent as `Authorization: Bearer <key>` when non-empty.
	APIKey string
	// Timeout bounds a single extraction request; defaults to 60s.
	Timeout time.Duration
	// MaxTokens caps the completion length; defaults to 1024.
	MaxTokens int
	// HTTPClient overrides the default client (tests inject an httptest client).
	HTTPClient *http.Client
}

// Extractor calls an OpenAI-compatible Chat Completions endpoint to extract
// entities/claims/relations. model is fixed at New, so Version() is stable and
// concurrency-safe.
type Extractor struct {
	client    *http.Client
	url       string
	model     string
	apiKey    string
	maxTokens int
}

// New builds an Extractor. It errors if BaseURL or Model is empty.
func New(cfg Config) (*Extractor, error) {
	if cfg.BaseURL == "" {
		return nil, fmt.Errorf("llm extractor: BaseURL is required")
	}
	if cfg.Model == "" {
		return nil, fmt.Errorf("llm extractor: Model is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	maxTokens := cfg.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 1024
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	return &Extractor{
		client:    client,
		url:       strings.TrimRight(cfg.BaseURL, "/") + "/chat/completions",
		model:     cfg.Model,
		apiKey:    cfg.APIKey,
		maxTokens: maxTokens,
	}, nil
}

// Version implements enrichment.Extractor — the model id, readable without a call.
func (e *Extractor) Version() string { return e.model }

const systemPrompt = `You are a precise information-extraction engine for an episodic memory system.
From the user's message, extract:
- entities: notable named things (people, organizations, products, technologies, places).
- claims: first-person or factual statements as subject/predicate/object triples (e.g. "user"/"prefers"/"dark roast").
- relations: relationships between two entities as subject_entity/relation_type/object_entity.
Assign each item a confidence in [0,1]. Omit anything you are not reasonably confident about.
Respond with ONLY a JSON object, no prose and no code fences, exactly matching:
{"entities":[{"name":"","entity_type":"","confidence":0.0}],
 "claims":[{"subject":"","predicate":"","object":"","confidence":0.0}],
 "relations":[{"subject_entity":"","relation_type":"","object_entity":"","confidence":0.0}]}
Use empty arrays when a category has nothing.`

// chat-completions request/response shapes (only the fields we use).
type chatRequest struct {
	Model          string        `json:"model"`
	Messages       []chatMessage `json:"messages"`
	Temperature    float64       `json:"temperature"`
	MaxTokens      int           `json:"max_tokens"`
	ResponseFormat *respFormat   `json:"response_format,omitempty"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type respFormat struct {
	Type string `json:"type"`
}

type chatResponse struct {
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// extractionJSON mirrors the schema the model is asked to emit.
type extractionJSON struct {
	Entities []struct {
		Name       string  `json:"name"`
		EntityType string  `json:"entity_type"`
		Confidence float64 `json:"confidence"`
	} `json:"entities"`
	Claims []struct {
		Subject    string  `json:"subject"`
		Predicate  string  `json:"predicate"`
		Object     string  `json:"object"`
		Confidence float64 `json:"confidence"`
	} `json:"claims"`
	Relations []relationJSON `json:"relations"`
}

// relationJSON tolerates the several key spellings models use for a relation
// triple — models don't reliably follow the prompt's subject_entity/relation_type/
// object_entity schema, so we accept the common synonyms and coalesce them.
type relationJSON struct {
	// subject side
	SubjectEntity string `json:"subject_entity"`
	Subject       string `json:"subject"`
	From          string `json:"from"`
	Source        string `json:"source"`
	// relation/type side
	RelationType string `json:"relation_type"`
	Relation     string `json:"relation"`
	Type         string `json:"type"`
	Predicate    string `json:"predicate"`
	// object side
	ObjectEntity string `json:"object_entity"`
	Object       string `json:"object"`
	To           string `json:"to"`
	Target       string `json:"target"`

	Confidence float64 `json:"confidence"`
}

// coalesce returns the subject, relation, and object, picking the first non-empty
// alias for each. relation may be empty (a model that gives only subject+object).
func (r relationJSON) coalesce() (subject, relation, object string) {
	return firstNonEmpty(r.SubjectEntity, r.Subject, r.From, r.Source),
		firstNonEmpty(r.RelationType, r.Relation, r.Type, r.Predicate),
		firstNonEmpty(r.ObjectEntity, r.Object, r.To, r.Target)
}

// Extract implements enrichment.Extractor.
func (e *Extractor) Extract(ctx context.Context, rec *memory.TimelineRecord) (enrichment.Extraction, error) {
	content := rec.Content
	if rec.Summary != "" {
		content = rec.Summary
	}
	if strings.TrimSpace(content) == "" {
		return enrichment.Extraction{}, nil
	}

	reqBody := chatRequest{
		Model:          e.model,
		Temperature:    0, // deterministic-ish; extraction is not a creative task
		MaxTokens:      e.maxTokens,
		ResponseFormat: &respFormat{Type: "json_object"},
		Messages: []chatMessage{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: content},
		},
	}
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url, bytes.NewReader(raw))
	if err != nil {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if e.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.apiKey)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: status %d: %s", resp.StatusCode, truncate(string(body), 200))
	}

	var cr chatResponse
	if err := json.Unmarshal(body, &cr); err != nil {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: decode response: %w", err)
	}
	if cr.Error != nil {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: api error: %s", cr.Error.Message)
	}
	if len(cr.Choices) == 0 {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: no choices in response")
	}

	return parseExtraction(cr.Choices[0].Message.Content)
}

// parseExtraction decodes the model's JSON content into an Extraction, tolerating
// markdown code fences and clamping confidences to [0,1]. Blank-named items are
// dropped so a sloppy model can't inject empty rows.
func parseExtraction(content string) (enrichment.Extraction, error) {
	js := stripCodeFence(strings.TrimSpace(content))
	var raw extractionJSON
	if err := json.Unmarshal([]byte(js), &raw); err != nil {
		return enrichment.Extraction{}, fmt.Errorf("llm extractor: model did not return valid JSON: %w", err)
	}
	var ex enrichment.Extraction
	for _, en := range raw.Entities {
		if strings.TrimSpace(en.Name) == "" {
			continue
		}
		ex.Entities = append(ex.Entities, enrichment.Entity{
			Name: en.Name, EntityType: en.EntityType, Confidence: clamp01(en.Confidence),
		})
	}
	for _, c := range raw.Claims {
		if strings.TrimSpace(c.Subject) == "" || strings.TrimSpace(c.Predicate) == "" {
			continue
		}
		ex.Claims = append(ex.Claims, enrichment.Claim{
			Subject: c.Subject, Predicate: c.Predicate, Object: c.Object, Confidence: clamp01(c.Confidence),
		})
	}
	for _, r := range raw.Relations {
		subj, rel, obj := r.coalesce()
		if strings.TrimSpace(subj) == "" || strings.TrimSpace(obj) == "" {
			continue
		}
		ex.Relations = append(ex.Relations, enrichment.Relation{
			SubjectEntity: subj, RelationType: rel, ObjectEntity: obj, Confidence: clamp01(r.Confidence),
		})
	}
	return ex, nil
}

// firstNonEmpty returns the first argument that is non-empty after trimming.
func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// stripCodeFence removes a surrounding ```json ... ``` (or ``` ... ```) fence that
// some models wrap JSON in despite the instruction.
func stripCodeFence(s string) string {
	if !strings.HasPrefix(s, "```") {
		return s
	}
	s = strings.TrimPrefix(s, "```")
	s = strings.TrimPrefix(s, "json")
	s = strings.TrimPrefix(s, "JSON")
	if i := strings.LastIndex(s, "```"); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}

func clamp01(f float64) float64 {
	if f < 0 {
		return 0
	}
	if f > 1 {
		return 1
	}
	return f
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
