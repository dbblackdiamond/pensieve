// Package llmx is a tiny OpenAI-compatible Chat Completions client shared by the
// Phase-4 LLM detectors (causald's causal detector, beliefd's supersession decider).
// It is the JSON-mode request/response plumbing factored out of enrichd/extractor/llm
// so the two new detectors don't re-implement it; enrichd's extractor is left as-is.
//
// Like that extractor it speaks the OpenAI wire protocol over plain net/http (no
// vendor SDK), so the backing model — a local Ollama, a self-hosted vLLM, a hosted
// API — is an operational choice, not a code change.
package llmx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Config wires the chat client.
type Config struct {
	BaseURL    string // API root, e.g. http://localhost:11434/v1; /chat/completions is appended
	Model      string // model name to request; also the detector Version()
	APIKey     string // optional bearer token (sent when non-empty)
	Timeout    time.Duration
	MaxTokens  int
	HTTPClient *http.Client // overridable for tests
}

// Client calls an OpenAI-compatible Chat Completions endpoint in JSON mode.
type Client struct {
	client    *http.Client
	url       string
	model     string
	apiKey    string
	maxTokens int
}

// New builds a Client. It errors if BaseURL or Model is empty.
func New(cfg Config) (*Client, error) {
	if cfg.BaseURL == "" {
		return nil, fmt.Errorf("llmx: BaseURL is required")
	}
	if cfg.Model == "" {
		return nil, fmt.Errorf("llmx: Model is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	maxTokens := cfg.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 1024
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	return &Client{
		client:    hc,
		url:       strings.TrimRight(cfg.BaseURL, "/") + "/chat/completions",
		model:     cfg.Model,
		apiKey:    cfg.APIKey,
		maxTokens: maxTokens,
	}, nil
}

// Model returns the model id (the detector Version()).
func (c *Client) Model() string { return c.model }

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

// Complete sends a system+user prompt in JSON mode and returns the model's message
// content (a JSON string the caller decodes), with any surrounding code fence stripped.
func (c *Client) Complete(ctx context.Context, system, user string) (string, error) {
	reqBody := chatRequest{
		Model:          c.model,
		Temperature:    0, // deterministic-ish; detection is not creative
		MaxTokens:      c.maxTokens,
		ResponseFormat: &respFormat{Type: "json_object"},
		Messages: []chatMessage{
			{Role: "system", Content: system},
			{Role: "user", Content: user},
		},
	}
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("llmx: marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(raw))
	if err != nil {
		return "", fmt.Errorf("llmx: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("llmx: request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", fmt.Errorf("llmx: read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("llmx: status %d: %s", resp.StatusCode, truncate(string(body), 200))
	}
	var cr chatResponse
	if err := json.Unmarshal(body, &cr); err != nil {
		return "", fmt.Errorf("llmx: decode response: %w", err)
	}
	if cr.Error != nil {
		return "", fmt.Errorf("llmx: api error: %s", cr.Error.Message)
	}
	if len(cr.Choices) == 0 {
		return "", fmt.Errorf("llmx: no choices in response")
	}
	return StripCodeFence(strings.TrimSpace(cr.Choices[0].Message.Content)), nil
}

// StripCodeFence removes a surrounding ```<lang> ... ``` (or ``` ... ```) fence some
// models add despite the JSON-mode instruction. Any alphabetic language tag after the
// opening backticks (json, JSON, javascript, text, …) is dropped, not just "json".
func StripCodeFence(s string) string {
	if !strings.HasPrefix(s, "```") {
		return s
	}
	s = strings.TrimPrefix(s, "```")
	// Drop an optional alphabetic language tag (e.g. ```json / ```javascript).
	s = strings.TrimLeftFunc(s, func(r rune) bool {
		return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
	})
	if i := strings.LastIndex(s, "```"); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}

// Clamp01 clamps a confidence into [0,1].
func Clamp01(f float64) float64 {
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
