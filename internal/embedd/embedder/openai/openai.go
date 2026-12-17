// Package openai is an embedd.Embedder backed by any OpenAI-compatible embeddings
// endpoint (POST {base}/embeddings — Ollama, vLLM, OpenAI, …). It is the real-model
// embedder used in `make dev`; `make local` keeps the deterministic stub so the
// zero-dependency guarantee holds. It is a driven adapter — a thin HTTP client behind
// the embedd.Embedder port — so the daemon never knows which embedder it has.
package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Chunking. The embedding model has a hard token-context limit; text longer than it is
// split into chunks that each fit, embedded, and mean-pooled into one record vector.
// The OpenAI wire protocol exposes no tokenizer, so the split uses a CONSERVATIVE
// character estimate (approxCharsPerToken is a lower bound: English averages ~4
// chars/token, token-dense text ~3; tokenSafetyMargin adds slack for special tokens).
const (
	defaultMaxTokens    = 512
	approxCharsPerToken = 3
	tokenSafetyMargin   = 0.9
)

// Config wires the embedder.
type Config struct {
	BaseURL    string // API root, e.g. http://localhost:11434/v1; /embeddings is appended
	Model      string // model to request; also stamped on stored vectors
	APIKey     string // optional bearer token (sent when non-empty)
	MaxTokens  int    // model input limit used for chunking; <=0 means 512
	Timeout    time.Duration
	HTTPClient *http.Client // overridable for tests
}

// Embedder calls an OpenAI-compatible embeddings endpoint to turn text into a vector.
//
// model is fixed at New and never mutated, so ModelVersion() is stable and
// concurrency-safe. dim is learned lazily from the first response.
type Embedder struct {
	client    *http.Client
	url       string
	model     string
	apiKey    string
	maxTokens int

	mu  sync.Mutex
	dim int
}

// New builds an Embedder. It errors if BaseURL or Model is empty; it makes no network
// call, so an unreachable endpoint surfaces on the first Embed.
func New(cfg Config) (*Embedder, error) {
	if cfg.BaseURL == "" {
		return nil, fmt.Errorf("openai embedder: BaseURL is required")
	}
	if cfg.Model == "" {
		return nil, fmt.Errorf("openai embedder: Model is required")
	}
	maxTokens := cfg.MaxTokens
	if maxTokens <= 0 {
		maxTokens = defaultMaxTokens
	}
	hc := cfg.HTTPClient
	if hc == nil {
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = 60 * time.Second
		}
		hc = &http.Client{Timeout: timeout}
	}
	return &Embedder{
		client:    hc,
		url:       strings.TrimRight(cfg.BaseURL, "/") + "/embeddings",
		model:     cfg.Model,
		apiKey:    cfg.APIKey,
		maxTokens: maxTokens,
	}, nil
}

type embeddingsRequest struct {
	Model string   `json:"model"`
	Input []string `json:"input"`
}

type embeddingsResponse struct {
	Data []struct {
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// Embed returns the embedding of text. Text longer than the model's token limit is
// split into chunks that each fit, embedded in one batched request, and mean-pooled
// (then L2-normalized) into a single record vector — so a long turn no longer trips the
// model's context limit. Short text takes the single-input path unchanged. It records
// the vector dimension on first success.
func (e *Embedder) Embed(ctx context.Context, text string) ([]float32, error) {
	chunks := chunkByTokens(text, e.maxTokens)
	raw, err := json.Marshal(embeddingsRequest{Model: e.model, Input: chunks})
	if err != nil {
		return nil, fmt.Errorf("openai embedder: marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url, bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("openai embedder: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if e.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.apiKey)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("openai embedder: request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	// Vectors are large (e.g. 1024 floats × N chunks as JSON text); cap well above that.
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, fmt.Errorf("openai embedder: read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("openai embedder: status %d: %s", resp.StatusCode, truncate(string(body), 200))
	}
	var er embeddingsResponse
	if err := json.Unmarshal(body, &er); err != nil {
		return nil, fmt.Errorf("openai embedder: decode response: %w", err)
	}
	if er.Error != nil {
		return nil, fmt.Errorf("openai embedder: api error: %s", er.Error.Message)
	}
	if len(er.Data) != len(chunks) {
		return nil, fmt.Errorf("openai embedder: model %q returned %d embeddings for %d chunks", e.model, len(er.Data), len(chunks))
	}
	// Order of data[] does not matter: mean pooling is order-invariant.
	vecs := make([][]float32, len(er.Data))
	for i, d := range er.Data {
		if len(d.Embedding) == 0 {
			return nil, fmt.Errorf("openai embedder: empty embedding for model %q", e.model)
		}
		vecs[i] = d.Embedding
	}
	vec := vecs[0]
	if len(vecs) > 1 {
		vec = l2normalize(meanPool(vecs))
	}

	e.mu.Lock()
	if e.dim == 0 {
		e.dim = len(vec)
	}
	e.mu.Unlock()
	return vec, nil
}

// chunkByTokens splits text into chunks that each fit under maxTokens, estimated by a
// conservative character budget. It packs on whitespace boundaries and hard-splits any
// single over-long run of non-space runes. Text that already fits is returned as a
// single chunk (the common case), unchanged.
func chunkByTokens(text string, maxTokens int) []string {
	if maxTokens <= 0 {
		maxTokens = defaultMaxTokens
	}
	maxChars := int(float64(maxTokens) * approxCharsPerToken * tokenSafetyMargin)
	if maxChars < 1 {
		maxChars = 1
	}
	if len([]rune(text)) <= maxChars {
		return []string{text}
	}

	var chunks []string
	var b strings.Builder
	bLen := 0
	flush := func() {
		if bLen > 0 {
			chunks = append(chunks, b.String())
			b.Reset()
			bLen = 0
		}
	}
	for _, word := range strings.Fields(text) {
		wr := []rune(word)
		if len(wr) > maxChars {
			// A single token longer than the budget (e.g. a URL): hard-split by runes.
			flush()
			for i := 0; i < len(wr); i += maxChars {
				end := i + maxChars
				if end > len(wr) {
					end = len(wr)
				}
				chunks = append(chunks, string(wr[i:end]))
			}
			continue
		}
		add := len(wr)
		if bLen > 0 {
			add++ // joining space
		}
		if bLen+add > maxChars {
			flush()
		}
		if bLen > 0 {
			b.WriteByte(' ')
			bLen++
		}
		b.WriteString(word)
		bLen += len(wr)
	}
	flush()
	if len(chunks) == 0 {
		return []string{text}
	}
	return chunks
}

// meanPool returns the element-wise mean of the chunk vectors (a single doc vector from
// per-chunk embeddings). Vectors of a divergent dimension are skipped defensively.
func meanPool(vecs [][]float32) []float32 {
	dim := len(vecs[0])
	out := make([]float32, dim)
	n := 0
	for _, v := range vecs {
		if len(v) != dim {
			continue
		}
		for i := range v {
			out[i] += v[i]
		}
		n++
	}
	if n > 0 {
		inv := float32(1) / float32(n)
		for i := range out {
			out[i] *= inv
		}
	}
	return out
}

// l2normalize scales v to unit length so pooled vectors stay comparable under cosine
// similarity (the model's chunk vectors are unit-norm; their mean is not). A zero
// vector is returned unchanged.
func l2normalize(v []float32) []float32 {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return v
	}
	inv := float32(1 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
	return v
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// ModelVersion returns the embedding model identifier, stamped on stored vectors
// so a later model change can target stale vectors for re-embedding. It is fixed
// at New, hence lock-free and stable across concurrent Embed calls.
func (e *Embedder) ModelVersion() string { return e.model }

// Dim returns the embedding dimension: 0 until the first Embed succeeds. Nothing in
// the pipeline requires Dim before the first Embed.
func (e *Embedder) Dim() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.dim
}
