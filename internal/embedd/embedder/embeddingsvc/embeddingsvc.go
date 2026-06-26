// Package embeddingsvc is an embedd.Embedder backed by a remote embedding
// service (embedding.v1alpha1.Embedding). It is the real-model embedder used
// in `make dev`; `make local` keeps the deterministic stub so the zero-dependency
// guarantee holds. It is a driven adapter — a thin gRPC client behind the
// embedd.Embedder port — so the daemon never knows which embedder it has.
package embeddingsvc

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"

	embeddingpb "example.com/embedding/v1alpha1"
)

// Chunking. The embedding model has a hard token-context limit; text longer than it is
// split into chunks that each fit, embedded, and mean-pooled into one record vector.
//
// With a Tokenizer wired (the embedding service's own tokenizer — the same model, so
// counts are EXACT) the split is by real tokens: window the token stream by
// maxTokens - tokenSafetyBuffer (the buffer covers the special tokens — CLS/SEP — the
// embedding endpoint adds), then detokenize each window. Without a tokenizer it falls
// back to a CONSERVATIVE character estimate (approxCharsPerToken is a lower bound:
// English averages ~4 chars/token, token-dense text ~3; tokenSafetyMargin adds slack).
const (
	defaultMaxTokens    = 512
	tokenSafetyBuffer   = 16 // headroom for special tokens added by the embedding endpoint
	approxCharsPerToken = 3
	tokenSafetyMargin   = 0.9
)

// Tokenizer is the optional exact chunker: the embedding service's Tokenizer service
// (embedding.v1alpha1.Tokenizer). It is a port so make local / unit tests need no
// real service. model is passed through so it always matches the embedder's resolved
// model (a default-model embedder resolves it at New).
type Tokenizer interface {
	// Tokenize returns the model's token ids for text.
	Tokenize(ctx context.Context, text, model string) ([]int32, error)
	// BatchDetokenize turns each token sequence back into text, in order.
	BatchDetokenize(ctx context.Context, sequences [][]int32, model string) ([]string, error)
}

// GRPCTokenizer adapts the generated TokenizerClient to the Tokenizer port.
type GRPCTokenizer struct {
	client embeddingpb.TokenizerClient
}

// NewGRPCTokenizer wraps a TokenizerClient (typically built from the same gRPC conn as
// the embedding client).
func NewGRPCTokenizer(client embeddingpb.TokenizerClient) *GRPCTokenizer {
	return &GRPCTokenizer{client: client}
}

// Tokenize implements Tokenizer.
func (g *GRPCTokenizer) Tokenize(ctx context.Context, text, model string) ([]int32, error) {
	resp, err := g.client.Tokenize(ctx, &embeddingpb.TokenizeRequest{Text: text, Model: model})
	if err != nil {
		return nil, fmt.Errorf("embeddingsvc: tokenize: %w", err)
	}
	return resp.GetTokens(), nil
}

// BatchDetokenize implements Tokenizer.
func (g *GRPCTokenizer) BatchDetokenize(ctx context.Context, sequences [][]int32, model string) ([]string, error) {
	reqs := make([]*embeddingpb.DetokenizeRequest, len(sequences))
	for i, s := range sequences {
		reqs[i] = &embeddingpb.DetokenizeRequest{Tokens: s, Model: model}
	}
	resp, err := g.client.BatchDetokenize(ctx, &embeddingpb.BatchDetokenizeRequest{Requests: reqs})
	if err != nil {
		return nil, fmt.Errorf("embeddingsvc: detokenize: %w", err)
	}
	return resp.GetTexts(), nil
}

// Embedder calls the embedding service to turn text into a vector.
//
// model and modelVersion are fixed at New and never mutated, so ModelVersion() is
// stable and concurrency-safe: every Embed call (even concurrent ones) stamps the
// same model identifier. dim is resolved at New when possible, else lazily from
// the first response.
type Embedder struct {
	client       embeddingpb.EmbeddingClient
	model        string    // the model requested on every call (immutable after New)
	modelVersion string    // stamped on stored vectors (immutable after New; == model)
	maxTokens    int       // model context limit; text longer than this is chunked
	tokenizer    Tokenizer // optional exact chunker; nil falls back to the char estimate

	mu  sync.Mutex
	dim int // resolved at New (default-model path) or lazily from the first response
}

// Option configures an Embedder at New.
type Option func(*Embedder)

// WithMaxTokens sets the model's input token limit used for chunking (default 512).
// A non-positive value keeps the default.
func WithMaxTokens(n int) Option {
	return func(e *Embedder) {
		if n > 0 {
			e.maxTokens = n
		}
	}
}

// WithTokenizer wires the embedding service's tokenizer so long text is split by ACTUAL
// tokens (exact) rather than the character estimate. Recommended whenever the service
// exposes it.
func WithTokenizer(tk Tokenizer) Option {
	return func(e *Embedder) { e.tokenizer = tk }
}

// New builds an Embedder over an embedding-service client. If model is empty it
// resolves the service's default model via ListModels (and records that model's
// dimension); a non-empty model is used as-is (its dimension is learned lazily on
// the first Embed). It errors only when the model cannot be determined.
func New(ctx context.Context, client embeddingpb.EmbeddingClient, model string, opts ...Option) (*Embedder, error) {
	e := &Embedder{client: client, model: model, modelVersion: model, maxTokens: defaultMaxTokens}
	for _, opt := range opts {
		opt(e)
	}
	if model == "" {
		resp, err := client.ListModels(ctx, &embeddingpb.ListModelsRequest{})
		if err != nil {
			return nil, fmt.Errorf("embeddingsvc: resolve default model: %w", err)
		}
		if resp.GetDefaultModel() == "" {
			return nil, fmt.Errorf("embeddingsvc: service reports no default model")
		}
		e.model = resp.GetDefaultModel()
		e.modelVersion = e.model
		for _, m := range resp.GetModels() {
			if m.GetName() == e.model {
				e.dim = int(m.GetDimension())
				break
			}
		}
		if e.dim == 0 {
			return nil, fmt.Errorf("embeddingsvc: default model %q absent from ListModels response", e.model)
		}
	}
	return e, nil
}

// Embed returns the embedding of text. Text longer than the model's token limit is
// split into chunks that each fit, embedded in one batched request, and mean-pooled
// (then L2-normalized) into a single record vector — so a long turn no longer trips the
// model's context limit. Short text takes the single-input path unchanged. It records
// the vector dimension on first success; the model identifier is fixed at New.
func (e *Embedder) Embed(ctx context.Context, text string) ([]float32, error) {
	chunks, err := e.chunk(ctx, text)
	if err != nil {
		return nil, err
	}
	resp, err := e.client.CreateEmbedding(ctx, &embeddingpb.CreateEmbeddingRequest{
		Input: chunks,
		Model: e.model,
	})
	if err != nil {
		return nil, fmt.Errorf("embeddingsvc: create embedding: %w", err)
	}
	embs := resp.GetEmbeddings()
	if len(embs) < len(chunks) {
		return nil, fmt.Errorf("embeddingsvc: model %q returned %d embeddings for %d chunks", e.model, len(embs), len(chunks))
	}
	vecs := make([][]float32, 0, len(chunks))
	for i := range chunks {
		v := embs[i].GetEmbedding()
		if len(v) == 0 {
			return nil, fmt.Errorf("embeddingsvc: empty embedding for model %q", e.model)
		}
		vecs = append(vecs, v)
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

// chunk splits text into model-fitting pieces. With a Tokenizer it is EXACT: tokenize
// the text, and if it already fits within maxTokens-buffer send it unchanged; otherwise
// window the token stream by that budget and detokenize each window. Without a tokenizer
// it falls back to the conservative character estimate (chunkByTokens).
func (e *Embedder) chunk(ctx context.Context, text string) ([]string, error) {
	if e.tokenizer == nil {
		return chunkByTokens(text, e.maxTokens), nil
	}
	tokens, err := e.tokenizer.Tokenize(ctx, text, e.model)
	if err != nil {
		return nil, err
	}
	budget := e.maxTokens - tokenSafetyBuffer
	if budget < 1 {
		budget = e.maxTokens
	}
	if len(tokens) <= budget {
		return []string{text}, nil // fits — embed the original text unchanged
	}
	var windows [][]int32
	for i := 0; i < len(tokens); i += budget {
		end := i + budget
		if end > len(tokens) {
			end = len(tokens)
		}
		windows = append(windows, tokens[i:end])
	}
	chunks, err := e.tokenizer.BatchDetokenize(ctx, windows, e.model)
	if err != nil {
		return nil, err
	}
	if len(chunks) != len(windows) {
		return nil, fmt.Errorf("embeddingsvc: detokenize returned %d texts for %d windows", len(chunks), len(windows))
	}
	return chunks, nil
}

// chunkByTokens splits text into chunks that each fit under maxTokens, estimated by a
// conservative character budget (the no-tokenizer fallback). It packs on whitespace
// boundaries and hard-splits any single over-long run of non-space runes. Text that
// already fits is returned as a single chunk (the common case), unchanged.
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

// ModelVersion returns the embedding model identifier, stamped on stored vectors
// so a later model change can target stale vectors for re-embedding. It is fixed
// at New, hence lock-free and stable across concurrent Embed calls.
func (e *Embedder) ModelVersion() string { return e.modelVersion }

// Dim returns the embedding dimension. It is 0 only when an explicit model was
// configured and no Embed has yet succeeded (the default-model path resolves it at
// New). Nothing in the pipeline requires Dim before the first Embed.
func (e *Embedder) Dim() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.dim
}
