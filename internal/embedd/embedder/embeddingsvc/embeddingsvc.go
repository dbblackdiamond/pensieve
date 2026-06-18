// Package embeddingsvc is an embedd.Embedder backed by a remote embedding
// service (embedding.v1alpha1.Embedding). It is the real-model embedder used
// in `make dev`; `make local` keeps the deterministic stub so the zero-dependency
// guarantee holds. It is a driven adapter — a thin gRPC client behind the
// embedd.Embedder port — so the daemon never knows which embedder it has.
package embeddingsvc

import (
	"context"
	"fmt"
	"sync"

	embeddingpb "example.com/embedding/v1alpha1"
)

// Embedder calls the embedding service to turn text into a vector.
//
// model and modelVersion are fixed at New and never mutated, so ModelVersion() is
// stable and concurrency-safe: every Embed call (even concurrent ones) stamps the
// same model identifier. dim is resolved at New when possible, else lazily from
// the first response.
type Embedder struct {
	client       embeddingpb.EmbeddingClient
	model        string // the model requested on every call (immutable after New)
	modelVersion string // stamped on stored vectors (immutable after New; == model)

	mu  sync.Mutex
	dim int // resolved at New (default-model path) or lazily from the first response
}

// New builds an Embedder over an embedding-service client. If model is empty it
// resolves the service's default model via ListModels (and records that model's
// dimension); a non-empty model is used as-is (its dimension is learned lazily on
// the first Embed). It errors only when the model cannot be determined.
func New(ctx context.Context, client embeddingpb.EmbeddingClient, model string) (*Embedder, error) {
	e := &Embedder{client: client, model: model, modelVersion: model}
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

// Embed returns the embedding of text. It records the vector dimension on first
// success (so Dim reflects reality); the model identifier is fixed at New.
func (e *Embedder) Embed(ctx context.Context, text string) ([]float32, error) {
	resp, err := e.client.CreateEmbedding(ctx, &embeddingpb.CreateEmbeddingRequest{
		Input: []string{text},
		Model: e.model,
	})
	if err != nil {
		return nil, fmt.Errorf("embeddingsvc: create embedding: %w", err)
	}
	embs := resp.GetEmbeddings()
	if len(embs) == 0 || len(embs[0].GetEmbedding()) == 0 {
		return nil, fmt.Errorf("embeddingsvc: empty embedding for model %q", e.model)
	}
	vec := embs[0].GetEmbedding()

	e.mu.Lock()
	if e.dim == 0 {
		e.dim = len(vec)
	}
	e.mu.Unlock()
	return vec, nil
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
