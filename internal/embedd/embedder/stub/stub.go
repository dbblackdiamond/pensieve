// Package stub is a deterministic, dependency-free Embedder for `make local` and
// tests. It uses feature hashing (the "hashing trick"): tokens are hashed into a
// fixed-dimension vector and the result is L2-normalized. This is NOT a real
// embedding model, but it is reproducible and gives similar text similar vectors —
// enough signal to exercise the semantic retrieval paths. The real model is wired
// in `make dev`.
package stub

import (
	"context"
	"hash/fnv"
	"math"
	"strings"
	"unicode"
)

// ModelVersion is stamped on every vector so a future real-model swap can target
// stale stub vectors for re-embedding.
const ModelVersion = "stub-v1"

// Embedder is a deterministic feature-hashing embedder.
type Embedder struct {
	dim int
}

// New returns a stub embedder producing dim-dimensional unit vectors. dim must be
// > 0.
func New(dim int) *Embedder {
	if dim <= 0 {
		dim = 384
	}
	return &Embedder{dim: dim}
}

// Dim returns the embedding dimension.
func (e *Embedder) Dim() int { return e.dim }

// ModelVersion returns the stub model version.
func (e *Embedder) ModelVersion() string { return ModelVersion }

// Embed maps text to a deterministic, L2-normalized vector. Empty text yields a
// fixed non-zero unit vector (so a zero vector never poisons cosine math).
func (e *Embedder) Embed(ctx context.Context, text string) ([]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v := make([]float32, e.dim)
	for _, tok := range tokenize(text) {
		idx, sign := bucket(tok, e.dim)
		v[idx] += sign
	}
	if !normalize(v) {
		v[0] = 1 // empty / all-cancelled input → deterministic unit vector
	}
	return v, nil
}

func tokenize(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
}

// bucket hashes a token to an index in [0,dim) and a ±1 sign (from an independent
// hash bit), so colliding tokens don't all push the same direction.
func bucket(tok string, dim int) (int, float32) {
	h := fnv.New32a()
	_, _ = h.Write([]byte(tok))
	sum := h.Sum32()
	idx := int(sum % uint32(dim))
	if sum&0x80000000 != 0 {
		return idx, -1
	}
	return idx, 1
}

// normalize scales v to unit L2 length in place; returns false if v is the zero
// vector.
func normalize(v []float32) bool {
	var norm float64
	for _, x := range v {
		norm += float64(x) * float64(x)
	}
	if norm == 0 {
		return false
	}
	inv := 1 / math.Sqrt(norm)
	for i := range v {
		v[i] = float32(float64(v[i]) * inv)
	}
	return true
}
