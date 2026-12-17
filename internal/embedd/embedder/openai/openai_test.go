package openai_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/openai"
)

// fakeServer is an OpenAI-compatible /v1/embeddings endpoint that records what it saw.
type fakeServer struct {
	vector []float32 // returned for every input

	mu         sync.Mutex
	lastPath   string
	lastAuth   string
	lastModel  string
	lastInputs []string
}

func (f *fakeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model string   `json:"model"`
		Input []string `json:"input"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.lastPath, f.lastAuth, f.lastModel, f.lastInputs = r.URL.Path, r.Header.Get("Authorization"), req.Model, req.Input
	f.mu.Unlock()
	type item struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	}
	data := make([]item, len(req.Input))
	for i := range req.Input {
		data[i] = item{Index: i, Embedding: f.vector}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data, "model": req.Model})
}

func newServer(t *testing.T, f http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return srv
}

func TestEmbedSendsModelAndKeyAndLearnsDim(t *testing.T) {
	f := &fakeServer{vector: []float32{0.1, 0.2, 0.3, 0.4}}
	srv := newServer(t, f)
	e, err := openai.New(openai.Config{BaseURL: srv.URL + "/v1/", Model: "nomic-embed-text", APIKey: "sk-test"})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if e.Dim() != 0 {
		t.Fatalf("dim before first embed = %d, want 0", e.Dim())
	}
	vec, err := e.Embed(context.Background(), "hello world")
	if err != nil {
		t.Fatalf("embed: %v", err)
	}
	if len(vec) != 4 || vec[3] != 0.4 {
		t.Fatalf("unexpected vector: %v", vec)
	}
	if f.lastPath != "/v1/embeddings" {
		t.Fatalf("path = %q, want /v1/embeddings", f.lastPath)
	}
	if f.lastModel != "nomic-embed-text" || f.lastAuth != "Bearer sk-test" {
		t.Fatalf("server saw model %q auth %q", f.lastModel, f.lastAuth)
	}
	if len(f.lastInputs) != 1 || f.lastInputs[0] != "hello world" {
		t.Fatalf("short text inputs = %v, want the original text as one input", f.lastInputs)
	}
	if e.ModelVersion() != "nomic-embed-text" || e.Dim() != 4 {
		t.Fatalf("model version %q dim %d", e.ModelVersion(), e.Dim())
	}
}

// TestEmbedChunksLongTextAndPools verifies that text exceeding the token budget is
// split into multiple bounded inputs on the wire (so the model's context limit is not
// tripped) and the per-chunk vectors are mean-pooled + L2-normalized into one vector.
func TestEmbedChunksLongTextAndPools(t *testing.T) {
	// Every chunk embeds to [3,4] (norm 5); the pooled+normalized result must be unit.
	f := &fakeServer{vector: []float32{3, 4}}
	srv := newServer(t, f)
	e, err := openai.New(openai.Config{BaseURL: srv.URL, Model: "m", MaxTokens: 4}) // tiny budget
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	vec, err := e.Embed(context.Background(), "alpha beta gamma delta epsilon zeta eta theta iota kappa")
	if err != nil {
		t.Fatalf("embed: %v", err)
	}
	if n := len(f.lastInputs); n < 2 {
		t.Fatalf("server saw %d inputs, want >1 (text should have chunked)", n)
	}
	budget := 4.0 * 3 * 0.9
	maxChars := int(budget)
	for i, in := range f.lastInputs {
		if len([]rune(in)) > maxChars {
			t.Fatalf("input chunk %d (%q) exceeds %d runes", i, in, maxChars)
		}
	}
	if len(vec) != 2 || abs(vec[0]-0.6) > 1e-6 || abs(vec[1]-0.8) > 1e-6 {
		t.Fatalf("pooled vector = %v, want unit-norm [0.6 0.8]", vec)
	}
}

func TestEmbedSurfacesServerError(t *testing.T) {
	srv := newServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":{"message":"model not found"}}`, http.StatusNotFound)
	}))
	e, _ := openai.New(openai.Config{BaseURL: srv.URL, Model: "missing"})
	_, err := e.Embed(context.Background(), "x")
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("err = %v, want a 404 error", err)
	}
	if e.Dim() != 0 {
		t.Fatalf("dim set after failed embed: %d", e.Dim())
	}
}

func TestNewRequiresBaseURLAndModel(t *testing.T) {
	if _, err := openai.New(openai.Config{Model: "m"}); err == nil {
		t.Fatal("missing BaseURL: want error")
	}
	if _, err := openai.New(openai.Config{BaseURL: "http://x/v1"}); err == nil {
		t.Fatal("missing Model: want error")
	}
}

func abs(f float32) float32 {
	if f < 0 {
		return -f
	}
	return f
}
