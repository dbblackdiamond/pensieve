package embeddingsvc_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	embeddingpb "example.com/embedding/v1alpha1"

	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/embeddingsvc"
)

// fakeTokenizer implements embeddingsvc.Tokenizer: Tokenize returns a fixed token count
// and BatchDetokenize returns one placeholder text per window (recording the windows).
type fakeTokenizer struct {
	tokenCount int

	mu            sync.Mutex
	tokenizeCalls int
	windows       [][]int32
}

func (f *fakeTokenizer) Tokenize(_ context.Context, _, _ string) ([]int32, error) {
	f.mu.Lock()
	f.tokenizeCalls++
	f.mu.Unlock()
	return make([]int32, f.tokenCount), nil
}

func (f *fakeTokenizer) BatchDetokenize(_ context.Context, seqs [][]int32, _ string) ([]string, error) {
	f.mu.Lock()
	f.windows = seqs
	f.mu.Unlock()
	out := make([]string, len(seqs))
	for i := range seqs {
		out[i] = fmt.Sprintf("chunk-%d", i)
	}
	return out, nil
}

func (f *fakeTokenizer) windowsSeen() [][]int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.windows
}

// fakeServer is an in-process embedding service. CreateEmbedding returns a fixed
// vector and echoes the model it was asked to use; ListModels advertises a default
// model with a known dimension.
type fakeServer struct {
	embeddingpb.UnimplementedEmbeddingServer
	respModel  string // what the service reports it used (the adapter ignores this)
	defaultMdl string
	defaultDim int32
	vector     []float32

	// perInput, when set, returns the vector for input i (for chunking tests); else
	// every input gets f.vector.
	perInput func(i int) []float32

	mu         sync.Mutex
	lastModel  string   // model the server was last asked to use
	lastInputs []string // the inputs (chunks) the server last received
}

func (f *fakeServer) CreateEmbedding(_ context.Context, req *embeddingpb.CreateEmbeddingRequest) (*embeddingpb.CreateEmbeddingResponse, error) {
	f.mu.Lock()
	f.lastModel = req.GetModel()
	f.lastInputs = req.GetInput()
	f.mu.Unlock()
	// One embedding per input, mirroring the real batched embeddings API.
	out := make([]*embeddingpb.EmbeddingResult, len(req.GetInput()))
	for i := range req.GetInput() {
		v := f.vector
		if f.perInput != nil {
			v = f.perInput(i)
		}
		out[i] = &embeddingpb.EmbeddingResult{Embedding: v}
	}
	return &embeddingpb.CreateEmbeddingResponse{Embeddings: out, Model: f.respModel}, nil
}

func (f *fakeServer) inputsSeen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastInputs
}

func (f *fakeServer) lastModelSeen() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastModel
}

func (f *fakeServer) ListModels(_ context.Context, _ *embeddingpb.ListModelsRequest) (*embeddingpb.ListModelsResponse, error) {
	return &embeddingpb.ListModelsResponse{
		DefaultModel: f.defaultMdl,
		Models: []*embeddingpb.ModelInfo{
			{Name: f.defaultMdl, Dimension: f.defaultDim, IsDefault: true},
		},
	}, nil
}

func dial(t *testing.T, srv *fakeServer) embeddingpb.EmbeddingClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	embeddingpb.RegisterEmbeddingServer(s, srv)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return embeddingpb.NewEmbeddingClient(conn)
}

func TestEmbedWithExplicitModel(t *testing.T) {
	ctx := context.Background()
	srv := &fakeServer{respModel: "text-embed-3-small@v9", vector: []float32{0.1, 0.2, 0.3, 0.4}}
	client := dial(t, srv)

	e, err := embeddingsvc.New(ctx, client, "text-embed-3-small")
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	vec, err := e.Embed(ctx, "discussing timeseries databases")
	if err != nil {
		t.Fatalf("embed: %v", err)
	}
	if len(vec) != 4 || vec[0] != 0.1 {
		t.Fatalf("unexpected vector: %v", vec)
	}
	// The requested model is sent on the wire...
	if srv.lastModelSeen() != "text-embed-3-small" {
		t.Fatalf("server saw model %q, want text-embed-3-small", srv.lastModelSeen())
	}
	// ...and ModelVersion is the configured model (stable), NOT whatever the
	// service echoes (respModel "@v9") — so stamps are predictable across calls.
	if e.ModelVersion() != "text-embed-3-small" {
		t.Fatalf("model version = %q, want the configured model", e.ModelVersion())
	}
	if e.Dim() != 4 {
		t.Fatalf("dim = %d, want 4 (learned from first embed)", e.Dim())
	}
}

// TestEmbedChunksLongTextAndPools verifies that text exceeding the token budget is
// split into multiple bounded inputs on the wire (so the model's context limit is not
// tripped) and the per-chunk vectors are mean-pooled + L2-normalized into one vector.
func TestEmbedChunksLongTextAndPools(t *testing.T) {
	ctx := context.Background()
	// Every chunk embeds to [3,4] (norm 5); the pooled+normalized result must be unit.
	srv := &fakeServer{respModel: "m", perInput: func(int) []float32 { return []float32{3, 4} }}
	client := dial(t, srv)

	e, err := embeddingsvc.New(ctx, client, "m", embeddingsvc.WithMaxTokens(4)) // tiny budget
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	text := "alpha beta gamma delta epsilon zeta eta theta iota kappa"
	vec, err := e.Embed(ctx, text)
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	// The request was chunked: the server saw more than one input.
	if n := len(srv.inputsSeen()); n < 2 {
		t.Fatalf("server saw %d inputs, want >1 (text should have chunked)", n)
	}
	// Each chunk fits the conservative budget.
	budget := 4.0 * 3 * 0.9
	maxChars := int(budget)
	for i, in := range srv.inputsSeen() {
		if len([]rune(in)) > maxChars {
			t.Fatalf("input chunk %d (%q) exceeds %d runes", i, in, maxChars)
		}
	}
	// Pooled + normalized: mean of identical [3,4] is [3,4], normalized to [0.6,0.8].
	if len(vec) != 2 || abs(vec[0]-0.6) > 1e-6 || abs(vec[1]-0.8) > 1e-6 {
		t.Fatalf("pooled vector = %v, want unit-norm [0.6 0.8]", vec)
	}
}

func abs(f float32) float32 {
	if f < 0 {
		return -f
	}
	return f
}

// TestEmbedTokenChunksLongText: with a Tokenizer wired, long text is windowed by ACTUAL
// tokens (maxTokens - safety buffer), each window detokenized and embedded, and the
// per-chunk vectors pooled. Here maxTokens=40 (buffer 16 -> budget 24); 60 tokens -> 3
// windows (24, 24, 12).
func TestEmbedTokenChunksLongText(t *testing.T) {
	ctx := context.Background()
	srv := &fakeServer{respModel: "m", perInput: func(int) []float32 { return []float32{3, 4} }}
	client := dial(t, srv)
	tok := &fakeTokenizer{tokenCount: 60}

	e, err := embeddingsvc.New(ctx, client, "m",
		embeddingsvc.WithMaxTokens(40), embeddingsvc.WithTokenizer(tok))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	vec, err := e.Embed(ctx, "irrelevant — the fake tokenizer drives the token count")
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	const budget = 40 - 16
	windows := tok.windowsSeen()
	if len(windows) != 3 {
		t.Fatalf("got %d token windows, want 3 (60 tokens / budget %d)", len(windows), budget)
	}
	for i, w := range windows {
		if len(w) > budget {
			t.Fatalf("window %d has %d tokens, exceeds budget %d", i, len(w), budget)
		}
	}
	// The detokenized chunks (chunk-0/1/2) are what's embedded.
	if got := srv.inputsSeen(); len(got) != 3 || got[0] != "chunk-0" {
		t.Fatalf("embedding inputs = %v, want the 3 detokenized chunks", got)
	}
	if len(vec) != 2 || abs(vec[0]-0.6) > 1e-6 || abs(vec[1]-0.8) > 1e-6 {
		t.Fatalf("pooled vector = %v, want unit-norm [0.6 0.8]", vec)
	}
}

// TestEmbedTokenShortTextSingleInput: text within budget is embedded unchanged — no
// detokenize round-trip, original text sent as the single input.
func TestEmbedTokenShortTextSingleInput(t *testing.T) {
	ctx := context.Background()
	srv := &fakeServer{respModel: "m", vector: []float32{0.1, 0.2}}
	client := dial(t, srv)
	tok := &fakeTokenizer{tokenCount: 5} // well under budget

	e, err := embeddingsvc.New(ctx, client, "m",
		embeddingsvc.WithMaxTokens(40), embeddingsvc.WithTokenizer(tok))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if _, err := e.Embed(ctx, "short text"); err != nil {
		t.Fatalf("embed: %v", err)
	}
	if got := srv.inputsSeen(); len(got) != 1 || got[0] != "short text" {
		t.Fatalf("inputs = %v, want the original text as one input", got)
	}
	if tok.windowsSeen() != nil {
		t.Fatal("short text must not trigger detokenization")
	}
}

func TestNewResolvesDefaultModel(t *testing.T) {
	ctx := context.Background()
	srv := &fakeServer{defaultMdl: "default-embedder", defaultDim: 5, respModel: "default-embedder", vector: []float32{1, 0, 0, 0, 0}}
	client := dial(t, srv)

	// Empty model -> New resolves the service default and its dimension.
	e, err := embeddingsvc.New(ctx, client, "")
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if e.ModelVersion() != "default-embedder" {
		t.Fatalf("model version = %q, want default-embedder", e.ModelVersion())
	}
	if e.Dim() != 5 {
		t.Fatalf("dim = %d, want 5 (from ListModels)", e.Dim())
	}
	if _, err := e.Embed(ctx, "hello"); err != nil {
		t.Fatalf("embed: %v", err)
	}
	if srv.lastModelSeen() != "default-embedder" {
		t.Fatalf("server saw model %q, want default-embedder", srv.lastModelSeen())
	}
}
