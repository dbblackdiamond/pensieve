package embeddingsvc_test

import (
	"context"
	"net"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	embeddingpb "example.com/embedding/v1alpha1"

	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/embeddingsvc"
)

// fakeServer is an in-process embedding service. CreateEmbedding returns a fixed
// vector and echoes the model it was asked to use; ListModels advertises a default
// model with a known dimension.
type fakeServer struct {
	embeddingpb.UnimplementedEmbeddingServer
	respModel  string // what the service reports it used (the adapter ignores this)
	defaultMdl string
	defaultDim int32
	vector     []float32

	mu        sync.Mutex
	lastModel string // model the server was last asked to use
}

func (f *fakeServer) CreateEmbedding(_ context.Context, req *embeddingpb.CreateEmbeddingRequest) (*embeddingpb.CreateEmbeddingResponse, error) {
	f.mu.Lock()
	f.lastModel = req.GetModel()
	f.mu.Unlock()
	return &embeddingpb.CreateEmbeddingResponse{
		Embeddings: []*embeddingpb.EmbeddingResult{{Embedding: f.vector}},
		Model:      f.respModel,
	}, nil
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
