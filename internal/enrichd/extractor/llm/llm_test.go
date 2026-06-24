package llm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

func rec(content string) *memory.TimelineRecord {
	return &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
		RecordType:     memory.RecordTypeRawTurn,
		Content:        content,
	}
}

// chatCompletion builds a canned OpenAI-compatible response wrapping the given
// assistant content string.
func chatCompletion(content string) string {
	body, _ := json.Marshal(map[string]any{
		"choices": []map[string]any{
			{"message": map[string]string{"role": "assistant", "content": content}},
		},
	})
	return string(body)
}

func newTestServer(t *testing.T, handler http.HandlerFunc) *Extractor {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	e, err := New(Config{BaseURL: srv.URL + "/v1", Model: "test-model", HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	return e
}

func TestNewValidatesConfig(t *testing.T) {
	if _, err := New(Config{Model: "m"}); err == nil {
		t.Fatal("expected error when BaseURL empty")
	}
	if _, err := New(Config{BaseURL: "http://x/v1"}); err == nil {
		t.Fatal("expected error when Model empty")
	}
}

func TestVersionIsModelAndSideEffectFree(t *testing.T) {
	e, _ := New(Config{BaseURL: "http://localhost:11434/v1", Model: "llama3.1"})
	if e.Version() != "llama3.1" {
		t.Fatalf("version = %q, want llama3.1", e.Version())
	}
}

func TestExtractParsesStructuredOutput(t *testing.T) {
	var gotPath, gotAuth string
	var gotReq chatRequest
	e := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotReq)
		content := `{"entities":[{"name":"Postgres","entity_type":"technology","confidence":0.95},
		             {"name":"MySQL","entity_type":"technology","confidence":0.9}],
		            "claims":[{"subject":"user","predicate":"prefers","object":"Postgres","confidence":0.8}],
		            "relations":[{"subject_entity":"Postgres","relation_type":"compared_to","object_entity":"MySQL","confidence":0.7}]}`
		_, _ = w.Write([]byte(chatCompletion(content)))
	})

	ex, err := e.Extract(context.Background(), rec("I prefer Postgres over MySQL"))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if gotPath != "/v1/chat/completions" {
		t.Fatalf("path = %q, want /v1/chat/completions", gotPath)
	}
	if gotReq.Model != "test-model" || gotReq.ResponseFormat == nil || gotReq.ResponseFormat.Type != "json_object" {
		t.Fatalf("request not OpenAI JSON-mode shaped: %+v", gotReq)
	}
	if gotAuth != "" {
		t.Fatalf("no API key configured, should send no Authorization header, got %q", gotAuth)
	}
	if len(ex.Entities) != 2 || ex.Entities[0].Name != "Postgres" {
		t.Fatalf("entities = %+v", ex.Entities)
	}
	if len(ex.Claims) != 1 || ex.Claims[0].Predicate != "prefers" {
		t.Fatalf("claims = %+v", ex.Claims)
	}
	if len(ex.Relations) != 1 || ex.Relations[0].ObjectEntity != "MySQL" {
		t.Fatalf("relations = %+v", ex.Relations)
	}
}

func TestExtractSendsBearerWhenKeySet(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(chatCompletion(`{"entities":[],"claims":[],"relations":[]}`)))
	}))
	defer srv.Close()
	e, _ := New(Config{BaseURL: srv.URL + "/v1", Model: "m", APIKey: "sk-secret", HTTPClient: srv.Client()})
	if _, err := e.Extract(context.Background(), rec("hi")); err != nil {
		t.Fatalf("extract: %v", err)
	}
	if gotAuth != "Bearer sk-secret" {
		t.Fatalf("auth = %q, want Bearer sk-secret", gotAuth)
	}
}

func TestExtractToleratesCodeFences(t *testing.T) {
	e := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		fenced := "```json\n{\"entities\":[{\"name\":\"Kafka\",\"confidence\":0.9}],\"claims\":[],\"relations\":[]}\n```"
		_, _ = w.Write([]byte(chatCompletion(fenced)))
	})
	ex, err := e.Extract(context.Background(), rec("Kafka stuff"))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if len(ex.Entities) != 1 || ex.Entities[0].Name != "Kafka" {
		t.Fatalf("code-fenced JSON not parsed: %+v", ex.Entities)
	}
}

func TestExtractClampsConfidenceAndDropsBlankNames(t *testing.T) {
	e := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		content := `{"entities":[{"name":"X","confidence":1.7},{"name":"","confidence":0.5}],
		            "claims":[{"subject":"","predicate":"p","object":"o","confidence":0.5}],
		            "relations":[]}`
		_, _ = w.Write([]byte(chatCompletion(content)))
	})
	ex, _ := e.Extract(context.Background(), rec("x"))
	if len(ex.Entities) != 1 || ex.Entities[0].Confidence != 1.0 {
		t.Fatalf("confidence not clamped / blank not dropped: %+v", ex.Entities)
	}
	if len(ex.Claims) != 0 {
		t.Fatalf("blank-subject claim should be dropped: %+v", ex.Claims)
	}
}

func TestExtractErrorsOnNon200(t *testing.T) {
	e := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "model not found", http.StatusNotFound)
	})
	if _, err := e.Extract(context.Background(), rec("x")); err == nil {
		t.Fatal("expected error on 404")
	}
}

func TestExtractErrorsOnBadJSONContent(t *testing.T) {
	e := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(chatCompletion("this is not json")))
	})
	if _, err := e.Extract(context.Background(), rec("x")); err == nil {
		t.Fatal("expected error when model returns non-JSON")
	}
}

func TestExtractEmptyContentSkipsCall(t *testing.T) {
	called := false
	e := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
	})
	ex, err := e.Extract(context.Background(), rec("   "))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if called {
		t.Fatal("empty content should short-circuit without an HTTP call")
	}
	if !ex.IsEmpty() {
		t.Fatalf("expected empty extraction, got %+v", ex)
	}
}
