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

func TestExtractAcceptsRelationKeyAliases(t *testing.T) {
	// The exact shape a hosted model returned in practice: subject/relation/object
	// instead of the prompted subject_entity/relation_type/object_entity.
	e := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		content := `{"entities":[],"claims":[],
		            "relations":[{"subject":"Postgres","relation":"preferred_over","object":"MySQL","confidence":0.85}]}`
		_, _ = w.Write([]byte(chatCompletion(content)))
	})
	ex, err := e.Extract(context.Background(), rec("I prefer Postgres over MySQL"))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if len(ex.Relations) != 1 {
		t.Fatalf("subject/relation/object relation should be accepted: %+v", ex.Relations)
	}
	got := ex.Relations[0]
	if got.SubjectEntity != "Postgres" || got.RelationType != "preferred_over" || got.ObjectEntity != "MySQL" {
		t.Fatalf("relation aliases not coalesced: %+v", got)
	}
	if got.Confidence != 0.85 {
		t.Fatalf("confidence = %v, want 0.85", got.Confidence)
	}
}

func TestExtractRelationAliasVariantsAndPrecedence(t *testing.T) {
	e := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		content := `{"entities":[],"claims":[],"relations":[
		   {"from":"A","type":"links","to":"B","confidence":0.5},
		   {"source":"C","predicate":"cites","target":"D","confidence":0.5},
		   {"subject_entity":"E","subject":"WRONG","object_entity":"F","confidence":0.5},
		   {"subject":"G","confidence":0.5}
		]}`
		_, _ = w.Write([]byte(chatCompletion(content)))
	})
	ex, _ := e.Extract(context.Background(), rec("x"))
	// First two coalesce; third prefers the canonical subject_entity over the alias;
	// fourth is dropped (no object on any alias).
	if len(ex.Relations) != 3 {
		t.Fatalf("relations = %+v, want 3 (last dropped for missing object)", ex.Relations)
	}
	if ex.Relations[0].SubjectEntity != "A" || ex.Relations[0].ObjectEntity != "B" {
		t.Fatalf("from/to not coalesced: %+v", ex.Relations[0])
	}
	if ex.Relations[1].SubjectEntity != "C" || ex.Relations[1].RelationType != "cites" || ex.Relations[1].ObjectEntity != "D" {
		t.Fatalf("source/predicate/target not coalesced: %+v", ex.Relations[1])
	}
	if ex.Relations[2].SubjectEntity != "E" { // canonical wins over the alias
		t.Fatalf("canonical subject_entity should take precedence: %+v", ex.Relations[2])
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
