package cli

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// loadEnvFile reads a KEY=VALUE env file and sets each variable in the process
// environment unless it is already set (explicit env wins over the file). Blank
// lines and `#` comments are ignored. A missing path is not an error only when
// allowMissing is true.
func loadEnvFile(path string, allowMissing bool) error {
	f, err := os.Open(path)
	if err != nil {
		if allowMissing && os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("open config %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	for line := 1; scanner.Scan(); line++ {
		text := strings.TrimSpace(scanner.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		key, val, ok := strings.Cut(text, "=")
		if !ok {
			return fmt.Errorf("config %q line %d: not KEY=VALUE: %q", path, line, text)
		}
		key = strings.TrimSpace(key)
		val = strings.Trim(strings.TrimSpace(val), `"'`)
		if key == "" {
			return fmt.Errorf("config %q line %d: empty key", path, line)
		}
		if _, set := os.LookupEnv(key); !set {
			if err := os.Setenv(key, val); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

// Config holds the PENSIEVE_-prefixed runtime configuration. Values are loaded
// from the process environment (the makefile auto-includes .env / configs/*.env).
type Config struct {
	// GRPCAddr is the listen address for the gRPC server (PENSIEVE_GRPC_ADDR).
	GRPCAddr string
	// HTTPAddr is the listen address for the REST/health server (PENSIEVE_HTTP_ADDR).
	HTTPAddr string
	// LogLevel is the slog level name: debug|info|warn|error (PENSIEVE_LOG_LEVEL).
	LogLevel string
	// PostgresConnStr is the TimescaleDB / MetadataStore DSN (PENSIEVE_POSTGRES_CONNSTR).
	PostgresConnStr string
	// QuestDBConnStr is the QuestDB PG-wire DSN (PENSIEVE_QUESTDB_CONNSTR).
	QuestDBConnStr string
	// EmbeddingDim is the stub embedder vector dimension (PENSIEVE_EMBEDDING_DIM).
	EmbeddingDim int
	// EmbeddingAddr is the embedding-service gRPC endpoint
	// (PENSIEVE_EMBEDDING_ADDR). When set (dev mode), the real embedding service is
	// used; when empty, the deterministic stub embedder is used.
	EmbeddingAddr string
	// EmbeddingModel is the embedding model to request (PENSIEVE_EMBEDDING_MODEL).
	// Empty means use the service's advertised default model.
	EmbeddingModel string
	// EmbeddingMaxTokens is the embedding model's maximum input context in tokens
	// (PENSIEVE_EMBEDDING_MAX_TOKENS, default 512). Text longer than this is split
	// into chunks that each fit, embedded, and mean-pooled into one record vector —
	// so a long turn no longer fails the model's context limit.
	EmbeddingMaxTokens int
	// EmbeddingInsecure uses a plaintext gRPC connection to the embedding service
	// (PENSIEVE_EMBEDDING_INSECURE, default true). Set to false to use TLS when the
	// service is reached across a network boundary (staging/prod).
	EmbeddingInsecure bool
	// EpisodeIdleTimeout is the inactivity threshold that both starts a new
	// episode on a temporal gap and makes an open episode soft-closable
	// (PENSIEVE_EPISODE_IDLE_TIMEOUT, a Go duration string).
	EpisodeIdleTimeout time.Duration
	// ExtractBaseURL is the OpenAI-compatible Chat Completions API root used by the
	// enrichd extractor (PENSIEVE_EXTRACT_BASE_URL), e.g. http://localhost:11434/v1
	// for Ollama or a vLLM server's /v1. When set (dev mode), the real LLM extractor
	// is used; when empty, the deterministic stub extractor is used.
	ExtractBaseURL string
	// ExtractModel is the model to request (PENSIEVE_EXTRACT_MODEL), e.g.
	// "llama3.1" or "qwen2.5:7b". Required when ExtractBaseURL is set.
	ExtractModel string
	// ExtractAPIKey is an optional bearer token for the extractor endpoint
	// (PENSIEVE_EXTRACT_API_KEY). OpenAI needs one; vLLM/Ollama usually do not.
	ExtractAPIKey string
	// ExtractTimeout bounds a single extraction request (PENSIEVE_EXTRACT_TIMEOUT,
	// a Go duration string; default 60s).
	ExtractTimeout time.Duration
	// Neo4jURI is the Neo4j bolt endpoint for the graph projection
	// (PENSIEVE_NEO4J_URI), e.g. bolt://localhost:7687. When empty (dev), graphd
	// writes to the in-memory graph store (single-hop only) so the path stays runnable
	// without Neo4j; when set, the Neo4j adapter (multi-hop) is used and bootstrapped.
	Neo4jURI string
	// Neo4jUser / Neo4jPassword authenticate to Neo4j (PENSIEVE_NEO4J_USER,
	// PENSIEVE_NEO4J_PASSWORD).
	Neo4jUser     string
	Neo4jPassword string
	// Neo4jDatabase is the target Neo4j database (PENSIEVE_NEO4J_DATABASE); empty uses
	// the server default.
	Neo4jDatabase string
	// CausalDetector selects causald's detector (PENSIEVE_CAUSAL_DETECTOR): "rules"
	// (default, lexical, zero-dependency) or "llm" (the OpenAI-compatible model at the
	// Extract* endpoint — longer-range inference, at a per-record model call).
	CausalDetector string
	// SupersessionDecider selects beliefd's supersession decider
	// (PENSIEVE_SUPERSESSION_DECIDER): "deterministic" (default, lexical) or "llm"
	// (the Extract* model — distinguishes a real change from a compatible restatement).
	SupersessionDecider string
	// Summarizer selects the consolidation summarizer (PENSIEVE_SUMMARIZER): "stub"
	// (default, deterministic extractive, zero-dependency) or "llm" (the OpenAI-compatible
	// model at the Extract* endpoint — a real narrative + pivotal-turn identification, at one
	// model call per consolidation generation).
	Summarizer string
}

// LoadConfig builds a Config from the environment, applying defaults for the
// local run mode (no external dependencies required).
func LoadConfig() *Config {
	return &Config{
		GRPCAddr:           envOr("PENSIEVE_GRPC_ADDR", ":9001"),
		HTTPAddr:           envOr("PENSIEVE_HTTP_ADDR", ":9002"),
		LogLevel:           envOr("PENSIEVE_LOG_LEVEL", "info"),
		PostgresConnStr:    os.Getenv("PENSIEVE_POSTGRES_CONNSTR"),
		QuestDBConnStr:     os.Getenv("PENSIEVE_QUESTDB_CONNSTR"),
		EmbeddingDim:       envInt("PENSIEVE_EMBEDDING_DIM", 384),
		EmbeddingAddr:      os.Getenv("PENSIEVE_EMBEDDING_ADDR"),
		EmbeddingModel:     os.Getenv("PENSIEVE_EMBEDDING_MODEL"),
		EmbeddingMaxTokens: envInt("PENSIEVE_EMBEDDING_MAX_TOKENS", 512),
		EmbeddingInsecure:  envBool("PENSIEVE_EMBEDDING_INSECURE", true),
		EpisodeIdleTimeout: envDuration("PENSIEVE_EPISODE_IDLE_TIMEOUT", 30*time.Minute),
		ExtractBaseURL:     os.Getenv("PENSIEVE_EXTRACT_BASE_URL"),
		ExtractModel:       os.Getenv("PENSIEVE_EXTRACT_MODEL"),
		ExtractAPIKey:      os.Getenv("PENSIEVE_EXTRACT_API_KEY"),
		ExtractTimeout:     envDuration("PENSIEVE_EXTRACT_TIMEOUT", 60*time.Second),

		Neo4jURI:            os.Getenv("PENSIEVE_NEO4J_URI"),
		Neo4jUser:           envOr("PENSIEVE_NEO4J_USER", "neo4j"),
		Neo4jPassword:       os.Getenv("PENSIEVE_NEO4J_PASSWORD"),
		Neo4jDatabase:       os.Getenv("PENSIEVE_NEO4J_DATABASE"),
		CausalDetector:      envOr("PENSIEVE_CAUSAL_DETECTOR", "rules"),
		SupersessionDecider: envOr("PENSIEVE_SUPERSESSION_DECIDER", "deterministic"),
		Summarizer:          envOr("PENSIEVE_SUMMARIZER", "stub"),
	}
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
