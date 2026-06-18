//go:build integration

// Package pgtc spins up TimescaleDB, QuestDB, and pgvector containers for the
// engine-backed contract suite. It is compiled only under the `integration` build
// tag, so `make test` (and normal builds) never pull Docker images.
package pgtc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const startupTimeout = 180 * time.Second

// StartTimescale starts a TimescaleDB container and returns a ready pool.
func StartTimescale(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return start(t, testcontainers.ContainerRequest{
		Image:        "timescale/timescaledb:latest-pg16",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_PASSWORD": "postgres",
			"POSTGRES_USER":     "postgres",
			"POSTGRES_DB":       "pensieve",
		},
		WaitingFor: wait.ForListeningPort("5432/tcp").WithStartupTimeout(startupTimeout),
	}, "5432", func(host, port string) string {
		return fmt.Sprintf("postgres://postgres:postgres@%s:%s/pensieve?sslmode=disable", host, port)
	}, nil)
}

// StartPgvector starts a pgvector-enabled Postgres (the semantic store stand-in,
// co-located with the MetadataStore — a different DB from the ledger).
func StartPgvector(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return start(t, testcontainers.ContainerRequest{
		Image:        "pgvector/pgvector:pg16",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_PASSWORD": "postgres",
			"POSTGRES_USER":     "postgres",
			"POSTGRES_DB":       "pensieve",
		},
		WaitingFor: wait.ForListeningPort("5432/tcp").WithStartupTimeout(startupTimeout),
	}, "5432", func(host, port string) string {
		return fmt.Sprintf("postgres://postgres:postgres@%s:%s/pensieve?sslmode=disable", host, port)
	}, nil)
}

// StartQuestDB starts a QuestDB container and returns a ready pool configured for
// QueryExecModeExec: QuestDB's PG-wire does not advertise
// standard_conforming_strings (so pgx's simple protocol refuses to run), and it
// does not support prepared-statement caching, but it does accept the extended
// protocol with per-call parameters. This sends real bind variables, so the
// pruning test is a genuine bind-variable check.
func StartQuestDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return start(t, testcontainers.ContainerRequest{
		Image:        "questdb/questdb:8.2.1",
		ExposedPorts: []string{"8812/tcp"},
		Env: map[string]string{
			"QDB_PG_USER":     "admin",
			"QDB_PG_PASSWORD": "quest",
		},
		WaitingFor: wait.ForListeningPort("8812/tcp").WithStartupTimeout(startupTimeout),
	}, "8812", func(host, port string) string {
		// QuestDB has a single fixed database and ignores the connection-string DB
		// name; `pensieve` is used for parity with the other adapters' DSNs.
		return fmt.Sprintf("postgres://admin:quest@%s:%s/pensieve?sslmode=disable", host, port)
	}, func(cfg *pgxpool.Config) {
		cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	})
}

// start launches a container, builds a pool against the mapped port, waits for it
// to accept queries, and registers cleanup.
func start(t *testing.T, req testcontainers.ContainerRequest, port string, dsn func(host, port string) string, tune func(*pgxpool.Config)) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("start container %s: %v", req.Image, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = container.Terminate(ctx)
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("container host: %v", err)
	}
	mapped, err := container.MappedPort(ctx, port)
	if err != nil {
		t.Fatalf("mapped port %s: %v", port, err)
	}

	cfg, err := pgxpool.ParseConfig(dsn(host, mapped.Port()))
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	if tune != nil {
		tune(cfg)
	}

	pool := waitPool(t, ctx, cfg)
	t.Cleanup(pool.Close)
	return pool
}

// waitPool retries connect+ping until the database is accepting queries.
func waitPool(t *testing.T, ctx context.Context, cfg *pgxpool.Config) *pgxpool.Pool {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err == nil {
			pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			err = pool.Ping(pingCtx)
			cancel()
			if err == nil {
				return pool
			}
			pool.Close()
		}
		lastErr = err
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("database never became ready: %v", lastErr)
	return nil
}
