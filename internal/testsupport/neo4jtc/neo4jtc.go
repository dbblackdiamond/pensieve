//go:build integration

// Package neo4jtc spins up a Neo4j container for the graph adapter's traversal suite.
// Like pgtc it is compiled only under the `integration` build tag, so `make test` (and
// normal builds) never pull the Docker image. It returns a connected, bootstrapped
// graph/neo4j.Store.
package neo4jtc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	neo4jstore "github.com/dbblackdiamond/pensieve/internal/repo/graph/neo4j"
)

const (
	startupTimeout = 180 * time.Second
	user           = "neo4j"
	password       = "pensieve-test"
)

// Start launches a Neo4j container, opens a bootstrapped Store against it, and
// registers cleanup. The Store's constraints are provisioned before return.
func Start(t *testing.T) *neo4jstore.Store {
	t.Helper()
	ctx := context.Background()

	req := testcontainers.ContainerRequest{
		Image:        "neo4j:5",
		ExposedPorts: []string{"7687/tcp", "7474/tcp"},
		Env: map[string]string{
			"NEO4J_AUTH":                         user + "/" + password,
			"NEO4J_server_memory_pagecache_size": "256M",
		},
		WaitingFor: wait.ForAll(
			wait.ForListeningPort("7687/tcp").WithStartupTimeout(startupTimeout),
			wait.ForLog("Started.").WithStartupTimeout(startupTimeout),
		),
	}
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("start neo4j container: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = container.Terminate(cctx)
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("container host: %v", err)
	}
	mapped, err := container.MappedPort(ctx, "7687")
	if err != nil {
		t.Fatalf("mapped bolt port: %v", err)
	}
	uri := fmt.Sprintf("bolt://%s:%s", host, mapped.Port())

	// Retry New (VerifyConnectivity inside) until the server accepts bolt — the log
	// line can precede the bolt connector being ready to authenticate.
	store := dialWithRetry(t, ctx, uri)
	if err := store.Bootstrap(ctx); err != nil {
		t.Fatalf("neo4j bootstrap: %v", err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	return store
}

func dialWithRetry(t *testing.T, ctx context.Context, uri string) *neo4jstore.Store {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		s, err := neo4jstore.New(ctx, neo4jstore.Config{URI: uri, Username: user, Password: password})
		if err == nil {
			return s
		}
		lastErr = err
		time.Sleep(time.Second)
	}
	t.Fatalf("neo4j never became ready: %v", lastErr)
	return nil
}
