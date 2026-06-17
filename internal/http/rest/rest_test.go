package rest

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

// TestHealthEndpoints boots the REST server on an ephemeral port and verifies the
// liveness/readiness probes return 200 with the expected body, then that ctx
// cancellation shuts it down cleanly.
func TestHealthEndpoints(t *testing.T) {
	addr := freeAddr(t)
	s := New(addr)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()

	base := "http://" + addr
	for _, path := range []string{"/healthz", "/readyz"} {
		body := getOK(t, base+path)
		var got map[string]string
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatalf("%s: bad json %q: %v", path, body, err)
		}
		if got["status"] != "ok" {
			t.Fatalf("%s: status = %q, want ok", path, got["status"])
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve returned error on shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after cancellation")
	}
}

// freeAddr reserves an OS-assigned free port and returns its address.
func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func getOK(t *testing.T, url string) []byte {
	t.Helper()
	var lastErr error
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url) //nolint:noctx // short-lived test probe
		if err != nil {
			lastErr = err
			time.Sleep(20 * time.Millisecond)
			continue
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s: status %d, body %q", url, resp.StatusCode, body)
		}
		return body
	}
	t.Fatalf("GET %s never succeeded: %v", url, lastErr)
	return nil
}
