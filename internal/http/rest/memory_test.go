package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

func TestMemoryRESTRoundTrip(t *testing.T) {
	ledger := memledger.New()
	ingest := ingestd.New(ingestd.Config{Ledger: ledger, Processing: memmeta.New(), Queue: memq.New()})
	svc := memoryapi.New(ingest, ledger)

	addr := freeAddr(t)
	s := New(addr, WithMemory(svc))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	base := "http://" + addr
	waitReady(t, base)
	p, c := uuid.New().String(), uuid.New().String()

	// Ingest, then a duplicate with the same key.
	body := fmt.Sprintf(`{"participant_id":%q,"conversation_id":%q,"role":"user","content":"hi","idempotency_key":"k1"}`, p, c)
	a1 := postIngest(t, base, body)
	a2 := postIngest(t, base, strings.Replace(body, "hi", "hi again", 1))
	if a1 != a2 {
		t.Fatalf("duplicate ingest returned a different anchor: %v vs %v", a1, a2)
	}

	// Replay returns exactly the one deduplicated record.
	recs := getRecords(t, http.StatusOK, base+"/v1/replay?participant_id="+p+"&conversation_id="+c)
	if len(recs) != 1 || recs[0]["content"] != "hi" {
		t.Fatalf("replay wrong: %v", recs)
	}

	// Latest returns it too.
	if recs := getRecords(t, http.StatusOK, base+"/v1/latest?participant_id="+p); len(recs) != 1 {
		t.Fatalf("latest returned %d, want 1", len(recs))
	}

	// Invalid inputs are rejected with 400, not 500.
	getStatus(t, http.StatusBadRequest, base+"/v1/replay?participant_id=not-a-uuid&conversation_id="+c)
	getStatus(t, http.StatusBadRequest, base+"/v1/replay?participant_id="+p+"&conversation_id="+c+"&from=notatime")
	getStatus(t, http.StatusBadRequest, base+"/v1/latest?participant_id="+p+"&n=0")
}

func waitReady(t *testing.T, base string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get(base + "/healthz"); err == nil { //nolint:noctx // test probe
			_ = resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("server never became ready")
}

func postIngest(t *testing.T, base, body string) string {
	t.Helper()
	resp, err := http.Post(base+"/v1/ingest", "application/json", strings.NewReader(body)) //nolint:noctx // test probe
	if err != nil {
		t.Fatalf("post ingest: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("ingest status %d: %s", resp.StatusCode, raw)
	}
	var anchor map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&anchor); err != nil {
		t.Fatalf("decode anchor: %v", err)
	}
	return fmt.Sprintf("%v|%v", anchor["record_id"], anchor["ts_micros"])
}

func getRecords(t *testing.T, wantStatus int, url string) []map[string]any {
	t.Helper()
	body := getStatus(t, wantStatus, url)
	var recs []map[string]any
	if err := json.Unmarshal(body, &recs); err != nil {
		t.Fatalf("decode records %q: %v", body, err)
	}
	return recs
}

func getStatus(t *testing.T, wantStatus int, url string) []byte {
	t.Helper()
	resp, err := http.Get(url) //nolint:noctx // test probe
	if err != nil {
		t.Fatalf("get %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != wantStatus {
		t.Fatalf("GET %s: status %d (want %d), body %s", url, resp.StatusCode, wantStatus, body)
	}
	return body
}
