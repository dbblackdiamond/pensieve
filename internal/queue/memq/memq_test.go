package memq_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
)

func task(i int64) queue.EnrichmentTask {
	return queue.EnrichmentTask{Anchor: memory.Anchor{RecordID: uuid.New(), TSMicros: i}}
}

// Each consumer group must see every published task (fan-out), with its own cursor.
func TestFanOutConsumerGroups(t *testing.T) {
	ctx := context.Background()
	q := memq.New()
	for i := int64(1); i <= 3; i++ {
		if err := q.Enqueue(ctx, task(i)); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	for _, group := range []string{"episoded", "embedd"} {
		var got []int64
		for len(got) < 3 {
			batch, err := q.Consume(ctx, group, 2)
			if err != nil {
				t.Fatalf("%s consume: %v", group, err)
			}
			for _, tk := range batch {
				got = append(got, tk.Anchor.TSMicros)
			}
		}
		if len(got) != 3 || got[0] != 1 || got[2] != 3 {
			t.Fatalf("%s saw %v, want [1 2 3] in order", group, got)
		}
	}
}

// Consume blocks until a task arrives, then returns it.
func TestConsumeBlocksUntilEnqueue(t *testing.T) {
	ctx := context.Background()
	q := memq.New()

	done := make(chan queue.EnrichmentTask, 1)
	go func() {
		batch, err := q.Consume(ctx, "g", 1)
		if err == nil && len(batch) == 1 {
			done <- batch[0]
		}
	}()

	// Nothing yet.
	select {
	case <-done:
		t.Fatal("consume returned before any task was enqueued")
	case <-time.After(20 * time.Millisecond):
	}

	want := task(42)
	_ = q.Enqueue(ctx, want)
	select {
	case got := <-done:
		if got.Anchor != want.Anchor {
			t.Fatalf("got %v, want %v", got.Anchor, want.Anchor)
		}
	case <-time.After(time.Second):
		t.Fatal("consume did not wake after enqueue")
	}
}

// A cancelled context unblocks a waiting Consume with ctx.Err().
func TestConsumeContextCancel(t *testing.T) {
	q := memq.New()
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := q.Consume(ctx, "g", 1)
		errc <- err
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case err := <-errc:
		if err == nil {
			t.Fatal("consume returned nil error on cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("consume did not unblock on cancel")
	}
}
