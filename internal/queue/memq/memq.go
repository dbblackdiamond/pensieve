// Package memq is an in-memory queue.Queue for `make local` and unit tests.
package memq

import (
	"context"
	"sync"

	"github.com/dbblackdiamond/pensieve/internal/queue"
)

// Queue is a concurrency-safe in-memory FIFO of enrichment tasks.
type Queue struct {
	mu    sync.Mutex
	tasks []queue.EnrichmentTask
}

// New returns an empty in-memory queue.
func New() *Queue { return &Queue{} }

// Enqueue implements queue.Queue.
func (q *Queue) Enqueue(ctx context.Context, task queue.EnrichmentTask) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.tasks = append(q.tasks, task)
	return nil
}

// Drain removes and returns all queued tasks (test/consumer helper).
func (q *Queue) Drain() []queue.EnrichmentTask {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := q.tasks
	q.tasks = nil
	return out
}

// Len returns the current queue depth.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.tasks)
}
