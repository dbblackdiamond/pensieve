// Package memq is an in-memory queue for `make local` and unit tests. It is a
// broadcast append-only log with per-group cursors, so it models a single-partition
// topic with consumer-group fan-out: every group sees every published task. This
// maps 1:1 onto the redpanda adapter, keeping local and dev behaviourally aligned.
package memq

import (
	"context"
	"sync"

	"github.com/dbblackdiamond/pensieve/internal/queue"
)

// Queue is a concurrency-safe in-memory broadcast log of enrichment tasks.
type Queue struct {
	mu      sync.Mutex
	cond    *sync.Cond
	log     []queue.EnrichmentTask
	cursors map[string]int // group -> next unread offset
	closed  bool
}

// New returns an empty in-memory queue.
func New() *Queue {
	q := &Queue{cursors: make(map[string]int)}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Enqueue implements queue.Queue: append to the log and wake any blocked
// consumers.
func (q *Queue) Enqueue(ctx context.Context, task queue.EnrichmentTask) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	q.log = append(q.log, task)
	q.mu.Unlock()
	q.cond.Broadcast()
	return nil
}

// Consume implements queue.Consumer: block until the group has unread tasks (or
// ctx is cancelled), then return up to max of them and advance the group cursor.
func (q *Queue) Consume(ctx context.Context, group string, max int) ([]queue.EnrichmentTask, error) {
	if max <= 0 {
		max = 1
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	// Wake the waiter when ctx is cancelled.
	stop := context.AfterFunc(ctx, func() { q.cond.Broadcast() })
	defer stop()

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cur := q.cursors[group]
		if cur < len(q.log) {
			end := min(cur+max, len(q.log))
			out := append([]queue.EnrichmentTask(nil), q.log[cur:end]...)
			q.cursors[group] = end
			return out, nil
		}
		if q.closed {
			return nil, nil
		}
		q.cond.Wait()
	}
}

// Drain removes and returns all published tasks and resets every group cursor.
// Test/inspection helper — not part of the queue ports.
func (q *Queue) Drain() []queue.EnrichmentTask {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := q.log
	q.log = nil
	q.cursors = make(map[string]int)
	return out
}

// Len returns the total number of published tasks. Test helper.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.log)
}

// Close wakes all blocked consumers, which then return (nil, nil) once drained.
func (q *Queue) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.cond.Broadcast()
}
