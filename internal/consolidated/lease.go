package consolidated

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

// Lease serializes consolidation of one episode across concurrent pollers (§5.1/§13 M1):
// the prior-active read, the generation derivation, and the supersede+insert all happen
// inside the lease, so two replicas cannot supersede the same generation into divergent
// successors. Acquire is non-blocking — it returns ok=false if another holder has the
// episode, and the poller simply tries it again next cycle.
//
// NOTE: the store-level guarantees (deterministic id(episode,generation) + ON CONFLICT +
// the partial-unique index) already prevent two active rows even WITHOUT a lease; the
// lease additionally prevents duplicate LLM work and a divergent supersession race.
type Lease interface {
	Acquire(ctx context.Context, episodeID uuid.UUID) (release func(), ok bool, err error)
}

// MemLease is an in-process per-episode try-lock for `make local` and single-writer dev.
// A cross-process advisory-lock lease (Postgres pg_try_advisory_lock) backs multi-replica
// dev; see internal/repo/consolidated/postgres.AdvisoryLease.
type MemLease struct {
	mu   sync.Mutex
	held map[uuid.UUID]bool
}

// NewMemLease returns an empty in-process lease.
func NewMemLease() *MemLease { return &MemLease{held: make(map[uuid.UUID]bool)} }

// Acquire implements Lease.
func (l *MemLease) Acquire(ctx context.Context, episodeID uuid.UUID) (func(), bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held[episodeID] {
		return nil, false, nil
	}
	l.held[episodeID] = true
	return func() {
		l.mu.Lock()
		delete(l.held, episodeID)
		l.mu.Unlock()
	}, true, nil
}
