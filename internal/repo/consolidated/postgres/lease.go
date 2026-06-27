package postgres

import (
	"context"
	"fmt"
	"hash/fnv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// AdvisoryLease is the cross-process per-episode lease (spec §5.1/§13 M1) the consolidation
// daemon takes in multi-replica `make dev`, backed by Postgres session-level
// pg_try_advisory_lock. It is non-blocking: Acquire returns ok=false when another replica
// holds the episode, and the poller retries it next cycle. The store-level idempotency
// (deterministic id + ON CONFLICT + the partial-unique index) already prevents two-active-row
// CORRUPTION; this lease additionally prevents duplicate LLM work and a divergent
// supersession race across replicas.
type AdvisoryLease struct {
	pool *pgxpool.Pool
}

// NewAdvisoryLease returns a Postgres advisory-lock lease over the given pool.
func NewAdvisoryLease(pool *pgxpool.Pool) *AdvisoryLease { return &AdvisoryLease{pool: pool} }

// Acquire takes the session advisory lock for an episode on a DEDICATED pooled connection
// (the lock is session-scoped, so the same connection must release it). The returned release
// unlocks AND returns the connection to the pool.
func (l *AdvisoryLease) Acquire(ctx context.Context, episodeID uuid.UUID) (func(), bool, error) {
	conn, err := l.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("advisory lease acquire conn: %w", err)
	}
	key := leaseKey(episodeID)
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&ok); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("advisory lease try-lock: %w", err)
	}
	if !ok {
		conn.Release()
		return nil, false, nil
	}
	return func() {
		// Unlock on a fresh context so a cancelled request still frees the lock before the
		// connection returns to the pool (a leaked advisory lock would wedge that conn).
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, key)
		conn.Release()
	}, true, nil
}

// leaseKey derives the bigint advisory-lock key from the episode id (FNV-64a over its 16
// bytes). Collisions only serialize two unrelated episodes occasionally — harmless, since the
// store-level idempotency is the real safety net.
func leaseKey(id uuid.UUID) int64 {
	h := fnv.New64a()
	_, _ = h.Write(id[:])
	return int64(h.Sum64())
}
