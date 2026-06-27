package consolidated

import (
	"context"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Age-tier thresholds (design §16.4). A consolidation older than OldAfter is distilled;
// older than MediumAfter is summary+pivotal; otherwise full fidelity. These are
// RECOMMENDATIONS — nothing is deleted.
const (
	defaultMediumAfter = 7 * 24 * time.Hour
	defaultOldAfter    = 30 * 24 * time.Hour
)

// RetentionTierForAge classifies an episode's age into a retention tier (design §16.4).
func RetentionTierForAge(age, mediumAfter, oldAfter time.Duration) RetentionTier {
	switch {
	case age >= oldAfter:
		return TierOld
	case age >= mediumAfter:
		return TierMedium
	default:
		return TierRecent
	}
}

// PivotalIndex reports whether a record is a pivotal turn of ANY consolidation (global).
type PivotalIndex interface {
	IsPivotal(ctx context.Context, anchor memory.Anchor) (bool, error)
}

// CausalTargets reports whether a record is the target of any causal link.
type CausalTargets interface {
	IsTarget(ctx context.Context, anchor memory.Anchor) (bool, error)
}

// AssertionEvidence reports whether a record is the source of any active assertion.
type AssertionEvidence interface {
	HasActiveBySource(ctx context.Context, source memory.Anchor) (bool, error)
}

// Tombstoner is the optional retention port (timeline.Tombstoner) — it tiers a record out
// so a later Resolve reports Tombstoned (not Missing). It NEVER deletes (§16.4).
type Tombstoner interface {
	Tombstone(ctx context.Context, anchor memory.Anchor, tier string) error
}

// Retention applies the age-tier retention policy with GLOBALLY-safe tombstone eligibility
// (design §16.4, spec §5.4/§13 M4). A raw turn is tombstone-eligible only if it is
// load-bearing for NOTHING: non-pivotal in every episode, not a causal target, and not the
// evidence of any active assertion — otherwise tombstoning it would break
// causal_chain_replay / belief_state_resolution, which Resolve those anchors. Raw turns are
// never deleted, only tiered (still Resolvable as Tombstoned).
type Retention struct {
	pivotal PivotalIndex
	causal  CausalTargets
	belief  AssertionEvidence
	tomb    Tombstoner
}

// NewRetention wires the participation indexes and the tombstoner. Any of pivotal/causal/
// belief may be nil (treated as "no participation of that kind"), so retention works in a
// reduced wiring; tomb is required to actually tier records.
func NewRetention(pivotal PivotalIndex, causal CausalTargets, belief AssertionEvidence, tomb Tombstoner) *Retention {
	return &Retention{pivotal: pivotal, causal: causal, belief: belief, tomb: tomb}
}

// Eligible reports whether a record may be retention-tiered. The check is GLOBAL: a turn
// pivotal/target/evidence ANYWHERE is ineligible (§13/M4).
func (r *Retention) Eligible(ctx context.Context, anchor memory.Anchor) (bool, error) {
	if r.pivotal != nil {
		if p, err := r.pivotal.IsPivotal(ctx, anchor); err != nil || p {
			return false, err
		}
	}
	if r.causal != nil {
		if t, err := r.causal.IsTarget(ctx, anchor); err != nil || t {
			return false, err
		}
	}
	if r.belief != nil {
		if e, err := r.belief.HasActiveBySource(ctx, anchor); err != nil || e {
			return false, err
		}
	}
	return true, nil
}

// Tombstone tiers a record out IF it is globally eligible, returning whether it was tiered.
// A load-bearing record is left fully intact. It NEVER deletes — the row stays Resolvable
// as Tombstoned (§16.4), so a live retrieval hop surfaces AbsentTombstoned, not a silent gap.
func (r *Retention) Tombstone(ctx context.Context, anchor memory.Anchor, tier RetentionTier) (bool, error) {
	ok, err := r.Eligible(ctx, anchor)
	if err != nil || !ok {
		return false, err
	}
	if r.tomb == nil {
		return false, nil
	}
	if err := r.tomb.Tombstone(ctx, anchor, string(tier)); err != nil {
		return false, err
	}
	return true, nil
}
