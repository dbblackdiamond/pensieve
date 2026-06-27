package consolidated

import (
	"context"
	"fmt"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// Default promotion tuning.
const (
	defaultPromoteThreshold = 5  // reinforcement count at which a record becomes promotion-eligible
	defaultPromoteBudget    = 16 // max records promoted per cycle (the §13/M6 runaway guard)
)

// ReinforcementStore is the subset of meta.Store promotion needs.
type ReinforcementStore interface {
	ListReinforced(ctx context.Context, minCount, limit int) ([]memory.Anchor, error)
	SetPriority(ctx context.Context, anchor memory.Anchor, priority string) error
}

// Promotion implements retrieval-based promotion (design §15.2, spec §5.6): a record
// reinforced past the threshold is promoted to urgent_enrichment so the cold-path causal /
// deeper extraction re-examine it. It is BUDGETED (§13/M6): at most `budget` records promote
// per cycle, so a double-counted reinforcement storm cannot promote an unbounded batch into
// expensive LLM re-enrichment — the budget is the runaway guard that the dedup-windowed
// BumpReinforcement complements.
type Promotion struct {
	store     ReinforcementStore
	threshold int
	budget    int
}

// NewPromotion builds a promotion sweeper. Non-positive threshold/budget take the defaults.
func NewPromotion(store ReinforcementStore, threshold, budget int) *Promotion {
	if threshold <= 0 {
		threshold = defaultPromoteThreshold
	}
	if budget <= 0 {
		budget = defaultPromoteBudget
	}
	return &Promotion{store: store, threshold: threshold, budget: budget}
}

// PromoteCycle promotes up to `budget` of the most-reinforced normal-priority records to
// urgent_enrichment, returning how many were promoted. The budget bounds the cost per cycle.
func (p *Promotion) PromoteCycle(ctx context.Context) (int, error) {
	anchors, err := p.store.ListReinforced(ctx, p.threshold, p.budget)
	if err != nil {
		return 0, fmt.Errorf("list reinforced: %w", err)
	}
	promoted := 0
	for _, a := range anchors {
		if err := p.store.SetPriority(ctx, a, meta.PriorityUrgent); err != nil {
			return promoted, fmt.Errorf("promote %s: %w", a.RecordID, err)
		}
		promoted++
	}
	return promoted, nil
}
