package consolidated_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
)

const reinforceWindow = int64(3_600_000_000)

// TestPromotionBudgetBound is the §13/M6 regression: a reinforcement storm cannot promote an
// unbounded batch — at most `budget` records promote per cycle, the runaway guard.
func TestPromotionBudgetBound(t *testing.T) {
	ctx := context.Background()
	m := metamem.New()
	// 10 records all reinforced past the threshold.
	for i := 0; i < 10; i++ {
		a := memory.NewAnchor(uuidish(i), base.Add(0))
		if err := m.InitProcessing(ctx, a, meta.PriorityNormal); err != nil {
			t.Fatalf("init: %v", err)
		}
		for j := 0; j < 6; j++ {
			at := int64(j) * (reinforceWindow + 1)
			if err := m.BumpReinforcement(ctx, []memory.Anchor{a}, "retrieved", at, reinforceWindow); err != nil {
				t.Fatalf("bump: %v", err)
			}
		}
	}

	prom := consolidated.NewPromotion(m, 5, 3) // threshold 5, budget 3
	n, err := prom.PromoteCycle(ctx)
	if err != nil {
		t.Fatalf("promote cycle: %v", err)
	}
	if n != 3 {
		t.Fatalf("promoted %d, want exactly 3 (per-cycle budget)", n)
	}
	// A second cycle promotes the next budget-worth, never all at once.
	n2, _ := prom.PromoteCycle(ctx)
	if n2 != 3 {
		t.Fatalf("second cycle promoted %d, want 3", n2)
	}
}

// uuidish builds a deterministic UUID from an int for stable test data.
func uuidish(i int) uuid.UUID {
	var u uuid.UUID
	u[15] = byte(i + 1)
	return u
}
