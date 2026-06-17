package timeline

import (
	"context"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Audit is the application-enforced referential-integrity check that substitutes
// for the foreign key no ledger engine can give us. It resolves the supplied
// projection anchors and returns those that are integrity orphans: anchors that
// resolve Missing AND are at or above the retention horizon.
//
// A Missing or Tombstoned anchor BELOW horizonMicros is expected — retention
// legitimately tiers out old records — so it is not reported. horizonMicros is a
// microseconds-since-epoch cutoff (see memory.Anchor.TSMicros).
func Audit(ctx context.Context, s Store, anchors []memory.Anchor, horizonMicros int64) ([]memory.Anchor, error) {
	if len(anchors) == 0 {
		return nil, nil
	}
	results, err := s.Resolve(ctx, anchors)
	if err != nil {
		return nil, err
	}
	var orphans []memory.Anchor
	for _, r := range results {
		if r.Kind == memory.ResolveMissing && r.Anchor.TSMicros >= horizonMicros {
			orphans = append(orphans, r.Anchor)
		}
	}
	return orphans, nil
}
