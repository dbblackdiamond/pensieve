// Package supersession declares the Decider port beliefd uses to decide whether a new
// functional-predicate claim REPLACES an existing active belief (design §12, §7.2),
// plus the deterministic default. Factoring it out lets the decision be swapped — a
// lexical default for make local, an LLM for dev — without touching the daemon, and
// lets the P4-13 eval harness score each implementation against the gold set.
//
// beliefd already gates this on belief.IsFunctional(predicate) and only consults the
// Decider with the existing ACTIVE assertions for the same (subject, predicate); the
// Decider's only job is "which of these, if any, does the new claim supersede".
package supersession

import (
	"context"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
)

// Decider decides supersession for one new claim against the existing active beliefs
// of the same (participant, subject, predicate).
type Decider interface {
	// Superseded returns the existing active assertion the new claim replaces, or
	// (zero, false) when the claim is compatible with all existing beliefs (additive).
	// An error leaves the decision to the caller (beliefd treats it as a hard failure
	// and retries on re-drive, never silently promoting a possibly-duplicate belief).
	Superseded(ctx context.Context, c enrichment.Claim, existing []belief.Assertion) (belief.Assertion, bool, error)
}

// Deterministic is the lexical default (the original beliefd behavior, §7.2): the new
// value supersedes the first existing active belief whose object DIFFERS (normalized).
// An identical object is a no-op (re-statement, not a change). It never errors.
type Deterministic struct{}

// Superseded implements Decider.
func (Deterministic) Superseded(_ context.Context, c enrichment.Claim, existing []belief.Assertion) (belief.Assertion, bool, error) {
	objN := belief.NormalizeSubject(c.Object)
	for _, a := range existing {
		if belief.NormalizeSubject(a.Object) != objN {
			return a, true, nil
		}
	}
	return belief.Assertion{}, false, nil
}
