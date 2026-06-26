// Package eval is the supersession precision/recall harness (P4-13). It scores a
// supersession.Decider against a labeled gold set so a detector change — lexical
// default vs an LLM, or one model vs another — is measured, not guessed. The gate test
// runs the deterministic default and asserts a floor; the same Evaluate runs against
// an LLM decider (manually, with a model configured) to compare.
//
// Metric definition: a "positive" is the decision that the new claim SUPERSEDES an
// existing belief. A true positive requires both the supersession verdict AND the
// correct target index, so picking the wrong belief to retire counts against precision.
package eval

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/beliefd/supersession"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
)

//go:embed golden.json
var goldenJSON []byte

// Case is one labeled supersession scenario: a new claim against the existing active
// beliefs (by object) for the same (subject, predicate), with the expected outcome.
type Case struct {
	Name      string   `json:"name"`
	Subject   string   `json:"subject"`
	Predicate string   `json:"predicate"`
	Object    string   `json:"object"`
	Existing  []string `json:"existing"` // existing active beliefs' objects, in order
	// ExpectSuperseded is the index in Existing the new claim should retire, or -1 when
	// it supersedes nothing (restatement / compatible / no existing belief).
	ExpectSuperseded int `json:"expect_superseded"`
}

// Golden returns the embedded gold set.
func Golden() ([]Case, error) {
	var cases []Case
	if err := json.Unmarshal(goldenJSON, &cases); err != nil {
		return nil, fmt.Errorf("eval: parse golden set: %w", err)
	}
	return cases, nil
}

// Metrics is the confusion matrix + derived scores over a run.
type Metrics struct {
	TP, FP, FN, TN int
}

// Total sums the confusion-matrix cells. Note a wrong-target prediction contributes to
// BOTH FP and FN (it invented a wrong supersession AND missed the right one), so Total
// can exceed the number of cases when such predictions occur — intentional, and it does
// not affect Precision/Recall/F1.
func (m Metrics) Total() int { return m.TP + m.FP + m.FN + m.TN }

// Precision = TP / (TP + FP); 1.0 when no positives were predicted.
func (m Metrics) Precision() float64 {
	if m.TP+m.FP == 0 {
		return 1
	}
	return float64(m.TP) / float64(m.TP+m.FP)
}

// Recall = TP / (TP + FN); 1.0 when there were no gold positives.
func (m Metrics) Recall() float64 {
	if m.TP+m.FN == 0 {
		return 1
	}
	return float64(m.TP) / float64(m.TP+m.FN)
}

// F1 is the harmonic mean of precision and recall.
func (m Metrics) F1() float64 {
	p, r := m.Precision(), m.Recall()
	if p+r == 0 {
		return 0
	}
	return 2 * p * r / (p + r)
}

// String renders the scores for harness output.
func (m Metrics) String() string {
	return fmt.Sprintf("n=%d TP=%d FP=%d FN=%d TN=%d precision=%.3f recall=%.3f f1=%.3f",
		m.Total(), m.TP, m.FP, m.FN, m.TN, m.Precision(), m.Recall(), m.F1())
}

// Mismatch records one case whose prediction diverged from the gold label.
type Mismatch struct {
	Case      Case
	Predicted int // predicted superseded index, or -1
}

// Evaluate runs decider over every case and returns the aggregate metrics plus the
// per-case mismatches (for inspection). An error from the decider aborts (a decider
// must not error mid-eval; the LLM decider's transient errors should be retried before
// scoring, not measured as a verdict).
func Evaluate(ctx context.Context, decider supersession.Decider, cases []Case) (Metrics, []Mismatch, error) {
	var m Metrics
	var misses []Mismatch
	for _, c := range cases {
		existing := assertions(c)
		old, ok, err := decider.Superseded(ctx, claim(c), existing)
		if err != nil {
			return Metrics{}, nil, fmt.Errorf("eval %q: %w", c.Name, err)
		}
		predicted := -1
		if ok {
			predicted = indexOf(existing, old)
		}
		goldPositive := c.ExpectSuperseded >= 0
		predPositive := predicted >= 0
		correctTarget := predicted == c.ExpectSuperseded

		switch {
		case goldPositive && predPositive && correctTarget:
			m.TP++
		case goldPositive && predPositive: // superseded the WRONG belief: a false
			// positive AND a missed true detection — counting only FP would let a
			// decider that always retires the wrong belief score recall 1.0.
			m.FP++
			m.FN++
			misses = append(misses, Mismatch{Case: c, Predicted: predicted})
		case goldPositive && !predPositive: // missed a real supersession
			m.FN++
			misses = append(misses, Mismatch{Case: c, Predicted: predicted})
		case !goldPositive && predPositive: // invented a supersession
			m.FP++
			misses = append(misses, Mismatch{Case: c, Predicted: predicted})
		default: // !goldPositive && !predPositive
			m.TN++
		}
	}
	return m, misses, nil
}

func claim(c Case) enrichment.Claim {
	return enrichment.Claim{Subject: c.Subject, Predicate: c.Predicate, Object: c.Object, Confidence: 0.9}
}

func assertions(c Case) []belief.Assertion {
	out := make([]belief.Assertion, 0, len(c.Existing))
	for _, obj := range c.Existing {
		out = append(out, belief.Assertion{
			ClaimID:   uuid.New(),
			Subject:   c.Subject,
			Predicate: c.Predicate,
			Object:    obj,
			Status:    belief.StatusActive,
		})
	}
	return out
}

func indexOf(existing []belief.Assertion, a belief.Assertion) int {
	for i := range existing {
		if existing[i].ClaimID == a.ClaimID {
			return i
		}
	}
	return -1
}
